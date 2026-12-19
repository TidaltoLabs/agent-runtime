"""M16 `agent-runtime` 零内存文件交付、取消/异常竞态原子双清理与 LocalFs 原子落盘单测。"""

from __future__ import annotations

import asyncio
import shutil
import threading
from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import datetime
from pathlib import Path
from typing import Any

import pytest
from tidaltolabs.agent_core import AgentContext, AgentRuntimeApp, ArtifactResult
from tidaltolabs.agent_llm import LlmKitConfig, LlmRouter, ModelSpec, ProviderConfig, SlotBinding
from tidaltolabs.agent_protocol import ArtifactRef

from tidaltolabs.agent_runtime import (
    ArtifactSecurityError,
    AsyncJobManager,
    InMemoryArtifactStore,
    InMemoryConversationStore,
    InMemoryTaskLedgerStore,
    LocalFsArtifactStore,
)


def _dummy_ctx(conv_uid: str = "conv_m16") -> AgentContext:
    router = LlmRouter(
        LlmKitConfig(
            providers={"p": ProviderConfig(id="p", base_url="http://mock.local/v1")},
            models={"p/c": ModelSpec(id="p/c", provider="p", model_name="c", kind="chat", api="openai-completions")},
            slots={"chat.main": SlotBinding(slot="chat.main", kind="chat", primary="p/c")},
        )
    )
    app = AgentRuntimeApp(llm=router)
    return app.create_context(user_id=101, username="tester", mode="default", conversation_uid=conv_uid)


async def test_async_job_manager_file_backed_delivery_and_double_cleanup(tmp_path: Path) -> None:
    """验证 AsyncJobManager 对接 file_path 零内存归档，且外部 ArtifactStore 未删源时也能兜底清理临时文件。"""
    temp_file = tmp_path / "spool_ok.xlsx"
    temp_file.write_bytes(b"PK\x03\x04mock-xlsx-stream")

    inner_store = InMemoryArtifactStore()
    deleted_keys: list[str] = []

    class _RemoteLikeStoreNoMoveDelete:
        async def save(
            self,
            artifact_uid: str,
            filename: str,
            mime_type: str,
            content: bytes,
            *,
            scope: str = "default",
            owner_id: str | None = None,
            ttl_seconds: int | None = None,
        ) -> ArtifactRef:
            return await inner_store.save(
                artifact_uid, filename, mime_type, content, scope=scope, owner_id=owner_id, ttl_seconds=ttl_seconds
            )

        async def save_file(
            self,
            artifact_uid: str,
            filename: str,
            mime_type: str,
            source_path: str | Path,
            *,
            scope: str = "default",
            owner_id: str | None = None,
            ttl_seconds: int | None = None,
            move: bool = False,
        ) -> ArtifactRef:
            # 模拟外部对象存储（如 S3）只做流式上传而不删除本地源文件（忽略 move=True）
            _ = move
            return await inner_store.save_file(
                artifact_uid,
                filename,
                mime_type,
                source_path,
                scope=scope,
                owner_id=owner_id,
                ttl_seconds=ttl_seconds,
                move=False,
            )

        async def read_bytes(
            self, storage_key: str, *, expected_owner_id: str | None = None
        ) -> tuple[ArtifactRef, bytes]:
            return await inner_store.read_bytes(storage_key, expected_owner_id=expected_owner_id)

        async def open_stream(
            self, storage_key: str, *, expected_owner_id: str | None = None, chunk_size: int = 65536
        ) -> tuple[ArtifactRef, AsyncIterator[bytes]]:
            return await inner_store.open_stream(
                storage_key, expected_owner_id=expected_owner_id, chunk_size=chunk_size
            )

        async def get_ref(self, artifact_uid: str) -> ArtifactRef | None:
            return await inner_store.get_ref(artifact_uid)

        async def delete(self, storage_key: str, *, expected_owner_id: str | None = None) -> bool:
            deleted_keys.append(storage_key)
            return await inner_store.delete(storage_key, expected_owner_id=expected_owner_id)

        async def purge_expired(self, now: datetime | None = None) -> int:
            return await inner_store.purge_expired(now=now)

    class _FileHandler:
        task_kind = "excel_export"

        async def run(
            self,
            task_uid: str,
            payload: dict[str, Any],
            ctx: AgentContext,
            progress: Callable[[str, int, str], Awaitable[None]],
        ) -> ArtifactResult:
            _ = (task_uid, payload, ctx)
            await progress("writing", 60, "写盘")
            return ArtifactResult(
                filename="明细.xlsx",
                mime_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                file_path=temp_file,
                delete_source_after_save=True,
                summary_payload={"sheetCount": 2},
            )

    ledger = InMemoryTaskLedgerStore()
    convs = InMemoryConversationStore()
    await convs.create_conversation("conv_m16", user_id=101, mode="default")
    mgr = AsyncJobManager(
        task_ledger=ledger,
        conversations=convs,
        artifacts=_RemoteLikeStoreNoMoveDelete(),
    )
    rec = await mgr.submit(
        handler=_FileHandler(),
        task_type="excel_export",
        title="大表导出",
        payload={},
        ctx=_dummy_ctx(),
    )
    final_rec = await mgr.wait_for(rec.task_uid)
    assert final_rec is not None and final_rec.status == "succeeded"
    assert final_rec.artifact is not None and final_rec.artifact.size_bytes == len(b"PK\x03\x04mock-xlsx-stream")
    # 即使外部 Store 未 unlink，AsyncJobManager finally 仍清理临时源文件
    assert not temp_file.exists()
    assert deleted_keys == []

    # 验证竞态取消：handler 返回 file_path 后、complete_task 发现已被外部抢先取消 -> 删孤儿对象且删本地临时文件
    race_file = tmp_path / "race.xlsx"
    race_file.write_bytes(b"PK\x03\x04race-payload")
    cancel_gate = asyncio.Event()

    class _SlowCompleteLedger(InMemoryTaskLedgerStore):
        async def complete_task(self, task_uid: str, **kwargs: Any) -> Any:
            await self.fail_task(task_uid, error_message="外部抢先取消", status="cancelled")
            cancel_gate.set()
            return await super().complete_task(task_uid, **kwargs)

    class _RaceFileHandler:
        task_kind = "excel_export"

        async def run(
            self,
            task_uid: str,
            payload: dict[str, Any],
            ctx: AgentContext,
            progress: Callable[[str, int, str], Awaitable[None]],
        ) -> ArtifactResult:
            _ = (task_uid, payload, ctx, progress)
            return ArtifactResult(
                filename="竞态.xlsx",
                mime_type="application/octet-stream",
                file_path=race_file,
                delete_source_after_save=True,
            )

    mgr2 = AsyncJobManager(
        task_ledger=_SlowCompleteLedger(),
        conversations=convs,
        artifacts=_RemoteLikeStoreNoMoveDelete(),
    )
    rec2 = await mgr2.submit(
        handler=_RaceFileHandler(),
        task_type="excel_export",
        title="竞态导出",
        payload={},
        ctx=_dummy_ctx(),
    )
    final2 = await mgr2.wait_for(rec2.task_uid)
    await asyncio.wait_for(cancel_gate.wait(), timeout=5.0)
    assert final2 is not None and final2.status == "cancelled"
    assert not race_file.exists()
    assert len(deleted_keys) == 1  # 已入库的孤儿对象已被原子清除


async def test_local_fs_artifact_store_atomic_save_file_and_inmemory_move(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """验证 LocalFsArtifactStore.save_file 写元数据失败时不提前删源、不留孤儿，及同路径/越权校验顺序。"""
    fs_store = LocalFsArtifactStore(tmp_path / "fs")
    src = tmp_path / "source.xlsx"
    src.write_bytes(b"SOURCE_DATA")

    # 1. 非法 scope 应先于文件 stat 被 ArtifactSecurityError 拦截（即便源路径不存在）
    with pytest.raises(ArtifactSecurityError):
        await fs_store.save_file(
            "art_bad", "a.bin", "application/octet-stream", tmp_path / "not_exist.bin", scope="../bad"
        )

    # 2. 元数据落盘异常时，target 与 part/tmp 全部回滚且源文件 src(即使 move=True) 完好无损
    orig_write_text = Path.write_text

    def _fail_meta_write(self_p: Path, *args: Any, **kwargs: Any) -> int:
        if ".meta.json." in self_p.name:
            raise OSError("模拟磁盘写元数据满")
        return orig_write_text(self_p, *args, **kwargs)

    monkeypatch.setattr(Path, "write_text", _fail_meta_write)
    with pytest.raises(OSError, match="模拟磁盘写元数据满"):
        await fs_store.save_file("art_atomic", "atomic.bin", "application/octet-stream", src, move=True)
    monkeypatch.undo()

    assert src.is_file() and src.read_bytes() == b"SOURCE_DATA"
    assert await fs_store.get_ref("art_atomic") is None
    data_dir = tmp_path / "fs" / "default" / "art_atomic"
    assert list(data_dir.glob("*")) == []  # 无孤儿数据文件或残余 .part/.tmp

    # 3. 正常 move=True 后，源文件被安全移走且数据/元数据完整可读
    ref = await fs_store.save_file("art_ok", "atomic.bin", "application/octet-stream", src, move=True)
    assert not src.exists()
    _, got = await fs_store.read_bytes(ref.storage_key)
    assert got == b"SOURCE_DATA"

    # 4. InMemoryArtifactStore.save_file move=True 异步删除源文件，且先校验段合法性再读盘
    mem_src = tmp_path / "mem_move.bin"
    mem_src.write_bytes(b"MEM_MOVE")
    mem_store = InMemoryArtifactStore()
    with pytest.raises(ArtifactSecurityError):
        await mem_store.save_file(
            "art_mem",
            "m.bin",
            "application/octet-stream",
            tmp_path / "not_read.bin",
            scope="../bad",
        )
    mem_ref = await mem_store.save_file("art_mem", "m.bin", "application/octet-stream", mem_src, move=True)
    assert not mem_src.exists()
    _, got_mem = await mem_store.read_bytes(mem_ref.storage_key)
    assert got_mem == b"MEM_MOVE"

    # 5. LocalFsArtifactStore.save_file 遇 CancelledError 时等待线程收敛并回滚 target/meta_path，保留源文件
    cancel_src = tmp_path / "cancel_src.bin"
    cancel_src.write_bytes(b"CANCEL_SAFE_DATA")
    started = threading.Event()
    release = threading.Event()
    orig_copy = shutil.copyfile

    def _slow_copy(src_p: Path, dst_p: Path) -> None:
        started.set()
        release.wait(timeout=2.0)
        orig_copy(src_p, dst_p)

    monkeypatch.setattr(shutil, "copyfile", _slow_copy)
    task = asyncio.create_task(
        fs_store.save_file("art_cancel", "cancel.bin", "application/octet-stream", cancel_src, move=False)
    )
    while not started.is_set():
        await asyncio.sleep(0.01)
    task.cancel()
    release.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    monkeypatch.undo()

    assert cancel_src.is_file() and cancel_src.read_bytes() == b"CANCEL_SAFE_DATA"
    assert await fs_store.get_ref("art_cancel") is None
    cancel_dir = tmp_path / "fs" / "default" / "art_cancel"
    assert not cancel_dir.exists() or list(cancel_dir.glob("*")) == []
