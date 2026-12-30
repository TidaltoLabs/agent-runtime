"""v1.4.0 FastAPI 测试：EvolveStateStore 路由契约、校验顺序、零 `/tmp` 与旧 handlers 分叉消除。"""

from __future__ import annotations

import base64
import json
import tempfile
from collections.abc import AsyncIterator
from typing import Any

import pytest
from fastapi import Depends, FastAPI, Header, HTTPException
from fastapi.testclient import TestClient
from tidaltolabs.agent_core import ModeSpec, TurnInput
from tidaltolabs.agent_runtime import (
    HARD_MAX_STATE_BYTES,
    CheckpointArchiver,
    CheckpointRecord,
    EventToFrameMapper,
    InMemoryCheckpointStore,
    InMemoryConversationStore,
    InMemoryEvolveRunStore,
    InMemoryEvolveStateStore,
    InMemoryRunBroker,
    ObjectStorageCheckpointArchiveAdapter,
    TurnLifecycleCoordinator,
    TurnPorts,
    TurnRunner,
    TurnRunnerConfig,
    compute_bundle_sha256,
)
from tidaltolabs.agent_runtime.testing import InMemoryObjectStorageBackend

from tidaltolabs.agent_runtime_fastapi import (
    AgentRuntimeHandlers,
    CheckpointReviewBody,
    UpdateRoutingBody,
    create_evolve_admin_router,
    create_evolve_worker_router,
)


def _worker_auth(x_worker_token: str = Header(default="")) -> str:
    if x_worker_token != "wrk-ok":
        raise HTTPException(status_code=401, detail={"code": "WORKER_UNAUTHORIZED", "message": "unauthorized"})
    return "worker-1"


def _admin_auth(x_admin_token: str = Header(default="")) -> str:
    if x_admin_token != "adm-ok":
        raise HTTPException(status_code=403, detail={"code": "ADMIN_FORBIDDEN", "message": "forbidden"})
    return "admin-1"


class _DummyApp:
    def __init__(self) -> None:
        self.registry = _NoopRegistry()
        self.prompt_catalog = None
        self._modes = {"default": ModeSpec(name="default", description="d", system_prompt="s")}

    def get_mode(self, mode: str) -> ModeSpec:
        return self._modes[mode]

    def list_modes(self) -> dict[str, ModeSpec]:
        return dict(self._modes)

    def list_capabilities(self) -> dict[str, Any]:
        return {}

    async def run_turn(
        self,
        turn_input: TurnInput,
        *,
        user_id: str | int,
        conversation_uid: str = "",
        run_id: str = "",
        **_: Any,
    ) -> AsyncIterator[Any]:
        mapper = EventToFrameMapper(run_id)
        yield mapper.run_started(conversation_uid=conversation_uid, mode=turn_input.mode)
        yield mapper.done(finish_reason="stop")


class _NoopRegistry:
    def add_audit_listener(self, listener: Any, *, key: str) -> None:
        pass

    def remove_audit_listener(self, *, key: str) -> None:
        pass


def _make_coord() -> TurnLifecycleCoordinator:
    runner = TurnRunner(
        app=_DummyApp(),  # type: ignore[arg-type]
        ports=TurnPorts(history=InMemoryConversationStore()),
        config=TurnRunnerConfig(runtime_key="legacy-rt"),
    )
    return TurnLifecycleCoordinator(broker=InMemoryRunBroker(), runner=runner)


def _pack_memory() -> tuple[bytes, str]:
    archiver = CheckpointArchiver()
    data, res = archiver.pack_bytes(
        {
            "manifest.json": json.dumps({"checkpointId": "ckpt_1"}).encode("utf-8"),
            "eval_report.json": json.dumps({"gatePassed": True}).encode("utf-8"),
            "EVIDENCE.md": b"# ok\n",
            "surface/prompt.md": b"hello",
            "patches/01.diff": b"--- a\n+++ b\n",
        }
    )
    return data, res.sha256


def test_state_routes_fail_closed_when_store_missing() -> None:
    """未注入 `evolve_state_store` 时严禁挂载 `/internal/evolve/state/{namespace}`。"""
    app = FastAPI()
    app.include_router(
        create_evolve_worker_router(
            checkpoint_store=InMemoryCheckpointStore(),
            evolve_run_store=InMemoryEvolveRunStore(),
            worker_auth_dependency=Depends(_worker_auth),
        )
    )
    client = TestClient(app)
    hdr = {"X-Worker-Token": "wrk-ok"}
    assert (
        client.get("/internal/evolve/state/trace_cursor", params={"runtimeKey": "rt"}, headers=hdr).status_code == 404
    )
    assert (
        client.put(
            "/internal/evolve/state/trace_cursor",
            params={"runtimeKey": "rt"},
            content=b"{}",
            headers=hdr,
        ).status_code
        == 404
    )


def test_state_routes_full_http_contract_and_check_order() -> None:
    """完整验证 401/404/412/413/422/200/201、严格校验顺序及 ETag / SHA-256 响应头。"""
    state_store = InMemoryEvolveStateStore(max_state_bytes=HARD_MAX_STATE_BYTES)
    app = FastAPI()
    app.include_router(
        create_evolve_worker_router(
            checkpoint_store=InMemoryCheckpointStore(),
            evolve_run_store=InMemoryEvolveRunStore(),
            worker_auth_dependency=Depends(_worker_auth),
            evolve_state_store=state_store,
            max_state_bytes=128,
            state_leak_markers=("secret_verdict",),
        )
    )
    client = TestClient(app)
    hdr = {"X-Worker-Token": "wrk-ok", "Content-Type": "application/json"}

    # 1. 未鉴权 401（先于一切校验）
    assert client.get("/internal/evolve/state/bad..ns", params={"runtimeKey": "rt"}).status_code == 401
    assert (
        client.put("/internal/evolve/state/bad..ns", params={"runtimeKey": "rt"}, content=b"x" * 512).status_code == 401
    )

    # 2. 标识符/命名空间非法 422（先于体积 413 与泄密扫描）
    for ns, rk, ts in (
        ("BAD", "rt", "global"),
        ("ns.", "rt", "global"),
        ("epoch_meta", "rt/bad", "global"),
        ("epoch_meta", "rt", "../t"),
    ):
        r_bad = client.put(
            f"/internal/evolve/state/{ns}",
            params={"runtimeKey": rk, "tenantScope": ts},
            content=b"x" * 512,
            headers=hdr,
        )
        assert r_bad.status_code == 422

    # 3. 缺失状态 404 EVOLVE_STATE_NOT_FOUND
    r_miss = client.get("/internal/evolve/state/trace_cursor", params={"runtimeKey": "rt"}, headers=hdr)
    assert r_miss.status_code == 404
    assert r_miss.json()["detail"]["code"] == "EVOLVE_STATE_NOT_FOUND"

    # 4. 超体积 413 EVOLVE_STATE_TOO_LARGE（先于泄密扫描）
    r_big = client.put(
        "/internal/evolve/state/trace_cursor",
        params={"runtimeKey": "rt"},
        content=b"secret_verdict " + b"x" * 200,
        headers=hdr,
    )
    assert r_big.status_code == 413
    assert r_big.json()["detail"]["code"] == "EVOLVE_STATE_TOO_LARGE"

    # 5. 泄密词扫描 422 STATE_LEAKAGE_DETECTED
    r_leak = client.put(
        "/internal/evolve/state/trace_cursor",
        params={"runtimeKey": "rt"},
        content=b'{"note": "SECRET_VERDICT"}',
        headers=hdr,
    )
    assert r_leak.status_code == 422
    assert r_leak.json()["detail"]["code"] == "STATE_LEAKAGE_DETECTED"

    # 6. If-Match: * 在对象不存在时返回 412
    r_star_miss = client.put(
        "/internal/evolve/state/trace_cursor",
        params={"runtimeKey": "rt"},
        content=b'{"c":0}',
        headers={**hdr, "If-Match": "*"},
    )
    assert r_star_miss.status_code == 412
    assert r_star_miss.json()["detail"]["code"] == "STATE_ETAG_CONFLICT"

    # 7. If-None-Match: * 新建 201 附 ETag 与 X-Content-Sha256，二次冲突 412
    r_create = client.put(
        "/internal/evolve/state/trace_cursor",
        params={"runtimeKey": "rt", "schemaVersion": 2},
        content=b'{"cursor":1}',
        headers={**hdr, "If-None-Match": "*"},
    )
    assert r_create.status_code == 201
    etag1 = r_create.headers["etag"]
    sha1 = r_create.headers["x-content-sha256"]
    assert etag1 == f'"{sha1}"'
    assert r_create.json()["created"] is True and r_create.json()["updatedBy"] == "worker-1"

    r_dup = client.put(
        "/internal/evolve/state/trace_cursor",
        params={"runtimeKey": "rt"},
        content=b'{"cursor":2}',
        headers={**hdr, "If-None-Match": "*"},
    )
    assert r_dup.status_code == 412 and r_dup.json()["detail"]["code"] == "STATE_ETAG_CONFLICT"

    # 8. GET 读回 200 原始字节与头完全一致
    r_get = client.get("/internal/evolve/state/trace_cursor", params={"runtimeKey": "rt"}, headers=hdr)
    assert r_get.status_code == 200
    assert r_get.content == b'{"cursor":1}'
    assert r_get.headers["etag"] == etag1
    assert r_get.headers["x-content-sha256"] == sha1
    assert r_get.headers["x-schema-version"] == "2"

    # 9. If-Match 失配 412、匹配更新 200 并刷新 ETag
    r_conflict = client.put(
        "/internal/evolve/state/trace_cursor",
        params={"runtimeKey": "rt"},
        content=b'{"cursor":9}',
        headers={**hdr, "If-Match": '"0"'},
    )
    assert r_conflict.status_code == 412
    r_upd = client.put(
        "/internal/evolve/state/trace_cursor",
        params={"runtimeKey": "rt"},
        content=b'{"cursor":2}',
        headers={**hdr, "If-Match": etag1},
    )
    assert r_upd.status_code == 200
    assert r_upd.json()["created"] is False
    etag2 = r_upd.headers["etag"]
    assert etag2 != etag1

    # 10. P1-2: 严格 If-Match / If-None-Match 边界（空串、空引号、W/ 弱标签、列表弱比较）
    for bad_im in ("", "   ", '""', f"W/{etag2}", '"unclosed'):
        r_bad_im = client.put(
            "/internal/evolve/state/trace_cursor",
            params={"runtimeKey": "rt"},
            content=b'{"cursor":3}',
            headers={**hdr, "If-Match": bad_im},
        )
        assert r_bad_im.status_code == 412, f"If-Match={bad_im!r} 应返回 412"

    r_inm_hit = client.put(
        "/internal/evolve/state/trace_cursor",
        params={"runtimeKey": "rt"},
        content=b'{"cursor":3}',
        headers={**hdr, "If-None-Match": f'"other", W/{etag2}'},
    )
    assert r_inm_hit.status_code == 412
    r_inm_miss = client.put(
        "/internal/evolve/state/trace_cursor",
        params={"runtimeKey": "rt"},
        content=b'{"cursor":3}',
        headers={**hdr, "If-None-Match": 'W/"other1", "other2"'},
    )
    assert r_inm_miss.status_code == 200
    etag3 = r_inm_miss.headers["etag"]

    # 11. P2-4: content_type 超 128 返 422；X-Updated-By 含 CR/LF 或非 latin-1 不抛 500 且不下发不安全头
    r_bad_ct = client.put(
        "/internal/evolve/state/trace_cursor",
        params={"runtimeKey": "rt"},
        content=b"{}",
        headers={**hdr, "Content-Type": "application/" + "x" * 130},
    )
    assert r_bad_ct.status_code == 422

    # 直接写入含 CR/LF 与中文的 updated_by 验证 GET 防注入与防 UnicodeEncodeError
    async def _seed_unsafe_actors() -> None:
        await state_store.put_state("rt", "epoch_meta", b"{}", updated_by="bad\r\nX-Evil: 1")
        await state_store.put_state("rt", "review_cursor", b"{}", updated_by="管理员")

    import asyncio as _asyncio

    _asyncio.run(_seed_unsafe_actors())
    r_crlf = client.get("/internal/evolve/state/epoch_meta", params={"runtimeKey": "rt"}, headers=hdr)
    assert r_crlf.status_code == 200 and "x-updated-by" not in r_crlf.headers and "x-evil" not in r_crlf.headers
    r_uni = client.get("/internal/evolve/state/review_cursor", params={"runtimeKey": "rt"}, headers=hdr)
    assert r_uni.status_code == 200 and "x-updated-by" not in r_uni.headers

    # 12. P2-4: If-Match: * 与无条件 PUT 均不触发预读 get_state
    get_calls = 0
    orig_get = state_store.get_state

    async def _counting_get(*args: Any, **kwargs: Any) -> Any:
        nonlocal get_calls
        get_calls += 1
        return await orig_get(*args, **kwargs)

    state_store.get_state = _counting_get  # type: ignore[method-assign]
    r_star_ok = client.put(
        "/internal/evolve/state/trace_cursor",
        params={"runtimeKey": "rt"},
        content=b'{"cursor":4}',
        headers={**hdr, "If-Match": "*"},
    )
    assert r_star_ok.status_code == 200 and r_star_ok.json()["created"] is False
    r_uncond = client.put(
        "/internal/evolve/state/trace_pool",
        params={"runtimeKey": "rt"},
        content=b'{"pool":1}',
        headers=hdr,
    )
    assert r_uncond.status_code == 201 and r_uncond.json()["created"] is True
    assert get_calls == 0
    etag4 = r_star_ok.headers["etag"]
    state_store.get_state = orig_get  # type: ignore[method-assign]

    # 13. P1-4: DELETE /internal/evolve/state/{namespace} 覆盖 401/403/422/412/404/200
    assert (
        client.delete("/internal/evolve/state/trace_cursor", params={"runtimeKey": "rt"}).status_code == 401
    )
    app_403 = FastAPI()

    def _forbid_worker() -> str:
        raise HTTPException(status_code=403, detail={"code": "WORKER_FORBIDDEN", "message": "forbidden"})

    app_403.include_router(
        create_evolve_worker_router(
            checkpoint_store=InMemoryCheckpointStore(),
            evolve_run_store=InMemoryEvolveRunStore(),
            worker_auth_dependency=Depends(_forbid_worker),
            evolve_state_store=state_store,
        )
    )
    assert (
        TestClient(app_403)
        .delete("/internal/evolve/state/trace_cursor", params={"runtimeKey": "rt"})
        .status_code
        == 403
    )
    assert (
        client.delete("/internal/evolve/state/BAD", params={"runtimeKey": "rt"}, headers=hdr).status_code == 422
    )
    for bad_del_im in ("", '""', f"W/{etag4}", '"wrong"'):
        assert (
            client.delete(
                "/internal/evolve/state/trace_cursor",
                params={"runtimeKey": "rt"},
                headers={**hdr, "If-Match": bad_del_im},
            ).status_code
            == 412
        )
    # 缺失状态：带 If-Match 返 412，无条件返 404
    assert (
        client.delete(
            "/internal/evolve/state/experience_library",
            params={"runtimeKey": "rt"},
            headers={**hdr, "If-Match": "*"},
        ).status_code
        == 412
    )
    assert (
        client.delete(
            "/internal/evolve/state/experience_library",
            params={"runtimeKey": "rt"},
            headers=hdr,
        ).status_code
        == 404
    )
    # 多 ETag If-Match 列表更新与删除
    r_multi_upd = client.put(
        "/internal/evolve/state/trace_cursor",
        params={"runtimeKey": "rt"},
        content=b'{"cursor":5}',
        headers={**hdr, "If-Match": f'"000", {etag4}'},
    )
    assert r_multi_upd.status_code == 200
    etag5 = r_multi_upd.headers["etag"]
    r_del = client.delete(
        "/internal/evolve/state/trace_cursor",
        params={"runtimeKey": "rt"},
        headers={**hdr, "If-Match": f'"000", {etag5}'},
    )
    assert r_del.status_code == 200 and r_del.json()["deleted"] is True
    assert (
        client.get("/internal/evolve/state/trace_cursor", params={"runtimeKey": "rt"}, headers=hdr).status_code
        == 404
    )
    assert etag3 != etag4


@pytest.mark.asyncio
async def test_legacy_handlers_delegation_closes_security_forks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """旧 `AgentRuntimeHandlers` 薄委托主包服务：补齐门禁、approved、可路由校验与对象存储下载。"""
    def _forbid_tempfile(*_a: Any, **_kw: Any) -> Any:
        raise AssertionError("FastAPI 检视/下载/上传路径禁止创建 NamedTemporaryFile！")

    monkeypatch.setattr(tempfile, "NamedTemporaryFile", _forbid_tempfile)

    ckpt_store = InMemoryCheckpointStore()
    ev_store = InMemoryEvolveRunStore()
    obj_backend = InMemoryObjectStorageBackend()
    obj_storage = ObjectStorageCheckpointArchiveAdapter(obj_backend, bucket="ckpt-bkt")
    archive_bytes, archive_sha = _pack_memory()
    archive_uri, _ = await obj_storage.put_archive("legacy-rt/ckpt_1.tar.gz", archive_bytes)

    bundle = {"system_prompts": {"core": "v1"}}
    await ckpt_store.put(
        CheckpointRecord(
            runtime_key="legacy-rt",
            checkpoint_id="ckpt_1",
            status="eval_passed",
            eval_summary={"gatePassed": False},
            bundle=bundle,
            archive_uri=archive_uri,
            archive_sha256=archive_sha,
        )
    )

    handlers = AgentRuntimeHandlers(
        _make_coord(),
        checkpoint_store=ckpt_store,
        evolve_run_store=ev_store,
        archive_storage=obj_storage,
    )

    # 1. gatePassed=False 未传 forceOverride 必须 409 CHECKPOINT_GATE_FAILED
    with pytest.raises(HTTPException) as exc_gate:
        await handlers.review_checkpoint("ckpt_1", CheckpointReviewBody(decision="approve"))
    assert exc_gate.value.status_code == 409
    assert exc_gate.value.detail["code"] == "CHECKPOINT_GATE_FAILED"  # type: ignore[index]

    # 2. update_routing 拒绝非可路由状态（eval_passed）
    with pytest.raises(HTTPException) as exc_rt:
        await handlers.update_routing(UpdateRoutingBody(active_checkpoint_id="ckpt_1"))
    assert exc_rt.value.status_code == 409
    assert exc_rt.value.detail["code"] == "CHECKPOINT_NOT_ROUTABLE"  # type: ignore[index]

    # 3. 强制放行默认落 approved（不再直改 active）
    rev = await handlers.review_checkpoint(
        "ckpt_1",
        CheckpointReviewBody(decision="approve", force_override=True, reason="人工复核通过"),
        admin_actor="admin-1",
    )
    assert rev.status == "approved" and rev.reviewed_by == "admin-1"

    # 4. approved 后允许切换路由，且支持从对象存储零 /tmp 下载归档包
    pol = await handlers.update_routing(UpdateRoutingBody(active_checkpoint_id="ckpt_1"), admin_actor="admin-1")
    assert pol.active_checkpoint_id == "ckpt_1"
    resp = await handlers.download_checkpoint_archive("ckpt_1")
    assert resp.headers["x-checkpoint-sha256"] == archive_sha
    chunks = [chunk async for chunk in resp.body_iterator]
    assert b"".join(bytes(c) if isinstance(c, (bytes, memoryview)) else c.encode() for c in chunks) == archive_bytes

    # 5. 未挂载 archive_storage 且无 archive_base_dir 时拒绝裸读本地 Path（404 ARCHIVE_STORAGE_DISABLED）
    handlers_no_storage = AgentRuntimeHandlers(_make_coord(), checkpoint_store=ckpt_store)
    with pytest.raises(HTTPException) as exc_disabled:
        await handlers_no_storage.download_checkpoint_archive("ckpt_1")
    assert exc_disabled.value.status_code == 404
    assert exc_disabled.value.detail["code"] == "ARCHIVE_STORAGE_DISABLED"  # type: ignore[index]

    # 6. Worker 上传 + Admin 检视/下载全链路同样零 /tmp
    app = FastAPI()
    app.include_router(
        create_evolve_admin_router(
            checkpoint_store=ckpt_store,
            evolve_run_store=ev_store,
            archive_storage=obj_storage,
            default_runtime_key="legacy-rt",
            admin_auth_dependency=Depends(_admin_auth),
        )
    )
    app.include_router(
        create_evolve_worker_router(
            checkpoint_store=ckpt_store,
            evolve_run_store=ev_store,
            archive_storage=obj_storage,
            worker_auth_dependency=Depends(_worker_auth),
        )
    )
    client = TestClient(app)
    b2 = {"system_prompts": {"core": "v2"}}
    r_up = client.post(
        "/internal/evolve/checkpoints",
        json={
            "runtimeKey": "legacy-rt",
            "checkpointId": "ckpt_2",
            "bundle": b2,
            "contentSha256": compute_bundle_sha256(b2),
            "archiveSha256": archive_sha,
            "archiveBase64": base64.b64encode(archive_bytes).decode("ascii"),
        },
        headers={"X-Worker-Token": "wrk-ok"},
    )
    assert r_up.status_code == 201
    r_insp = client.get("/checkpoints/ckpt_2/inspection", headers={"X-Admin-Token": "adm-ok"})
    assert r_insp.status_code == 200 and r_insp.json()["integritySha256"] == archive_sha
    r_dl = client.get("/checkpoints/ckpt_2/download", headers={"X-Admin-Token": "adm-ok"})
    assert r_dl.status_code == 200 and r_dl.content == archive_bytes
