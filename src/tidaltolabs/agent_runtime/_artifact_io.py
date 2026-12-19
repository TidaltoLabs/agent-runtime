"""本地产物存储私有原子文件提交与阶段 2 清理辅助。"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import shutil
import threading
import uuid
from collections.abc import Callable
from pathlib import Path

logger = logging.getLogger(__name__)


class _StageCancelledError(BaseException):
    """内部标记：阶段 1 后台线程在原子提交前检测到协程已取消。"""


def _atomic_commit_pair_sync(
    target: Path,
    meta_path: Path,
    stage_data: Callable[[Path], str],
    *,
    cancel_flag: threading.Event | None = None,
) -> None:
    """同目录临时文件 + 旧目标备份原子提交数据与元数据；任何阶段失败或取消均保留或恢复完好旧产物。"""
    target.parent.mkdir(parents=True, exist_ok=True)
    token = uuid.uuid4().hex[:8]
    part_path = target.with_name(f".{target.name}.{token}.part")
    meta_tmp = meta_path.with_name(f".{meta_path.name}.{token}.tmp")
    backup_target = target.with_name(f".{target.name}.{token}.bak")
    had_existing_target = False
    target_replaced = False
    meta_replaced = False
    try:
        meta_json = stage_data(part_path)
        if cancel_flag is not None and cancel_flag.is_set():
            raise _StageCancelledError()
        meta_tmp.write_text(meta_json, encoding="utf-8")
        if cancel_flag is not None and cancel_flag.is_set():
            raise _StageCancelledError()
        if target.exists():
            try:
                os.link(target, backup_target)
            except OSError:
                shutil.copy2(target, backup_target)
            had_existing_target = True
        if cancel_flag is not None and cancel_flag.is_set():
            raise _StageCancelledError()
        os.replace(part_path, target)
        target_replaced = True
        os.replace(meta_tmp, meta_path)
        meta_replaced = True
    except BaseException:
        with contextlib.suppress(OSError):
            if part_path.exists():
                part_path.unlink()
        with contextlib.suppress(OSError):
            if meta_tmp.exists():
                meta_tmp.unlink()
        if target_replaced and not meta_replaced:
            with contextlib.suppress(OSError):
                if had_existing_target and backup_target.exists():
                    os.replace(backup_target, target)
                elif not had_existing_target and target.exists():
                    target.unlink()
        raise
    finally:
        with contextlib.suppress(OSError):
            if backup_target.exists():
                backup_target.unlink()


async def _best_effort_unlink_src(src: Path, storage_key: str) -> None:
    """阶段 2 独立 best-effort 删除源文件；绝不回滚已提交目标产物。"""
    unlink_task = asyncio.create_task(asyncio.to_thread(src.unlink, True))
    try:
        await asyncio.shield(unlink_task)
    except asyncio.CancelledError:
        if not unlink_task.done():
            with contextlib.suppress(BaseException):
                await unlink_task
        logger.warning("产物已提交但删除源文件阶段被取消，保留已提交产物 storage_key=%s src=%s", storage_key, src)
        raise
    except OSError:
        logger.warning(
            "产物已提交但删除源文件失败，保留已提交产物 storage_key=%s src=%s",
            storage_key,
            src,
            exc_info=True,
        )
