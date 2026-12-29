"""M46a FastAPI 可选管理路由测试：默认关闭、强鉴权、下载安全头与越权 403。"""

from __future__ import annotations

import json
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import pytest
from fastapi import Depends, FastAPI, Header, HTTPException
from fastapi.testclient import TestClient
from tidaltolabs.agent_core import ModeSpec, TurnInput
from tidaltolabs.agent_runtime import (
    CheckpointArchiver,
    CheckpointRecord,
    DefaultCheckpointResolver,
    EventToFrameMapper,
    EvolveRunRecord,
    InMemoryCheckpointStore,
    InMemoryConversationStore,
    InMemoryEvolveRunStore,
    InMemoryRunBroker,
    RuntimeRoutingPolicy,
    TurnLifecycleCoordinator,
    TurnPorts,
    TurnRunner,
    TurnRunnerConfig,
)

from tidaltolabs.agent_runtime_fastapi import RequestUser, create_fastapi_router


class _DummyApp:
    def __init__(self) -> None:
        self.registry = _NoopRegistry()
        self.prompt_catalog = None
        self._modes = {
            "default": ModeSpec(
                name="default",
                description="默认模式",
                system_prompt="sys",
            )
        }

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
        yield mapper.content_delta("ok")
        yield mapper.done(finish_reason="stop")


class _NoopRegistry:
    def add_audit_listener(self, listener: Any, *, key: str) -> None:
        pass

    def remove_audit_listener(self, *, key: str) -> None:
        pass


def _build_coordinator(
    *,
    ckpt_store: InMemoryCheckpointStore | None = None,
) -> TurnLifecycleCoordinator:
    resolver = DefaultCheckpointResolver(ckpt_store) if ckpt_store is not None else None
    runner = TurnRunner(
        app=_DummyApp(),  # type: ignore[arg-type]
        ports=TurnPorts(history=InMemoryConversationStore(), checkpoint_resolver=resolver),
        config=TurnRunnerConfig(runtime_key="demo-rt"),
    )
    return TurnLifecycleCoordinator(broker=InMemoryRunBroker(), runner=runner)


def _user_dep(x_user_role: str = Header(default="user"), x_user_id: str = Header(default="u1")) -> RequestUser:
    return RequestUser(user_id=x_user_id, username=x_user_id, principal={"role": x_user_role})


def _admin_dep(x_admin_token: str = Header(default="")) -> RequestUser:
    if x_admin_token != "valid-admin-token":
        raise HTTPException(status_code=403, detail={"code": "ADMIN_REQUIRED", "message": "需要管理员权限"})
    return RequestUser(user_id="admin", username="superadmin", principal={"role": "superadmin"})


def test_default_router_does_not_mount_evolve_admin_routes() -> None:
    """默认 include_evolve_admin=False 时严禁挂载任何演进/Checkpoint 管理路由。"""
    coord = _build_coordinator()
    app = FastAPI()
    app.include_router(create_fastapi_router(coord, auth_dependency=Depends(_user_dep)))
    client = TestClient(app)

    for method, path in (
        ("GET", "/checkpoints"),
        ("GET", "/checkpoints/ckpt_1/download"),
        ("POST", "/checkpoints/ckpt_1/review"),
        ("GET", "/routing"),
        ("PUT", "/routing"),
        ("GET", "/evolve/runs"),
    ):
        resp = client.request(method, path)
        assert resp.status_code == 404, f"{method} {path} 默认应返回 404，实际 {resp.status_code}"


def test_enable_evolve_admin_requires_admin_auth_dependency() -> None:
    """开启 include_evolve_admin=True 但未提供 admin_auth_dependency 必须启动期拒绝。"""
    coord = _build_coordinator()
    with pytest.raises(ValueError, match="admin_auth_dependency"):
        create_fastapi_router(
            coord,
            auth_dependency=Depends(_user_dep),
            include_evolve_admin=True,
        )


@pytest.mark.asyncio
async def test_evolve_admin_routes_auth_download_review_and_routing(tmp_path: Path) -> None:
    """开启管理路由后：强鉴权、安全下载头、防穿越、审阅不可变与路由切换全链路通过。"""
    # 准备确定性归档包
    src = tmp_path / "ckpt_src"
    (src / "surface").mkdir(parents=True)
    (src / "patches").mkdir(parents=True)
    (src / "manifest.json").write_text(json.dumps({"checkpointId": "ckpt_1"}), encoding="utf-8")
    (src / "surface" / "prompt.md").write_text("prompt v1", encoding="utf-8")
    (src / "eval_report.json").write_text(json.dumps({"diagScore": 0.9}), encoding="utf-8")
    (src / "EVIDENCE.md").write_text("# evidence", encoding="utf-8")

    archiver = CheckpointArchiver()
    archive_path = tmp_path / "archives" / "ckpt_demo-rt_ckpt_1.tar.gz"
    pack_res = archiver.pack(src, archive_path)

    ckpt_store = InMemoryCheckpointStore()
    c1 = CheckpointRecord(
        runtime_key="demo-rt",
        checkpoint_id="ckpt_1",
        app_version="1.3.0",
        status="eval_passed",
        bundle={"system_prompts": {"core": "v1"}},
        archive_uri=str(archive_path),
    )
    c2 = CheckpointRecord(
        runtime_key="demo-rt",
        checkpoint_id="ckpt_2",
        app_version="1.3.0",
        status="active",
        bundle={"system_prompts": {"core": "v2"}},
    )
    await ckpt_store.put(c1)
    await ckpt_store.put(c2)
    await ckpt_store.set_routing(RuntimeRoutingPolicy(runtime_key="demo-rt", active_checkpoint_id="ckpt_2"))

    evolve_store = InMemoryEvolveRunStore()
    await evolve_store.create_run(
        EvolveRunRecord(
            evolve_run_id="ev_1",
            runtime_key="demo-rt",
            app_version="1.3.0",
            stage="awaiting_review",
            diag_score=0.92,
            regression_score=1.0,
            holdout_score=0.89,
        )
    )

    coord = _build_coordinator(ckpt_store=ckpt_store)
    app = FastAPI()
    app.include_router(
        create_fastapi_router(
            coord,
            auth_dependency=Depends(_user_dep),
            checkpoint_store=ckpt_store,
            evolve_run_store=evolve_store,
            checkpoint_archiver=archiver,
            admin_auth_dependency=Depends(_admin_dep),
            archive_base_dir=tmp_path / "archives",
            include_evolve_admin=True,
        )
    )
    client = TestClient(app)
    admin_headers = {"X-Admin-Token": "valid-admin-token"}

    # 1. 未带 admin token 全部 403
    for method, path, body in (
        ("GET", "/checkpoints", None),
        ("GET", "/checkpoints/ckpt_1/download", None),
        ("POST", "/checkpoints/ckpt_1/review", {"decision": "approve"}),
        ("GET", "/routing", None),
        ("PUT", "/routing", {"activeCheckpointId": "ckpt_1"}),
        ("GET", "/evolve/runs", None),
    ):
        resp = client.request(method, path, json=body)
        assert resp.status_code == 403, f"未授权 {method} {path} 必须 403"

    # 2. 列出 checkpoints
    r_list = client.get("/checkpoints", params={"runtimeKey": "demo-rt"}, headers=admin_headers)
    assert r_list.status_code == 200
    assert {item["checkpointId"] for item in r_list.json()} == {"ckpt_1", "ckpt_2"}

    # 3. 安全下载归档包并验头与 SHA-256
    r_dl = client.get("/checkpoints/ckpt_1/download", params={"runtimeKey": "demo-rt"}, headers=admin_headers)
    assert r_dl.status_code == 200
    assert "attachment" in r_dl.headers["content-disposition"]
    assert r_dl.headers["x-content-type-options"] == "nosniff"
    assert r_dl.headers["x-checkpoint-sha256"] == pack_res.sha256
    assert r_dl.content == archive_path.read_bytes()

    # 4. 非法 checkpoint_id 防穿越拦截
    r_bad = client.get("/checkpoints/..evil/download", headers=admin_headers)
    assert r_bad.status_code == 400

    # 5. 审阅提交不篡改 content_sha256
    r_rev = client.post(
        "/checkpoints/ckpt_1/review",
        json={"decision": "reject", "reason": "Holdout 略低", "runtimeKey": "demo-rt"},
        headers=admin_headers,
    )
    assert r_rev.status_code == 200
    assert r_rev.json()["status"] == "rejected"
    assert r_rev.json()["reviewNote"] == "Holdout 略低"
    after_c1 = await ckpt_store.get("demo-rt", "ckpt_1")
    assert after_c1 is not None and after_c1.content_sha256 == c1.content_sha256

    # 6. 读取与切换路由（不存在目标返回 404；已驳回 Checkpoint 返回 409 拒绝激活）
    r_rt_get = client.get("/routing", params={"runtimeKey": "demo-rt"}, headers=admin_headers)
    assert r_rt_get.status_code == 200 and r_rt_get.json()["activeCheckpointId"] == "ckpt_2"
    r_rt_miss = client.put("/routing", json={"activeCheckpointId": "no_such"}, headers=admin_headers)
    assert r_rt_miss.status_code == 404
    r_rt_rejected = client.put(
        "/routing",
        json={"runtimeKey": "demo-rt", "activeCheckpointId": "ckpt_1"},
        headers=admin_headers,
    )
    assert r_rt_rejected.status_code == 409
    assert r_rt_rejected.json()["detail"]["code"] == "CHECKPOINT_NOT_ROUTABLE"
    r_rt_put = client.put(
        "/routing",
        json={"runtimeKey": "demo-rt", "activeCheckpointId": "ckpt_2"},
        headers=admin_headers,
    )
    assert r_rt_put.status_code == 200 and r_rt_put.json()["activeCheckpointId"] == "ckpt_2"

    # 7. 查询演进运行列表
    r_ev = client.get("/evolve/runs", params={"stage": "awaiting_review"}, headers=admin_headers)
    assert r_ev.status_code == 200
    assert len(r_ev.json()) == 1 and r_ev.json()[0]["evolveRunId"] == "ev_1"

    # 8. 普通用户调 POST /runs 传 explicitCheckpointId 必须 403，超管成功且 Pin 锁定
    r_user_override = client.post(
        "/runs",
        json={"message": "hi", "explicitCheckpointId": "ckpt_2"},
        headers={"X-User-Role": "user", "X-User-Id": "u1"},
    )
    assert r_user_override.status_code == 403
    assert r_user_override.json()["detail"]["code"] == "CHECKPOINT_ACCESS_DENIED"

    r_admin_override = client.post(
        "/runs",
        json={"message": "hi", "explicitCheckpointId": "ckpt_2"},
        headers={"X-User-Role": "superadmin", "X-User-Id": "admin1"},
    )
    assert r_admin_override.status_code == 200
    run_id = r_admin_override.json()["runId"]
    meta = await coord.get_run_meta(run_id)
    assert meta is not None and meta.metadata["checkpointId"] == "ckpt_2"


@pytest.mark.asyncio
async def test_r08_fastapi_security_and_canary_contracts(tmp_path: Path) -> None:
    """R08 FastAPI 回归：跨 runtimeKey 403、元数据伪造拦截、操作人防伪造、scheme/软链拒收与灰度契约。"""
    src = tmp_path / "ckpt_src"
    (src / "surface").mkdir(parents=True)
    (src / "patches").mkdir(parents=True)
    (src / "manifest.json").write_text(json.dumps({"checkpointId": "ckpt_1"}), encoding="utf-8")
    (src / "surface" / "prompt.md").write_text("prompt v1", encoding="utf-8")
    (src / "eval_report.json").write_text(json.dumps({"diagScore": 0.9}), encoding="utf-8")
    (src / "EVIDENCE.md").write_text("# evidence", encoding="utf-8")

    archiver = CheckpointArchiver()
    base_dir = tmp_path / "archives"
    real_dir = base_dir / "real"
    real_dir.mkdir(parents=True)
    real_archive = real_dir / "a.tar.gz"
    archiver.pack(src, real_archive)
    symlink_parent = base_dir / "sym_parent"
    symlink_parent.symlink_to(real_dir)

    ckpt_store = InMemoryCheckpointStore()
    c1 = CheckpointRecord(
        runtime_key="demo-rt",
        checkpoint_id="ckpt_1",
        status="active",
        bundle={"v": 1},
        archive_uri="http://evil.example.com/a.tar.gz",
    )
    c_sym = CheckpointRecord(
        runtime_key="demo-rt",
        checkpoint_id="ckpt_sym",
        status="active",
        bundle={"v": 2},
        archive_uri=str(symlink_parent / "a.tar.gz"),
    )
    c_other = CheckpointRecord(
        runtime_key="other-rt",
        checkpoint_id="ckpt_other",
        status="active",
        bundle={"v": 3},
    )
    await ckpt_store.put(c1)
    await ckpt_store.put(c_sym)
    await ckpt_store.put(c_other)
    await ckpt_store.set_routing(RuntimeRoutingPolicy(runtime_key="demo-rt", active_checkpoint_id="ckpt_1"))
    await ckpt_store.set_routing(RuntimeRoutingPolicy(runtime_key="other-rt", active_checkpoint_id="ckpt_other"))

    coord = _build_coordinator(ckpt_store=ckpt_store)
    app = FastAPI()
    app.include_router(
        create_fastapi_router(
            coord,
            auth_dependency=Depends(_user_dep),
            checkpoint_store=ckpt_store,
            checkpoint_archiver=archiver,
            admin_auth_dependency=Depends(_admin_dep),
            archive_base_dir=base_dir,
            include_evolve_admin=True,
        )
    )
    client = TestClient(app)
    admin_headers = {"X-Admin-Token": "valid-admin-token"}

    # P1-04：普通用户跨 runtimeKey 必须 403，超管放行
    r_rk_user = client.post(
        "/runs",
        json={"message": "hi", "runtimeKey": "other-rt"},
        headers={"X-User-Role": "user", "X-User-Id": "u1"},
    )
    assert r_rk_user.status_code == 403
    assert r_rk_user.json()["detail"]["code"] == "CHECKPOINT_ACCESS_DENIED"

    r_rk_admin = client.post(
        "/runs",
        json={"message": "hi", "runtimeKey": "other-rt"},
        headers={"X-User-Role": "superadmin", "X-User-Id": "admin1"},
    )
    assert r_rk_admin.status_code == 200
    other_meta = await coord.get_run_meta(r_rk_admin.json()["runId"])
    assert other_meta is not None and other_meta.metadata["runtimeKey"] == "other-rt"

    # P1-07：body.metadata 伪造溯源三元组被 HTTP 入口拒绝（422）
    for bad_key in ("runtimeKey", "runtime_key", "checkpointId", "checkpoint_sha", "pinnedCheckpoint"):
        r_meta = client.post(
            "/runs",
            json={"message": "hi", "metadata": {bad_key: "spoof"}},
            headers={"X-User-Role": "user", "X-User-Id": "u1"},
        )
        assert r_meta.status_code == 422, f"metadata.{bad_key} 必须被拒绝"

    # P2-1：审阅与路由切换强制以已鉴权 admin_actor 为准，忽略 body 中伪造操作人
    r_rev = client.post(
        "/checkpoints/ckpt_1/review",
        json={"decision": "approve", "runtimeKey": "demo-rt", "reviewedBy": "fake_boss"},
        headers=admin_headers,
    )
    assert r_rev.status_code == 200
    assert r_rev.json()["reviewedBy"] == "superadmin"

    # P1-06：CanaryRoutingRule 新旧字段契约 + P2-1 updatedBy 防伪造
    r_rt_new = client.put(
        "/routing",
        json={
            "runtimeKey": "demo-rt",
            "activeCheckpointId": "ckpt_1",
            "updatedBy": "fake_boss",
            "canaryRules": [
                {
                    "checkpointId": "ckpt_1",
                    "percentage": 20,
                    "allowUsers": ["vip"],
                    "allowRoles": ["beta"],
                    "superadminOnly": True,
                }
            ],
        },
        headers=admin_headers,
    )
    assert r_rt_new.status_code == 200
    assert r_rt_new.json()["updatedBy"] == "superadmin"
    assert r_rt_new.json()["canaryRules"][0]["percentage"] == 20

    r_rt_old = client.put(
        "/routing",
        json={
            "runtimeKey": "demo-rt",
            "activeCheckpointId": "ckpt_1",
            "canaryRules": [{"checkpointId": "ckpt_1", "percent": 15, "userIds": ["old_vip"]}],
        },
        headers=admin_headers,
    )
    assert r_rt_old.status_code == 200
    assert r_rt_old.json()["canaryRules"][0]["percentage"] == 15
    assert r_rt_old.json()["canaryRules"][0]["allowUsers"] == ["old_vip"]

    r_rt_bad = client.put(
        "/routing",
        json={
            "runtimeKey": "demo-rt",
            "activeCheckpointId": "ckpt_1",
            "canaryRules": [{"checkpointId": "ckpt_1", "badKey": 1}],
        },
        headers=admin_headers,
    )
    assert r_rt_bad.status_code == 422

    # P2-2：非 file:// scheme 与父目录 symlink 归档必须被拦截（403）
    r_http_uri = client.get("/checkpoints/ckpt_1/download", params={"runtimeKey": "demo-rt"}, headers=admin_headers)
    assert r_http_uri.status_code == 403
    r_sym_parent = client.get(
        "/checkpoints/ckpt_sym/download", params={"runtimeKey": "demo-rt"}, headers=admin_headers
    )
    assert r_sym_parent.status_code == 403


@pytest.mark.asyncio
async def test_create_fastapi_router_forwards_leak_markers() -> None:
    """P1-09：create_fastapi_router 透传 leak_markers 至管理端 /inspection。"""
    ckpt_store = InMemoryCheckpointStore()
    await ckpt_store.put(
        CheckpointRecord(
            runtime_key="demo-rt",
            checkpoint_id="ckpt_leak_via_router",
            bundle={"system_prompts": {"core": "CONTAINS EXPECTED_ANSWER"}},
        )
    )
    coord = _build_coordinator(ckpt_store=ckpt_store)
    app = FastAPI()
    app.include_router(
        create_fastapi_router(
            coord,
            auth_dependency=Depends(_user_dep),
            checkpoint_store=ckpt_store,
            admin_auth_dependency=Depends(_admin_dep),
            include_evolve_admin=True,
            leak_markers=("expected_answer",),
        )
    )
    client = TestClient(app)
    r = client.get(
        "/checkpoints/ckpt_leak_via_router/inspection",
        params={"runtimeKey": "demo-rt"},
        headers={"X-Admin-Token": "valid-admin-token"},
    )
    assert r.status_code == 400
