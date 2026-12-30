"""v1.5.0 FastAPI 测试：世代守卫路由校验（409/422）与 `job_dispatcher` 自动挂载。"""

from __future__ import annotations

from typing import Any

from fastapi import FastAPI, Header, HTTPException
from fastapi.testclient import TestClient
from tidaltolabs.agent_runtime import (
    CallableJobDispatcher,
    CheckpointRecord,
    InMemoryCheckpointStore,
    InMemoryEvolveRunStore,
    JobDispatchRef,
    JobStatusSnapshot,
    compute_bundle_sha256,
)

from tidaltolabs.agent_runtime_fastapi import create_evolve_admin_router


def _admin_auth(x_admin_token: str = Header(default="")) -> str:
    if x_admin_token != "adm-ok":
        raise HTTPException(status_code=403, detail={"code": "ADMIN_FORBIDDEN", "message": "forbidden"})
    return "admin-1"


def _mk_ckpt(
    cid: str,
    *,
    app_version: str,
    app_base_commit: str,
    status: str = "approved",
) -> CheckpointRecord:
    bundle = {"system_prompts": {"core.md": f"prompt-{cid}"}}
    return CheckpointRecord(
        runtime_key="rt-1",
        checkpoint_id=cid,
        app_version=app_version,
        app_base_commit=app_base_commit,
        content_sha256=compute_bundle_sha256(bundle),
        status=status,  # type: ignore[arg-type]
        bundle=bundle,
    )


async def test_fastapi_epoch_guard_detail_list_routing_and_override() -> None:
    store = InMemoryCheckpointStore()
    await store.put(_mk_ckpt("c_good", app_version="1.5.0", app_base_commit="sha_new", status="active"))
    await store.put(_mk_ckpt("c_stale", app_version="1.4.0", app_base_commit="sha_old", status="canary"))

    app = FastAPI()
    app.include_router(
        create_evolve_admin_router(
            checkpoint_store=store,
            evolve_run_store=InMemoryEvolveRunStore(),
            admin_auth_dependency=_admin_auth,
            default_runtime_key="rt-1",
            current_app_base_commit="sha_new",
            current_app_version="1.5.0",
        )
    )
    client = TestClient(app)
    hdr = {"X-Admin-Token": "adm-ok"}

    # 详情响应暴露 epochCompatible / staleEpoch
    d_stale = client.get("/checkpoints/c_stale", headers=hdr)
    assert d_stale.status_code == 200
    body_stale = d_stale.json()
    assert body_stale["epochCompatible"] is False
    assert body_stale["staleEpoch"] is True
    assert body_stale["record"]["staleEpoch"] is True

    # 列表暴露世代兼容状态
    r_list = client.get("/checkpoints", headers=hdr)
    assert r_list.status_code == 200
    by_id = {x["checkpointId"]: x for x in r_list.json()}
    assert by_id["c_good"]["epochCompatible"] is True
    assert by_id["c_stale"]["staleEpoch"] is True

    # PUT /routing 默认拦截过期 active 与过期 canary -> 409 CHECKPOINT_STALE_EPOCH
    r_bad_active = client.put("/routing", json={"activeCheckpointId": "c_stale"}, headers=hdr)
    assert r_bad_active.status_code == 409
    assert r_bad_active.headers["x-error-code"] == "CHECKPOINT_STALE_EPOCH"

    r_bad_canary = client.put(
        "/routing",
        json={
            "activeCheckpointId": "c_good",
            "canaryRules": [{"checkpointId": "c_stale", "percentage": 5}],
        },
        headers=hdr,
    )
    assert r_bad_canary.status_code == 409
    assert r_bad_canary.headers["x-error-code"] == "CHECKPOINT_STALE_EPOCH"

    # forceOverride=true 缺 reason -> 422
    r_no_reason = client.put(
        "/routing",
        json={"activeCheckpointId": "c_stale", "forceOverride": True, "reason": "   "},
        headers=hdr,
    )
    assert r_no_reason.status_code == 422

    # forceOverride=true + 非空 reason -> 200，且 GET /routing 综合评估灰度跨世代
    r_override = client.put(
        "/routing",
        json={
            "activeCheckpointId": "c_good",
            "canaryRules": [{"checkpointId": "c_stale", "percentage": 5}],
            "forceOverride": True,
            "reason": "verified compat",
        },
        headers=hdr,
    )
    assert r_override.status_code == 200
    assert r_override.json()["staleEpoch"] is True

    r_get = client.get("/routing", headers=hdr)
    assert r_get.status_code == 200
    assert r_get.json()["epochCompatible"] is False
    assert r_get.json()["staleEpoch"] is True


def test_fastapi_job_dispatcher_delegation_and_callback_precedence() -> None:
    calls: list[tuple[str, Any]] = []

    def _dispatch(spec: Any) -> JobDispatchRef:
        calls.append(("dispatch", spec.runtime_key))
        return JobDispatchRef(job_id="disp_1", status="queued", backend="k8s")

    def _cancel(jid: str, reason: str | None) -> bool:
        calls.append(("cancel", (jid, reason)))
        return True

    dispatcher = CallableJobDispatcher(
        dispatch_fn=_dispatch,
        cancel_fn=_cancel,
        status_fn=lambda jid: JobStatusSnapshot(job_id=jid, status="running"),
    )

    app = FastAPI()
    app.include_router(
        create_evolve_admin_router(
            checkpoint_store=InMemoryCheckpointStore(),
            evolve_run_store=InMemoryEvolveRunStore(),
            admin_auth_dependency=_admin_auth,
            default_runtime_key="rt-1",
            job_dispatcher=dispatcher,
        )
    )
    client = TestClient(app)
    hdr = {"X-Admin-Token": "adm-ok"}

    r_trig = client.post("/evolve/runs", json={"appVersion": "1.5.0"}, headers=hdr)
    assert r_trig.status_code == 200
    assert r_trig.json()["jobId"] == "disp_1" and r_trig.json()["backend"] == "k8s"

    r_cancel = client.post("/evolve/runs/disp_1/cancel", params={"reason": "manual stop"}, headers=hdr)
    assert r_cancel.status_code == 200
    assert r_cancel.json()["cancelled"] is True
    assert calls == [("dispatch", "rt-1"), ("cancel", ("disp_1", "manual stop"))]

    # 显式回调优先级高于 job_dispatcher
    app2 = FastAPI()
    app2.include_router(
        create_evolve_admin_router(
            checkpoint_store=InMemoryCheckpointStore(),
            evolve_run_store=InMemoryEvolveRunStore(),
            admin_auth_dependency=_admin_auth,
            default_runtime_key="rt-1",
            job_dispatcher=dispatcher,
            trigger_evolve_run=lambda body, admin_actor=None: {"evolveRunId": "cb_1", "actor": admin_actor},
            cancel_evolve_run=lambda eid, admin_actor=None: False,
        )
    )
    c2 = TestClient(app2)
    assert c2.post("/evolve/runs", json={}, headers=hdr).json()["evolveRunId"] == "cb_1"
    assert c2.post("/evolve/runs/cb_1/cancel", headers=hdr).json()["cancelled"] is False
