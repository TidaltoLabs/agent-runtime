"""v1.3-rc2 FastAPI 独立管理路由与 Worker 内部路由闭环测试。"""

from __future__ import annotations

import base64
import gzip
import io
import json
import tarfile
from pathlib import Path
from typing import Any

import pytest
from fastapi import Depends, FastAPI, Header, HTTPException
from fastapi.testclient import TestClient
from tidaltolabs.agent_runtime import (
    CheckpointArchiver,
    CheckpointRecord,
    InMemoryCheckpointStore,
    InMemoryEvolveRunStore,
    LocalFsCheckpointArchiveStorage,
    compute_bundle_sha256,
)

from tidaltolabs.agent_runtime_fastapi import (
    RequestUser,
    TriggerEvolveRunBody,
    create_evolve_admin_router,
    create_evolve_worker_router,
)


def _admin_dep(x_admin_token: str = Header(default="")) -> RequestUser:
    if x_admin_token != "adm-ok":
        raise HTTPException(status_code=403, detail={"code": "ADMIN_FORBIDDEN", "message": "需要管理员权限"})
    return RequestUser(user_id="adm_1", username="alice_admin", principal={"role": "super_admin"})


def _worker_dep(x_worker_token: str = Header(default="")) -> str:
    if x_worker_token != "wrk-ok":
        raise HTTPException(status_code=401, detail={"code": "WORKER_UNAUTHORIZED", "message": "Worker 令牌无效"})
    return "worker-1"


def _pack_archive(tmp_path: Path, name: str, *, prompt: str = "system prompt v1") -> tuple[bytes, str]:
    src = tmp_path / f"src_{name}"
    (src / "surface").mkdir(parents=True, exist_ok=True)
    (src / "patches").mkdir(parents=True, exist_ok=True)
    (src / "manifest.json").write_text(json.dumps({"checkpointId": name}), encoding="utf-8")
    (src / "surface" / "core.md").write_text(prompt, encoding="utf-8")
    (src / "patches" / "p1.diff").write_text("--- a\n+++ b\n+line\n", encoding="utf-8")
    (src / "eval_report.json").write_text(json.dumps({"gatePassed": True, "score": 0.91}), encoding="utf-8")
    (src / "EVIDENCE.md").write_text("# Evidence\n" + ("details line\n" * 40), encoding="utf-8")
    out = tmp_path / f"{name}.tar.gz"
    res = CheckpointArchiver().pack(src, out)
    return out.read_bytes(), res.sha256


def test_routers_fail_closed_without_auth_dependency() -> None:
    store = InMemoryCheckpointStore()
    ev_store = InMemoryEvolveRunStore()
    with pytest.raises(ValueError, match="admin_auth_dependency"):
        create_evolve_admin_router(
            checkpoint_store=store,
            evolve_run_store=ev_store,
            admin_auth_dependency=None,
        )
    with pytest.raises(ValueError, match="worker_auth_dependency"):
        create_evolve_worker_router(
            checkpoint_store=store,
            evolve_run_store=ev_store,
            worker_auth_dependency=None,
        )


def test_standalone_admin_and_worker_full_lifecycle(tmp_path: Path) -> None:
    ckpt_store = InMemoryCheckpointStore()
    ev_store = InMemoryEvolveRunStore()
    storage = LocalFsCheckpointArchiveStorage(tmp_path / "store")

    def _envelope(data: Any) -> dict[str, Any]:
        return {"code": 0, "data": data}

    app = FastAPI()
    app.include_router(
        create_evolve_admin_router(
            checkpoint_store=ckpt_store,
            evolve_run_store=ev_store,
            admin_auth_dependency=Depends(_admin_dep),
            archive_storage=storage,
            leak_markers=("SECRET_VERDICT_TOKEN",),
            response_wrapper=_envelope,
        )
    )
    app.include_router(
        create_evolve_worker_router(
            checkpoint_store=ckpt_store,
            evolve_run_store=ev_store,
            worker_auth_dependency=Depends(_worker_dep),
            archive_storage=storage,
        )
    )
    client = TestClient(app)
    adm = {"X-Admin-Token": "adm-ok"}
    wrk = {"X-Worker-Token": "wrk-ok"}

    # 1. Worker 未鉴权拒绝 401
    assert client.get("/internal/evolve/reviews").status_code == 401

    # 2. Worker 上报演进运行事件：幂等 Upsert + 阶段单调保护 + 终态不可回滚
    r1 = client.post(
        "/internal/evolve/runs",
        json={"evolveRunId": "ev_100", "runtimeKey": "rt-alpha", "appVersion": "1.3.0", "stage": "probing"},
        headers=wrk,
    )
    assert r1.status_code == 200 and r1.json()["stage"] == "probing"
    # 迟到的 collecting 事件不得回滚 probing
    r2 = client.post(
        "/internal/evolve/runs",
        json={"evolveRunId": "ev_100", "runtimeKey": "rt-alpha", "stage": "collecting"},
        headers=wrk,
    )
    assert r2.status_code == 200 and r2.json()["stage"] == "probing"
    # 进入终态 promoted 自动填 finishedAt，后续非终态不得覆盖
    r3 = client.post(
        "/internal/evolve/runs",
        json={"evolveRunId": "ev_100", "runtimeKey": "rt-alpha", "stage": "promoted", "tokensUsed": 500},
        headers=wrk,
    )
    assert r3.status_code == 200 and r3.json()["finishedAt"] is not None
    r4 = client.post(
        "/internal/evolve/runs",
        json={"evolveRunId": "ev_100", "runtimeKey": "rt-alpha", "stage": "eval_gating"},
        headers=wrk,
    )
    assert r4.status_code == 200 and r4.json()["stage"] == "promoted"

    # 3. Worker 注册基线与候选 Checkpoint（含归档上传、幂等 200、冲突 409、伪造摘要 422）
    base_bundle = {"system_prompts": {"core": "v0"}}
    base_sha = compute_bundle_sha256(base_bundle)
    assert (
        client.post(
            "/internal/evolve/checkpoints",
            json={
                "runtimeKey": "rt-alpha",
                "checkpointId": "ckpt_base",
                "appVersion": "1.3.0",
                "bundle": base_bundle,
                "contentSha256": base_sha,
            },
            headers=wrk,
        ).status_code
        == 201
    )

    cand_bytes, cand_sha = _pack_archive(tmp_path, "ckpt_cand")
    cand_bundle = {"system_prompts": {"core": "v1"}}
    cand_content_sha = compute_bundle_sha256(cand_bundle)
    reg_payload = {
        "runtimeKey": "rt-alpha",
        "checkpointId": "ckpt_cand",
        "parentId": "ckpt_base",
        "appVersion": "1.3.0",
        "bundle": cand_bundle,
        "contentSha256": cand_content_sha,
        "evalSummary": {"gatePassed": False, "score": 0.62},
        "archiveSha256": cand_sha,
        "archiveBase64": base64.b64encode(cand_bytes).decode("ascii"),
    }
    r_reg = client.post("/internal/evolve/checkpoints", json=reg_payload, headers=wrk)
    assert r_reg.status_code == 201 and r_reg.json()["archiveSha256"] == cand_sha
    # 同 ID 同摘要幂等 200
    assert client.post("/internal/evolve/checkpoints", json=reg_payload, headers=wrk).status_code == 200
    # 同 ID 不同摘要冲突 409
    bad_bundle = {"system_prompts": {"core": "evil"}}
    r_conf = client.post(
        "/internal/evolve/checkpoints",
        json={
            **reg_payload,
            "bundle": bad_bundle,
            "contentSha256": compute_bundle_sha256(bad_bundle),
        },
        headers=wrk,
    )
    assert r_conf.status_code == 409
    # 摘要伪造 422
    assert (
        client.post(
            "/internal/evolve/checkpoints",
            json={**reg_payload, "checkpointId": "ckpt_bad", "contentSha256": "0" * 64},
            headers=wrk,
        ).status_code
        == 422
    )

    # 4. 列表端点即使启用 response_wrapper 也返回 X-Total-Count / X-Has-More
    r_list = client.get("/checkpoints", params={"appVersion": "1.3.0", "limit": 1, "offset": 0}, headers=adm)
    assert r_list.status_code == 200
    assert r_list.headers["x-total-count"] == "2"
    assert r_list.headers["x-has-more"] == "true"
    assert r_list.json()["code"] == 0 and len(r_list.json()["data"]) == 1

    r_runs = client.get("/evolve/runs", params={"limit": 10}, headers=adm)
    assert r_runs.status_code == 200
    assert r_runs.headers["x-total-count"] == "1"
    assert r_runs.headers["x-has-more"] == "false"

    # 5. default_runtime_key is None 时单对象查询缺失 runtimeKey 返回 400
    assert client.get("/checkpoints/ckpt_cand", headers=adm).status_code == 400
    r_det = client.get("/checkpoints/ckpt_cand", params={"runtimeKey": "rt-alpha"}, headers=adm)
    assert r_det.status_code == 200
    assert r_det.json()["data"]["archiveAvailable"] is True
    assert r_det.json()["data"]["surfaceFileCount"] == 1

    # 6. 安全检视：sections 过滤 + maxBytes 截断 + bundle-only surfaceDiff
    r_insp = client.get(
        "/checkpoints/ckpt_cand/inspection",
        params={"runtimeKey": "rt-alpha", "sections": "manifest,evidence,surface_diff", "maxBytes": 1024},
        headers=adm,
    )
    assert r_insp.status_code == 200
    insp = r_insp.json()["data"]
    assert insp["integritySha256"] == cand_sha
    assert insp["evalReport"] is None
    assert insp["surfaceDiff"]["hasParent"] is True

    # 无归档的 ckpt_base 仍可检视 surfaceDiff
    r_base_insp = client.get(
        "/checkpoints/ckpt_base/inspection",
        params={"runtimeKey": "rt-alpha"},
        headers=adm,
    )
    assert r_base_insp.status_code == 200
    assert r_base_insp.json()["data"]["manifest"]["checkpointId"] == "ckpt_base"

    # 7. 下载归档校验安全头与 SHA
    r_dl = client.get("/checkpoints/ckpt_cand/download", params={"runtimeKey": "rt-alpha"}, headers=adm)
    assert r_dl.status_code == 200
    assert r_dl.headers["x-checkpoint-sha256"] == cand_sha
    assert r_dl.content == cand_bytes

    # 8. 审阅门禁：reject 无理由 422；gatePassed=False 直接 approve 409；forceOverride+reason 200
    assert (
        client.post(
            "/checkpoints/ckpt_cand/review",
            json={"decision": "reject", "runtimeKey": "rt-alpha", "reason": "   "},
            headers=adm,
        ).status_code
        == 422
    )
    r_gate_block = client.post(
        "/checkpoints/ckpt_cand/review",
        json={"decision": "approve", "runtimeKey": "rt-alpha"},
        headers=adm,
    )
    assert r_gate_block.status_code == 409
    assert r_gate_block.json()["detail"]["code"] == "CHECKPOINT_GATE_FAILED"

    r_force_ok = client.post(
        "/checkpoints/ckpt_cand/review",
        json={
            "decision": "approve",
            "runtimeKey": "rt-alpha",
            "forceOverride": True,
            "reason": "人工核验通过",
            "reviewedByName": "Alice",
        },
        headers=adm,
    )
    assert r_force_ok.status_code == 200
    assert r_force_ok.json()["data"]["status"] == "approved"
    assert r_force_ok.json()["data"]["reviewedByName"] == "Alice"

    # 默认 approve -> approved（不再直接 active）；显式 targetStatus="canary" -> canary
    r_base_ok = client.post(
        "/checkpoints/ckpt_base/review",
        json={"decision": "approve", "runtimeKey": "rt-alpha", "targetStatus": "canary"},
        headers=adm,
    )
    assert r_base_ok.status_code == 200 and r_base_ok.json()["data"]["status"] == "canary"

    # 9. Worker 拉取审阅回执
    r_fb = client.get("/internal/evolve/reviews", params={"runtimeKey": "rt-alpha"}, headers=wrk)
    assert r_fb.status_code == 200
    assert {i["checkpointId"] for i in r_fb.json()} == {"ckpt_cand", "ckpt_base"}

    # 10. 未注入触发/取消回调返回 501
    assert client.post("/evolve/runs", json={"runtimeKey": "rt-alpha"}, headers=adm).status_code == 501
    assert client.post("/evolve/runs/ev_100/cancel", headers=adm).status_code == 501

    # 11. 独立路由 PUT/GET /routing 与 Worker since 过滤
    assert (
        client.put(
            "/routing",
            json={"runtimeKey": "rt-alpha", "activeCheckpointId": "ckpt_base"},
            headers=adm,
        ).status_code
        == 200
    )
    r_rt = client.get("/routing", params={"runtimeKey": "rt-alpha"}, headers=adm)
    assert r_rt.status_code == 200 and r_rt.json()["data"]["activeCheckpointId"] == "ckpt_base"
    r_since = client.get(
        "/internal/evolve/reviews",
        params={"runtimeKey": "rt-alpha", "since": "2999-01-01T00:00:00Z"},
        headers=wrk,
    )
    assert r_since.status_code == 200 and r_since.json() == []

    # 12. Worker JSON 校验失败 (422) 与 multipart 缺失 python-multipart 时优雅返 501 或正常 201
    r_bad_json = client.post(
        "/internal/evolve/checkpoints",
        content=b"{not-json",
        headers={**wrk, "Content-Type": "application/json"},
    )
    assert r_bad_json.status_code == 422

    mp_bytes, mp_sha = _pack_archive(tmp_path, "ckpt_mp")
    mp_bundle = {"system_prompts": {"core": "mp"}}
    mp_payload = {
        "runtimeKey": "rt-alpha",
        "checkpointId": "ckpt_mp",
        "appVersion": "1.3.0",
        "bundle": mp_bundle,
        "contentSha256": compute_bundle_sha256(mp_bundle),
        "archiveSha256": mp_sha,
    }
    r_mp = client.post(
        "/internal/evolve/checkpoints",
        data={"payload": json.dumps(mp_payload)},
        files={"archive": ("ckpt_mp.tar.gz", mp_bytes, "application/gzip")},
        headers=wrk,
    )
    assert r_mp.status_code in (201, 501)

    # 13. 下载缺失归档返回 404；routing 不存在返回 404；篡改归档 SHA 返回 409
    assert (
        client.get("/checkpoints/ckpt_base/download", params={"runtimeKey": "rt-alpha"}, headers=adm).status_code == 404
    )
    assert client.get("/routing", params={"runtimeKey": "no-such-rt"}, headers=adm).status_code == 404
    r_rt_miss = client.put(
        "/routing",
        json={"runtimeKey": "rt-alpha", "activeCheckpointId": "no_such"},
        headers=adm,
    )
    assert r_rt_miss.status_code == 404


@pytest.mark.asyncio
async def test_inspection_blocks_leak_marker_and_tarslip_and_callbacks_work(tmp_path: Path) -> None:
    ckpt_store = InMemoryCheckpointStore()
    ev_store = InMemoryEvolveRunStore()
    storage = LocalFsCheckpointArchiveStorage(tmp_path / "store")

    leak_bytes, leak_sha = _pack_archive(tmp_path, "ckpt_leak", prompt="contains SECRET_VERDICT_TOKEN here")
    leak_uri, _ = await storage.put_archive("rt/ckpt_leak.tar.gz", leak_bytes)
    await ckpt_store.put(
        CheckpointRecord(
            runtime_key="rt",
            checkpoint_id="ckpt_leak",
            bundle={"system_prompts": {"core": "ok"}},
            archive_uri=leak_uri,
            archive_sha256=leak_sha,
        )
    )

    # 含 TarSlip 的损坏包
    evil_buf = io.BytesIO()
    with gzip.GzipFile(fileobj=evil_buf, mode="wb") as gz:
        with tarfile.open(fileobj=gz, mode="w") as tf:
            info = tarfile.TarInfo("../evil.txt")
            data = b"pwn"
            info.size = len(data)
            tf.addfile(info, io.BytesIO(data))
    evil_uri, _ = await storage.put_archive("rt/ckpt_evil.tar.gz", evil_buf.getvalue())
    await ckpt_store.put(
        CheckpointRecord(runtime_key="rt", checkpoint_id="ckpt_evil", bundle={}, archive_uri=evil_uri)
    )

    async def _trigger(body: TriggerEvolveRunBody, *, admin_actor: str | None = None) -> dict[str, Any]:
        return {"triggered": True, "runtimeKey": body.runtime_key, "actor": admin_actor}

    async def _cancel(evolve_run_id: str, *, admin_actor: str | None = None) -> bool:
        del evolve_run_id, admin_actor
        return True

    app = FastAPI()
    app.include_router(
        create_evolve_admin_router(
            checkpoint_store=ckpt_store,
            evolve_run_store=ev_store,
            default_runtime_key="rt",
            admin_auth_dependency=Depends(_admin_dep),
            archive_storage=storage,
            leak_markers=("SECRET_VERDICT_TOKEN",),
            trigger_evolve_run=_trigger,
            cancel_evolve_run=_cancel,
        )
    )
    client = TestClient(app)
    adm = {"X-Admin-Token": "adm-ok"}

    assert client.get("/checkpoints/ckpt_leak/inspection", headers=adm).status_code == 400
    assert client.get("/checkpoints/ckpt_evil/inspection", headers=adm).status_code == 400

    # 触发与取消回调正常工作
    r_trig = client.post("/evolve/runs", json={}, headers=adm)
    assert r_trig.status_code == 200 and r_trig.json()["triggered"] is True
    r_canc = client.post("/evolve/runs/ev_1/cancel", headers=adm)
    assert r_canc.status_code == 200 and r_canc.json()["cancelled"] is True


@pytest.mark.asyncio
async def test_r09_p1_and_p2_fastapi_security_and_contract_regressions(tmp_path: Path) -> None:
    """R09 回归：P1-03..09 与 P2-1/2/5/6 全部精确断言。"""
    from datetime import datetime, timedelta, timezone

    ckpt_store = InMemoryCheckpointStore()
    ev_store = InMemoryEvolveRunStore()
    storage = LocalFsCheckpointArchiveStorage(tmp_path / "r09_store")

    def _dict_admin(x_admin_token: str = Header(default="")) -> dict[str, Any]:
        if x_admin_token != "adm-ok":
            raise HTTPException(status_code=403, detail={"code": "ADMIN_FORBIDDEN", "message": "forbidden"})
        return {"username": "dict_admin", "sub": "u-99"}

    app = FastAPI()
    app.include_router(
        create_evolve_admin_router(
            checkpoint_store=ckpt_store,
            evolve_run_store=ev_store,
            default_runtime_key="rt",
            admin_auth_dependency=Depends(_dict_admin),
            archive_storage=storage,
            leak_markers=("expected_answer", "sk-secret"),
        )
    )
    app.include_router(
        create_evolve_worker_router(
            checkpoint_store=ckpt_store,
            evolve_run_store=ev_store,
            worker_auth_dependency=Depends(_worker_dep),
            archive_storage=storage,
            max_upload_bytes=2048,
        )
    )
    client = TestClient(app)
    adm = {"X-Admin-Token": "adm-ok"}
    wrk = {"X-Worker-Token": "wrk-ok"}

    # P1-03：timestamp 别名 + overfit_suspected + eval_summary 入库与保留
    r_ev1 = client.post(
        "/internal/evolve/runs",
        json={
            "evolveRunId": "ev_r09",
            "runtimeKey": "rt",
            "tenantScope": "tenant_a",
            "stage": "eval_gating",
            "timestamp": "2020-01-01T00:00:00+00:00",
            "overfit_suspected": True,
            "eval_summary": {"gate_verdict": {"passed": False}},
        },
        headers=wrk,
    )
    assert r_ev1.status_code == 200
    body1 = r_ev1.json()
    assert body1["startedAt"].startswith("2020-01-01T00:00:00")
    assert body1["overfitSuspected"] is True
    assert body1["evalSummary"] == {"gate_verdict": {"passed": False}}

    # P1-05：跨租户/运行时覆写返回 409；终态互覆被拦截保持 promoted
    r_cross = client.post(
        "/internal/evolve/runs",
        json={"evolveRunId": "ev_r09", "runtimeKey": "rt_other", "tenantScope": "tenant_b", "stage": "failed"},
        headers=wrk,
    )
    assert r_cross.status_code == 409

    r_prom = client.post(
        "/internal/evolve/runs",
        json={"evolveRunId": "ev_r09", "runtimeKey": "rt", "tenantScope": "tenant_a", "stage": "promoted"},
        headers=wrk,
    )
    assert r_prom.status_code == 200 and r_prom.json()["stage"] == "promoted"
    assert r_prom.json()["overfitSuspected"] is True
    assert r_prom.json()["evalSummary"] == {"gate_verdict": {"passed": False}}

    r_late_fail = client.post(
        "/internal/evolve/runs",
        json={
            "evolveRunId": "ev_r09",
            "runtimeKey": "rt",
            "tenantScope": "tenant_a",
            "stage": "failed",
            "errorMessage": "late failure",
        },
        headers=wrk,
    )
    assert r_late_fail.status_code == 200
    assert r_late_fail.json()["stage"] == "promoted"
    assert r_late_fail.json()["errorMessage"] is None

    # P1-04：205 条较新 draft 不淹没旧 rejected 回执 + UTC since 真实时间比较
    old_rev_dt = datetime(2025, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
    await ckpt_store.put(
        CheckpointRecord(
            runtime_key="rt",
            checkpoint_id="ckpt_old_rev",
            status="rejected",
            review_note="overfit",
            reviewed_by="adm",
            reviewed_at=old_rev_dt,
            created_at=old_rev_dt - timedelta(hours=1),
            bundle={"v": 0},
        )
    )
    for i in range(205):
        await ckpt_store.put(
            CheckpointRecord(
                runtime_key="rt",
                checkpoint_id=f"ckpt_draft_{i:03d}",
                status="draft",
                created_at=old_rev_dt + timedelta(minutes=i + 1),
                bundle={"v": i + 1},
            )
        )
    r_reviews = client.get("/internal/evolve/reviews", params={"runtimeKey": "rt"}, headers=wrk)
    assert r_reviews.status_code == 200
    assert [item["checkpointId"] for item in r_reviews.json()] == ["ckpt_old_rev"]
    # +08:00 等价于 2025-01-01T11:30:00Z，早于 old_rev_dt，应返回
    r_rev_tz = client.get(
        "/internal/evolve/reviews",
        params={"runtimeKey": "rt", "since": "2025-01-01T19:30:00+08:00"},
        headers=wrk,
    )
    assert r_rev_tz.status_code == 200 and len(r_rev_tz.json()) == 1

    # P1-07：嵌套 gate_verdict.passed=False / gateVerdict.passed=False 直接 approve 必须 409
    for cid, summary in (
        ("ckpt_nested_snake", {"diag": {"pass_rate": 0.1}, "gate_verdict": {"passed": False}}),
        ("ckpt_nested_camel", {"gateVerdict": {"passed": False}}),
    ):
        await ckpt_store.put(CheckpointRecord(runtime_key="rt", checkpoint_id=cid, eval_summary=summary, bundle={}))
        r_blk = client.post(f"/checkpoints/{cid}/review", json={"decision": "approve"}, headers=adm)
        assert r_blk.status_code == 409 and r_blk.json()["detail"]["code"] == "CHECKPOINT_GATE_FAILED"

    # P2-6：dict actor 提取 username 而非 str(dict)，且强制覆盖 body.reviewedBy
    r_rev_dict = client.post(
        "/checkpoints/ckpt_nested_snake/review",
        json={"decision": "reject", "reason": "bad gate", "reviewedBy": "spoofed"},
        headers=adm,
    )
    assert r_rev_dict.status_code == 200 and r_rev_dict.json()["reviewedBy"] == "dict_admin"

    # P1-08：PUT /routing 拒绝激活 rejected/draft 主指针与灰度目标
    await ckpt_store.put(CheckpointRecord(runtime_key="rt", checkpoint_id="ckpt_ok", status="approved", bundle={}))
    for bad_target in ("ckpt_nested_snake", "ckpt_draft_001"):
        r_bad_rt = client.put("/routing", json={"activeCheckpointId": bad_target}, headers=adm)
        assert r_bad_rt.status_code == 409
    r_bad_canary = client.put(
        "/routing",
        json={
            "activeCheckpointId": "ckpt_ok",
            "canaryRules": [{"checkpointId": "ckpt_nested_snake", "percentage": 10}],
        },
        headers=adm,
    )
    assert r_bad_canary.status_code == 409

    # P1-09：/inspection 大小写不敏感拦截 + 无归档回落分支扫描 eval_report / surface_diff
    leak_bytes, leak_sha = _pack_archive(tmp_path, "ckpt_upper_leak", prompt="contains EXPECTED_ANSWER here")
    leak_uri, _ = await storage.put_archive("rt/ckpt_upper_leak.tar.gz", leak_bytes)
    await ckpt_store.put(
        CheckpointRecord(
            runtime_key="rt",
            checkpoint_id="ckpt_upper_leak",
            bundle={"system_prompts": {"core": "clean"}},
            archive_uri=leak_uri,
            archive_sha256=leak_sha,
        )
    )
    assert client.get("/checkpoints/ckpt_upper_leak/inspection", headers=adm).status_code == 400

    await ckpt_store.put(
        CheckpointRecord(
            runtime_key="rt",
            checkpoint_id="ckpt_fb_eval_leak",
            eval_summary={"debug": "SK-SECRET-VALUE"},
            bundle={"system_prompts": {"core": "clean"}},
        )
    )
    assert client.get("/checkpoints/ckpt_fb_eval_leak/inspection", headers=adm).status_code == 400

    # P2-5：无归档分支超大 eval_report 在 maxBytes=1024 下置 truncated=True 且省略 evalReport
    await ckpt_store.put(
        CheckpointRecord(
            runtime_key="rt",
            checkpoint_id="ckpt_big_eval",
            eval_summary={"blob": "x" * 20_000},
            bundle={"system_prompts": {"core": "ok"}},
        )
    )
    r_big = client.get("/checkpoints/ckpt_big_eval/inspection", params={"maxBytes": 1024}, headers=adm)
    assert r_big.status_code == 200
    assert r_big.json()["truncated"] is True
    assert r_big.json()["evalReport"] is None

    # P2-2：无上传载荷时拒绝 ../../etc/passwd 与 http:// 归档 URI
    for bad_uri in ("../../etc/passwd", "http://evil.example/a.tar.gz"):
        bad_bundle = {"v": bad_uri}
        r_uri = client.post(
            "/internal/evolve/checkpoints",
            json={
                "runtimeKey": "rt",
                "checkpointId": "ckpt_bad_uri",
                "bundle": bad_bundle,
                "contentSha256": compute_bundle_sha256(bad_bundle),
                "archiveUri": bad_uri,
            },
            headers=wrk,
        )
        assert r_uri.status_code == 403

    # P2-1：超大 JSON 请求体预检限长返回 413
    oversized_body = json.dumps({"pad": "a" * (2 * 1024 * 1024)})
    r_huge = client.post(
        "/internal/evolve/checkpoints",
        content=oversized_body,
        headers={**wrk, "Content-Type": "application/json"},
    )
    assert r_huge.status_code == 413


async def test_evolve_router_actor_extraction_and_body_guards(tmp_path: Path) -> None:
    """补齐 _extract_actor_name、_read_bounded_body 与 multipart/JSON 校验边界测试。"""
    from types import SimpleNamespace

    from starlette.requests import Request

    from tidaltolabs.agent_runtime_fastapi.evolve_routers import (
        _coerce_depends,
        _extract_actor_name,
        _read_bounded_body,
    )

    assert _extract_actor_name(None) is None
    assert _extract_actor_name("  alice  ") == "alice"
    assert _extract_actor_name("   ") is None
    assert _extract_actor_name({"sub": "u_sub"}) == "u_sub"
    assert _extract_actor_name({"unknown": ""}) is None
    assert _extract_actor_name(SimpleNamespace(sub="s_1")) == "s_1"
    assert _extract_actor_name(SimpleNamespace(user_id="uid_1")) == "uid_1"
    assert _extract_actor_name(SimpleNamespace(id="id_1")) == "id_1"
    assert isinstance(_extract_actor_name(SimpleNamespace()), str)

    with pytest.raises(ValueError, match="fail-closed"):
        _coerce_depends(None, name="admin_auth_dependency")

    async def _recv_once(body: bytes) -> Any:
        sent = False

        async def _inner() -> dict[str, Any]:
            nonlocal sent
            if sent:
                return {"type": "http.request", "body": b"", "more_body": False}
            sent = True
            return {"type": "http.request", "body": body, "more_body": False}

        return _inner

    req_bad_len = Request(
        {
            "type": "http",
            "method": "POST",
            "path": "/x",
            "headers": [(b"content-length", b"not-a-number")],
        },
        receive=await _recv_once(b"{}"),
    )
    assert await _read_bounded_body(req_bad_len, max_bytes=16, label="测试载荷") == b"{}"

    req_stream_over = Request(
        {"type": "http", "method": "POST", "path": "/x", "headers": []},
        receive=await _recv_once(b"x" * 32),
    )
    with pytest.raises(HTTPException) as exc_info:
        await _read_bounded_body(req_stream_over, max_bytes=16, label="测试载荷")
    assert exc_info.value.status_code == 413

    # 验证 invalid JSON 返回 422
    ckpt_store = InMemoryCheckpointStore()
    run_store = InMemoryEvolveRunStore()
    storage = LocalFsCheckpointArchiveStorage(tmp_path / "arch")
    app = FastAPI()

    async def _wrk_auth(x_worker_token: str | None = Header(default=None)) -> str:
        if x_worker_token != "w":
            raise HTTPException(status_code=401, detail="unauthorized")
        return "worker"

    app.include_router(
        create_evolve_worker_router(
            checkpoint_store=ckpt_store,
            evolve_run_store=run_store,
            archive_storage=storage,
            worker_auth_dependency=_wrk_auth,
        ),
    )
    client = TestClient(app)
    r_bad_json = client.post(
        "/internal/evolve/checkpoints",
        content=b"{not-json",
        headers={"x-worker-token": "w", "Content-Type": "application/json"},
    )
    assert r_bad_json.status_code == 422
