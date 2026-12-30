"""v1.5.0 主包测试：G1 世代熔断守卫、G3 顶层导出、JobDispatcherPort 与纯规则上移。"""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import http.server
import json
import threading
from datetime import datetime, timezone
from typing import Any

import pytest
from tidaltolabs.agent_protocol import ToolAuditRecord, ToolCallBlock, TurnAuditRecord

from tidaltolabs.agent_runtime import (
    BUILTIN_FALLBACK_CHECKPOINT_ID,
    TERMINAL_EVOLVE_STAGES,
    WORKER_COMPLETION_EVOLVE_STAGES,
    CallableJobDispatcher,
    CanaryRoutingRule,
    CheckpointAdminService,
    CheckpointConflictError,
    CheckpointRecord,
    CheckpointResolver,
    CompositeAuditStore,
    DefaultCheckpointResolver,
    InMemoryAuditStore,
    InMemoryCheckpointStore,
    InProcessAsyncJobDispatcher,
    JobDispatcherPort,
    JobDispatchRef,
    JobDispatchSpec,
    JobStatus,
    JobStatusSnapshot,
    PinnedCheckpointRef,
    RuntimeErrorBase,
    RuntimeRoutingPolicy,
    WebhookJobDispatcher,
    compute_bundle_sha256,
    is_checkpoint_epoch_compatible,
)
from tidaltolabs.agent_runtime.runner._pairing_rules import (
    apply_tool_result_metadata_transition,
    build_paused_sibling_placeholder_message,
    find_missing_sibling_calls,
    is_row_or_block_placeholder,
    make_tool_result_dump,
)


def _mk_ckpt(
    cid: str,
    *,
    runtime_key: str = "rt-1",
    app_version: str = "1.5.0",
    app_base_commit: str = "abc123",
    status: str = "active",
    prompt: str = "p",
) -> CheckpointRecord:
    bundle = {"system_prompts": {"core.md": f"{prompt}-{cid}"}}
    return CheckpointRecord(
        runtime_key=runtime_key,
        checkpoint_id=cid,
        app_version=app_version,
        app_base_commit=app_base_commit,
        content_sha256=compute_bundle_sha256(bundle),
        status=status,  # type: ignore[arg-type]
        bundle=bundle,
    )


def test_g3_top_level_exports_and_pinned_metadata_zero_diff() -> None:
    assert WORKER_COMPLETION_EVOLVE_STAGES == TERMINAL_EVOLVE_STAGES | {"awaiting_review"}
    assert "promoted" in TERMINAL_EVOLVE_STAGES
    assert JobStatus is not None
    pin = PinnedCheckpointRef(
        runtime_key="rt-1",
        checkpoint_id="ckpt_1",
        checkpoint_sha="a" * 64,
        fallback_reason="epoch_mismatch",
        stale_epoch_checkpoint_id="ckpt_old",
    )
    assert pin.to_metadata_dict() == {
        "runtimeKey": "rt-1",
        "checkpointId": "ckpt_1",
        "checkpointSha": "a" * 64,
    }


def test_is_checkpoint_epoch_compatible_matrix() -> None:
    rec = _mk_ckpt("c1", app_version="1.5.0", app_base_commit="sha_a")
    empty_rec = _mk_ckpt("c2", app_version="", app_base_commit="")
    # 两者均未设/纯空白 -> None
    assert is_checkpoint_epoch_compatible(rec) is None
    assert is_checkpoint_epoch_compatible(rec, current_app_base_commit="  ", current_app_version="") is None
    # 仅设 commit
    assert is_checkpoint_epoch_compatible(rec, current_app_base_commit=" sha_a ") is True
    assert is_checkpoint_epoch_compatible(rec, current_app_base_commit="sha_b") is False
    assert is_checkpoint_epoch_compatible(empty_rec, current_app_base_commit="sha_a") is False
    # 仅设 version
    assert is_checkpoint_epoch_compatible(rec, current_app_version="1.5.0") is True
    assert is_checkpoint_epoch_compatible(rec, current_app_version="1.4.0") is False
    assert is_checkpoint_epoch_compatible(empty_rec, current_app_version="1.5.0") is False
    # 两者均设须同时匹配
    assert is_checkpoint_epoch_compatible(rec, current_app_base_commit="sha_a", current_app_version="1.5.0") is True
    assert is_checkpoint_epoch_compatible(rec, current_app_base_commit="sha_a", current_app_version="1.4.0") is False
    assert is_checkpoint_epoch_compatible(rec, current_app_base_commit="sha_b", current_app_version="1.5.0") is False


async def test_resolver_epoch_guard_policies_and_public_protocol() -> None:
    store = InMemoryCheckpointStore()
    good = _mk_ckpt("ckpt_good", app_version="1.5.0", app_base_commit="c_new", status="active")
    stale_canary = _mk_ckpt("ckpt_stale", app_version="1.4.0", app_base_commit="c_old", status="canary")
    await store.put(good)
    await store.put(stale_canary)
    await store.set_routing(
        RuntimeRoutingPolicy(
            runtime_key="rt-1",
            active_checkpoint_id="ckpt_good",
            canary_rules=[CanaryRoutingRule(checkpoint_id="ckpt_stale", allow_users=["u_canary"])],
        )
    )

    # 非法策略直接 ValueError
    with pytest.raises(ValueError, match="epoch_mismatch_policy"):
        DefaultCheckpointResolver(store, epoch_mismatch_policy="invalid")  # type: ignore[arg-type]

    # fallback：命中过期 canary 直接熔断 builtin_fallback，绝不退回未校验 active
    r_fb = DefaultCheckpointResolver(
        store,
        current_app_base_commit="c_new",
        current_app_version="1.5.0",
        epoch_mismatch_policy="fallback",
    )
    assert isinstance(r_fb, CheckpointResolver)
    assert r_fb.is_superadmin({"role": "superadmin"}) is True
    assert r_fb.is_superadmin({"role": "user"}) is False

    ref_canary = await r_fb.resolve("rt-1", {"user_id": "u_canary"})
    assert ref_canary.is_fallback is True
    assert ref_canary.checkpoint_id == BUILTIN_FALLBACK_CHECKPOINT_ID
    assert ref_canary.fallback_reason == "epoch_mismatch"
    assert ref_canary.stale_epoch_checkpoint_id == "ckpt_stale"

    # 正常命中 active 后 lease() 可从缓存读出
    ref_good = await r_fb.resolve("rt-1", {"user_id": "u_normal"})
    assert ref_good.is_fallback is False and ref_good.checkpoint_id == "ckpt_good"
    leased = r_fb.lease("rt-1", "ckpt_good")
    assert leased is not None and leased.checkpoint_id == "ckpt_good"
    assert r_fb.lease("rt-1", "ckpt_missing") is None

    # 超管 explicit_id 在 allow_cross_epoch_explicit=False 下同样受世代守卫限制
    ref_exp_fb = await r_fb.resolve("rt-1", {"role": "superadmin"}, explicit_id="ckpt_stale")
    assert ref_exp_fb.is_fallback is True and ref_exp_fb.stale_epoch_checkpoint_id == "ckpt_stale"

    # allow_cross_epoch_explicit=True 时放行超管显式覆盖
    r_exp_allow = DefaultCheckpointResolver(
        store,
        current_app_base_commit="c_new",
        epoch_mismatch_policy="fallback",
        allow_cross_epoch_explicit=True,
    )
    ref_exp_ok = await r_exp_allow.resolve("rt-1", {"role": "superadmin"}, explicit_id="ckpt_stale")
    assert ref_exp_ok.is_fallback is False and ref_exp_ok.checkpoint_id == "ckpt_stale"

    # error 策略抛 CheckpointConflictError(code="CHECKPOINT_STALE_EPOCH", status_code=409)
    r_err = DefaultCheckpointResolver(
        store,
        current_app_base_commit="c_new",
        epoch_mismatch_policy="error",
    )
    with pytest.raises(CheckpointConflictError) as exc_info:
        await r_err.resolve("rt-1", {"user_id": "u_canary"})
    assert exc_info.value.code == "CHECKPOINT_STALE_EPOCH"
    assert exc_info.value.status_code == 409

    with pytest.raises(CheckpointConflictError) as exc_exp:
        await r_err.resolve("rt-1", {"role": "superadmin"}, explicit_id="ckpt_stale")
    assert exc_exp.value.code == "CHECKPOINT_STALE_EPOCH"

    # allow 策略放行
    r_allow = DefaultCheckpointResolver(
        store,
        current_app_base_commit="c_new",
        epoch_mismatch_policy="allow",
    )
    ref_allowed = await r_allow.resolve("rt-1", {"user_id": "u_canary"})
    assert ref_allowed.is_fallback is False and ref_allowed.checkpoint_id == "ckpt_stale"

    # verify_pinned_checkpoint 默认仅验 SHA-256；check_epoch=True 额外拦截跨世代
    stale_pin = PinnedCheckpointRef(
        runtime_key="rt-1",
        checkpoint_id="ckpt_stale",
        checkpoint_sha=stale_canary.content_sha256,
    )
    assert (await r_fb.verify_pinned_checkpoint(stale_pin)).checkpoint_id == "ckpt_stale"
    with pytest.raises(CheckpointConflictError) as exc_v:
        await r_fb.verify_pinned_checkpoint(stale_pin, check_epoch=True)
    assert exc_v.value.code == "CHECKPOINT_STALE_EPOCH"


async def test_resolver_fallback_reasons_missing_and_store_error() -> None:
    store = InMemoryCheckpointStore()
    resolver = DefaultCheckpointResolver(store)
    ref_no_pol = await resolver.resolve("rt-empty", {"user_id": "u1"})
    assert ref_no_pol.is_fallback is True and ref_no_pol.fallback_reason == "missing_policy"

    await store.set_routing(RuntimeRoutingPolicy(runtime_key="rt-empty", active_checkpoint_id="ckpt_ghost"))
    ref_no_rec = await resolver.resolve("rt-empty", {"user_id": "u1"})
    assert ref_no_rec.is_fallback is True and ref_no_rec.fallback_reason == "missing_record"

    class _BrokenStore(InMemoryCheckpointStore):
        async def get_routing(self, runtime_key: str, *, tenant_scope: str = "global") -> RuntimeRoutingPolicy | None:
            raise RuntimeError("db down")

        async def get(
            self,
            runtime_key: str,
            checkpoint_id: str,
            *,
            tenant_scope: str = "global",
        ) -> CheckpointRecord | None:
            raise RuntimeError("db down")

    r_broken = DefaultCheckpointResolver(_BrokenStore())
    ref_err = await r_broken.resolve("rt-empty", {"user_id": "u1"})
    assert ref_err.is_fallback is True and ref_err.fallback_reason == "store_error"
    ref_exp_err = await r_broken.resolve("rt-empty", {"role": "superadmin"}, explicit_id="ckpt_x")
    assert ref_exp_err.is_fallback is True and ref_exp_err.fallback_reason == "store_error"


async def test_admin_service_epoch_annotations_and_routing_guard(caplog: pytest.LogCaptureFixture) -> None:
    store = InMemoryCheckpointStore()
    good = _mk_ckpt("c_good", app_version="1.5.0", app_base_commit="sha_new", status="approved")
    stale = _mk_ckpt("c_stale", app_version="1.4.0", app_base_commit="sha_old", status="canary")
    await store.put(good)
    await store.put(stale)

    svc = CheckpointAdminService(
        checkpoint_store=store,
        default_runtime_key="rt-1",
        current_app_base_commit="sha_new",
        current_app_version="1.5.0",
    )
    items, total, _ = await svc.list_checkpoints_page(runtime_key="rt-1")
    assert total == 2
    by_id = {r.checkpoint_id: r for r in items}
    assert by_id["c_good"].epoch_compatible is True and by_id["c_good"].stale_epoch is False
    assert by_id["c_stale"].epoch_compatible is False and by_id["c_stale"].stale_epoch is True

    detail = await svc.get_checkpoint("c_stale")
    assert detail.record.epoch_compatible is False and detail.record.stale_epoch is True

    # 阻断过期主指针与过期灰度目标
    with pytest.raises(CheckpointConflictError) as exc1:
        await svc.update_routing(active_checkpoint_id="c_stale")
    assert exc1.value.code == "CHECKPOINT_STALE_EPOCH" and exc1.value.status_code == 409

    with pytest.raises(CheckpointConflictError) as exc2:
        await svc.update_routing(
            active_checkpoint_id="c_good",
            canary_rules=[CanaryRoutingRule(checkpoint_id="c_stale", percentage=10)],
        )
    assert exc2.value.code == "CHECKPOINT_STALE_EPOCH"

    # force_override 缺 reason 抛 422
    with pytest.raises(RuntimeErrorBase) as exc3:
        await svc.update_routing(active_checkpoint_id="c_stale", force_override=True, reason="  ")
    assert exc3.value.status_code == 422

    # force_override + reason 放行，并回填 stale_epoch=True，且输出单行审计警告日志（R14-PY-P1-02）
    with caplog.at_level("WARNING", logger="tidaltolabs.agent_runtime.evolve_services"):
        saved = await svc.update_routing(
            active_checkpoint_id="c_good",
            canary_rules=[CanaryRoutingRule(checkpoint_id="c_stale", percentage=10)],
            force_override=True,
            reason="emergency\nrollback ticket-123",
            admin_actor="ops-admin",
        )
    assert saved.epoch_compatible is False and saved.stale_epoch is True
    assert any(
        "跨世代强制覆写路由已放行" in rec.message
        and "ops-admin" in rec.message
        and "c_stale" in rec.message
        and "emergency rollback ticket-123" in rec.message
        and "\n" not in rec.message
        for rec in caplog.records
    )
    got = await svc.get_routing()
    assert got.epoch_compatible is False and got.stale_epoch is True


async def test_composite_audit_store_and_pairing_rules() -> None:
    turn_store = InMemoryAuditStore()
    tool_store = InMemoryAuditStore()
    comp = CompositeAuditStore(turn_store=turn_store, tool_store=tool_store)
    t_rec = TurnAuditRecord(
        run_id="r1",
        conversation_uid="c1",
        user_id="u1",
        mode="default",
        status="succeeded",
    )
    await comp.record_turn_audit(t_rec)
    assert len(await comp.list_turn_audits(conversation_uid="c1")) == 1

    tool_rec = ToolAuditRecord(
        audit_uid="a1",
        run_id="r1",
        conversation_uid="c1",
        user_id="u1",
        mode="default",
        tool_name="calc",
        status="ok",
        ok=True,
    )
    await comp.record_tool_audits_batch([tool_rec])
    assert len(await comp.list_tool_audits(run_id="r1")) == 1

    # C7 pairing pure rules
    call1 = ToolCallBlock(call_id="c1", name="t1", arguments={})
    call2 = ToolCallBlock(call_id="c2", name="t2", arguments={})
    missing = find_missing_sibling_calls([call1, call2], paused_call_id="c1", existing_result_ids=set())
    assert [c.call_id for c in missing] == ["c2"]

    now = datetime.now(timezone.utc)
    ph_msg = build_paused_sibling_placeholder_message(call=call2, placeholder_content="paused", now=now)
    assert ph_msg.metadata["placeholder"] is True
    assert ph_msg.metadata["placeholderCallIds"] == ["c2"]

    blk_dump = make_tool_result_dump(
        call_id="c2",
        name="t2",
        content="paused",
        is_error=False,
        result_kind="hitl_sibling_skipped",
    )
    assert is_row_or_block_placeholder(ph_msg.metadata, blk_dump, "c2") is True
    assert is_row_or_block_placeholder(ph_msg.metadata, {"resultKind": "executed"}, "c9") is False

    new_meta = apply_tool_result_metadata_transition(ph_msg.metadata, call_id="c2", result_kind="executed")
    assert "placeholder" not in new_meta and new_meta["result_kind"] == "executed"

    keep_meta = apply_tool_result_metadata_transition(
        {**ph_msg.metadata, "placeholderCallIds": ["c2", "c3"]},
        call_id="c2",
        result_kind="executed",
    )
    assert keep_meta["placeholder"] is True and keep_meta["placeholderCallIds"] == ["c3"]

    ph_again = apply_tool_result_metadata_transition(
        {},
        call_id="c4",
        result_kind="hitl_waiting",
        placeholder_reason="waiting_approval",
    )
    assert ph_again["placeholder"] is True and ph_again["placeholderReason"] == "waiting_approval"


async def test_in_process_and_callable_job_dispatchers() -> None:
    started = asyncio.Event()
    release = asyncio.Event()

    async def _worker(job_id: str, spec: JobDispatchSpec) -> None:
        if spec.trigger_source == "fail":
            raise RuntimeError("boom")
        started.set()
        await release.wait()

    disp = InProcessAsyncJobDispatcher(_worker, max_concurrency=2)
    assert isinstance(disp, JobDispatcherPort)

    ref = await disp.dispatch(JobDispatchSpec(job_id="j1", runtime_key="rt-1"))
    assert ref.job_id == "j1" and ref.status == "queued"
    await asyncio.wait_for(started.wait(), timeout=2.0)
    assert (await disp.get_status("j1")).status == "running"
    dup = await disp.dispatch(JobDispatchSpec(job_id="j1", runtime_key="rt-1"))
    assert dup.status == "running"
    assert await disp.cancel("j1", reason="stop") is True
    await asyncio.sleep(0.05)
    assert (await disp.get_status("j1")).status == "cancelled"
    assert (await disp.get_status("never")).status == "unknown"

    f_ref = await disp.dispatch(JobDispatchSpec(job_id="j_fail", runtime_key="rt-1", trigger_source="fail"))
    await asyncio.sleep(0.05)
    assert (await disp.get_status(f_ref.job_id)).status == "failed"

    release.set()
    await disp.shutdown(grace_seconds=1.0)

    c_disp = CallableJobDispatcher(
        dispatch_fn=lambda spec: JobDispatchRef(job_id="ext_1", status="queued", backend="k8s"),
        cancel_fn=lambda jid, reason: True,
        status_fn=lambda jid: JobStatusSnapshot(job_id=jid, status="succeeded"),
    )
    assert isinstance(c_disp, JobDispatcherPort)
    assert (await c_disp.dispatch(JobDispatchSpec(runtime_key="rt-1"))).backend == "k8s"
    assert await c_disp.cancel("ext_1") is True
    assert (await c_disp.get_status("ext_1")).status == "succeeded"


def test_webhook_dispatcher_ssrf_and_origin_validation() -> None:
    # 拒绝非 http/https、userinfo、云元数据、非规范 IPv4、CGNAT、IPv6 mapped、链路本地、路径穿越、fragment、跨源
    for bad_url in (
        "file:///etc/passwd",
        "http://user:pass@example.com/hook",
        "http://169.254.169.254/latest/meta-data",
        "http://metadata.google.internal/computeMetadata/v1",
        "http://2130706433/hook",
        "http://0x7f000001/hook",
        "http://0177.0.0.1/hook",
        "http://127.1/hook",
        "http://127.0.0.1/hook",
        "http://[::ffff:169.254.169.254]/hook",
        "http://[::ffff:127.0.0.1]/hook",
        "http://[fd00:ec2::0254]/hook",
        "http://[fe80::1]/hook",
        "http://0.0.0.0/hook",
        "http://100.64.0.1/hook",
        "http://[::ffff:100.64.0.1]/hook",
        "https://example.com/a/../../admin",
        "https://example.com/%2e%2e/admin",
        "https://example.com/%2fadmin",
        "https://example.com/hook#frag",
    ):
        with pytest.raises(ValueError):
            WebhookJobDispatcher(dispatch_url=bad_url)

    # allow_private_networks=True 仍必须拦截云元数据/链路本地/未指定/组播（R14-PY-P1-01）
    for always_blocked in (
        "http://169.254.169.254/latest/meta-data",
        "http://[::ffff:169.254.169.254]/hook",
        "http://[fd00:ec2::0254]/hook",
        "http://[fe80::1]/hook",
        "http://0.0.0.0/hook",
    ):
        with pytest.raises(ValueError):
            WebhookJobDispatcher(dispatch_url=always_blocked, allow_private_networks=True)

    # 禁止 extra_headers 覆盖保留安全头（R14-PY-P2-03）
    for bad_hdr in (
        {"Host": "evil.example"},
        {"content-type": "text/plain"},
        {"Content-Length": "1"},
        {"AUTHORIZATION": "Bearer spoof"},
        {"X-Evolve-Token": "spoof"},
    ):
        with pytest.raises(ValueError, match="保留头"):
            WebhookJobDispatcher(dispatch_url="https://hooks.example.com/dispatch", extra_headers=bad_hdr)

    with pytest.raises(ValueError, match="同源"):
        WebhookJobDispatcher(
            dispatch_url="https://a.example.com/dispatch",
            cancel_url="https://b.example.com/cancel",
        )


async def test_webhook_dispatcher_runtime_ssrf_and_job_id_traversal(monkeypatch: pytest.MonkeyPatch) -> None:
    import socket

    disp = WebhookJobDispatcher(
        dispatch_url="https://hooks.example.com/dispatch",
        cancel_url="https://hooks.example.com/jobs/{job_id}/cancel",
        status_url="https://hooks.example.com/jobs/{job_id}/status",
    )
    # 动态 job_id 拒绝路径穿越、Query/Fragment 注入与编码穿越（R14-PY-P0-01）
    for bad_id in ("", "  ", "..", "../../admin/nuke?confirm=true#frag", "..%2f..%2fsecret", "a/b", "a\nb"):
        with pytest.raises(RuntimeErrorBase) as exc_jid:
            await disp.cancel(bad_id)
        assert exc_jid.value.code == "WEBHOOK_INVALID_JOB_ID"
        with pytest.raises(RuntimeErrorBase) as exc_jid2:
            await disp.get_status(bad_id)
        assert exc_jid2.value.code == "WEBHOOK_INVALID_JOB_ID"

    # 运行期 DNS 解析返回 CGNAT 100.64.0.1 或 ::ffff:100.64.0.1 抛 RuntimeErrorBase WEBHOOK_SSRF_BLOCKED
    for resolved_ip in ("100.64.0.1", "100.127.255.254", "::ffff:100.64.0.1", "169.254.169.254"):
        def _fake_getaddrinfo(
            host: str,
            port: int,
            *args: Any,
            _ip: str = resolved_ip,
            **kwargs: Any,
        ) -> list[Any]:
            family = socket.AF_INET6 if ":" in _ip else socket.AF_INET
            sockaddr = (_ip, port, 0, 0) if family == socket.AF_INET6 else (_ip, port)
            return [(family, socket.SOCK_STREAM, 6, "", sockaddr)]

        monkeypatch.setattr(socket, "getaddrinfo", _fake_getaddrinfo)
        with pytest.raises(RuntimeErrorBase) as exc_dns:
            await disp.dispatch(JobDispatchSpec(runtime_key="rt-1"))
        assert exc_dns.value.code == "WEBHOOK_SSRF_BLOCKED"


async def test_webhook_dispatcher_real_http_and_guards() -> None:
    received: list[tuple[str, dict[str, str], bytes]] = []
    secret = "whsec_test_123"

    class _Handler(http.server.BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            pass

        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length") or "0")
            body = self.rfile.read(length)
            received.append((self.path, {k.lower(): v for k, v in self.headers.items()}, body))
            if self.path == "/redirect":
                self.send_response(302)
                self.send_header("Location", "http://127.0.0.1/other")
                self.end_headers()
                return
            if self.path == "/huge":
                payload = b'{"x":"' + b"a" * 4096 + b'"}'
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)
                return
            if self.path == "/cancel":
                resp = json.dumps({"cancelled": True}).encode("utf-8")
            else:
                resp = json.dumps({"jobId": "wh_job_1", "status": "queued"}).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(resp)))
            self.end_headers()
            self.wfile.write(resp)

        def do_GET(self) -> None:
            resp = json.dumps({"jobId": "wh_job_1", "status": "running"}).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(resp)))
            self.end_headers()
            self.wfile.write(resp)

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        base = f"http://127.0.0.1:{port}"
        # 默认禁止私网/回环（构造期即抛 ValueError，与其余 IP 字面量一致）
        with pytest.raises(ValueError):
            WebhookJobDispatcher(dispatch_url=f"{base}/dispatch")

        # 显式 allow_private_networks=True：验 Bearer + HMAC 签名 + 全链路
        d_ok = WebhookJobDispatcher(
            dispatch_url=f"{base}/dispatch",
            cancel_url=f"{base}/cancel",
            status_url=f"{base}/status/{{job_id}}",
            bearer_token="tok_abc",
            hmac_secret=secret,
            allow_private_networks=True,
            max_response_bytes=2048,
        )
        ref = await d_ok.dispatch(JobDispatchSpec(runtime_key="rt-1", requested_by="admin"))
        assert ref.job_id == "wh_job_1" and ref.status == "queued" and ref.backend == "webhook"
        path, hdrs, raw_body = received[-1]
        assert path == "/dispatch"
        assert hdrs["authorization"] == "Bearer tok_abc"
        expected_sig = hmac.new(
            secret.encode("utf-8"),
            f"{hdrs['x-webhook-timestamp']}.".encode() + raw_body,
            hashlib.sha256,
        ).hexdigest()
        assert hdrs["x-webhook-signature-256"] == f"sha256={expected_sig}"

        assert await d_ok.cancel("wh_job_1", reason="abort") is True
        snap = await d_ok.get_status("wh_job_1")
        assert snap.status == "running"

        # 拦截重定向
        d_redir = WebhookJobDispatcher(dispatch_url=f"{base}/redirect", allow_private_networks=True)
        with pytest.raises(RuntimeErrorBase) as exc_redir:
            await d_redir.dispatch(JobDispatchSpec(runtime_key="rt-1"))
        assert exc_redir.value.code == "WEBHOOK_REDIRECT_BLOCKED"

        # 拦截超限响应体
        d_huge = WebhookJobDispatcher(
            dispatch_url=f"{base}/huge",
            allow_private_networks=True,
            max_response_bytes=1024,
        )
        with pytest.raises(RuntimeErrorBase) as exc_huge:
            await d_huge.dispatch(JobDispatchSpec(runtime_key="rt-1"))
        assert exc_huge.value.code == "WEBHOOK_RESPONSE_TOO_LARGE"
    finally:
        server.shutdown()
        server.server_close()
