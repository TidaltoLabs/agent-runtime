"""v1.3 GA 修瑕回归测试（FastAPI 适配层）：R1 分页响应头、R2 全段表面检视、R3 审阅显示名、R4a 旧 handlers 下推。"""

from __future__ import annotations

from collections.abc import AsyncIterator
from types import SimpleNamespace
from typing import Any

import pytest
from fastapi import Depends, FastAPI, Header
from fastapi.responses import JSONResponse
from fastapi.testclient import TestClient
from tidaltolabs.agent_core import ModeSpec, TurnInput
from tidaltolabs.agent_runtime import (
    CheckpointRecord,
    CheckpointStatus,
    EventToFrameMapper,
    EvolveRunRecord,
    InMemoryCheckpointStore,
    InMemoryConversationStore,
    InMemoryEvolveRunStore,
    InMemoryRunBroker,
    TurnLifecycleCoordinator,
    TurnPorts,
    TurnRunner,
    TurnRunnerConfig,
)

from tidaltolabs.agent_runtime_fastapi import (
    AgentRuntimeHandlers,
    RequestUser,
    create_evolve_admin_router,
    create_fastapi_router,
)
from tidaltolabs.agent_runtime_fastapi.evolve_admin_handlers import (
    _build_surface_diff,
    _count_bundle_assets,
    _extract_bundle_surface_map,
    _parse_sections,
    _truncate_text,
)
from tidaltolabs.agent_runtime_fastapi.evolve_routers import _extract_actor_display_name


class _DummyApp:
    def __init__(self) -> None:
        self.registry = _NoopRegistry()
        self.prompt_catalog = None
        self._modes = {"default": ModeSpec(name="default", description="默认", system_prompt="sys")}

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


def _make_coordinator() -> TurnLifecycleCoordinator:
    runner = TurnRunner(
        app=_DummyApp(),  # type: ignore[arg-type]
        ports=TurnPorts(history=InMemoryConversationStore()),
        config=TurnRunnerConfig(runtime_key="demo-rt"),
    )
    return TurnLifecycleCoordinator(broker=InMemoryRunBroker(), runner=runner)


def _json_response_wrapper(data: Any) -> JSONResponse:
    serialized: Any
    if isinstance(data, list):
        serialized = [
            item.model_dump(mode="json", by_alias=True) if hasattr(item, "model_dump") else item
            for item in data
        ]
    elif hasattr(data, "model_dump"):
        serialized = data.model_dump(mode="json", by_alias=True)
    else:
        serialized = data
    return JSONResponse(status_code=200, content={"code": 0, "data": serialized})


@pytest.mark.asyncio
async def test_r1_pagination_headers_preserved_on_json_response_wrapper() -> None:
    """R1：response_wrapper 直接返回 JSONResponse 时，列表端点仍须保留 X-Total-Count 与 X-Has-More。"""
    ckpt_store = InMemoryCheckpointStore()
    ev_store = InMemoryEvolveRunStore()
    for i in range(3):
        await ckpt_store.put(
            CheckpointRecord(runtime_key="rt", checkpoint_id=f"c{i}", app_version="1.3.0", bundle={"v": i})
        )
        await ev_store.create_run(
            EvolveRunRecord(evolve_run_id=f"r{i}", runtime_key="rt", app_version="1.3.0", stage="collecting")
        )

    def _admin() -> dict[str, Any]:
        return {"username": "adm", "display_name": "Admin Display"}

    app = FastAPI()
    app.include_router(
        create_evolve_admin_router(
            checkpoint_store=ckpt_store,
            evolve_run_store=ev_store,
            default_runtime_key="rt",
            admin_auth_dependency=Depends(_admin),
            response_wrapper=_json_response_wrapper,
        )
    )
    client = TestClient(app)

    r_ckpts = client.get("/checkpoints", params={"limit": 2, "offset": 0})
    assert r_ckpts.status_code == 200
    assert r_ckpts.headers["x-total-count"] == "3"
    assert r_ckpts.headers["x-has-more"] == "true"
    assert r_ckpts.json()["code"] == 0 and len(r_ckpts.json()["data"]) == 2

    r_runs = client.get("/evolve/runs", params={"limit": 2, "offset": 2})
    assert r_runs.status_code == 200
    assert r_runs.headers["x-total-count"] == "3"
    assert r_runs.headers["x-has-more"] == "false"
    assert r_runs.json()["code"] == 0 and len(r_runs.json()["data"]) == 1


@pytest.mark.asyncio
async def test_r2_declarative_surface_map_diff_truncation_and_leak_scan() -> None:
    """R2：re-export 符号兼容、扩展全部声明式顶级段并验证 diff、max_bytes 截断与大小写不敏感泄密拦截。"""
    assert callable(_parse_sections)
    assert callable(_count_bundle_assets)
    assert callable(_truncate_text)

    parent_bundle: dict[str, Any] = {
        "system_prompts": {"core": "base"},
        "hook_configs": {"pre_turn": {"timeoutMs": 100}},
        "lexicon_overlay": {"terms": {"foo": "bar"}},
        "guardrails": [{"id": "g1", "enabled": True}],
        "skills": {"sql": "v1"},
        "safety_budgets": {"maxTokens": 1000},
        "policy_overrides": {"allowExport": False},
        "empty_list": [],
    }
    cur_bundle: dict[str, Any] = {
        "system_prompts": {"core": "base"},
        "hook_configs": {"pre_turn": {"timeoutMs": 250}},
        "lexicon_overlay": {"terms": {"foo": "baz"}},
        "guardrails": [{"id": "g1", "enabled": True}, {"id": "g2", "enabled": False}],
        "skills": {"sql": "v1"},
        "safetyBudgets": {"maxTokens": 2000},
        "policyOverrides": {},
        "hookConfigs": None,
        "lexiconOverlay": [],
    }
    smap = _extract_bundle_surface_map(cur_bundle)
    assert "system_prompts/core" in smap
    assert "hook_configs/pre_turn" in smap
    assert "lexicon_overlay/terms" in smap
    assert "guardrails" in smap
    assert "safetyBudgets/maxTokens" in smap
    # 空集合与 None 必须跳过
    assert "policyOverrides" not in smap
    assert "hookConfigs" not in smap
    assert "lexiconOverlay" not in smap

    diff = _build_surface_diff(cur_bundle, parent_bundle)
    assert diff["hasParent"] is True
    assert "hook_configs/pre_turn" in diff["changed"]
    assert "lexicon_overlay/terms" in diff["changed"]
    assert "guardrails" in diff["changed"]
    assert "safetyBudgets/maxTokens" in diff["added"]
    assert "safety_budgets/maxTokens" in diff["removed"]
    assert "policy_overrides/allowExport" in diff["removed"]
    assert "timeoutMs" in diff["unifiedDiff"]

    # 通过 FastAPI 检视接口验证：仅改 hook_configs/lexicon_overlay 亦产出 surfaceDiff、超限截断、泄密拦截
    store = InMemoryCheckpointStore()
    await store.put(
        CheckpointRecord(
            runtime_key="rt",
            checkpoint_id="ckpt_p",
            bundle={
                "system_prompts": {"core": "same"},
                "hook_configs": {"h1": {"retry": 1}},
                "lexicon_overlay": {"map": {"a": "1"}},
            },
        )
    )
    await store.put(
        CheckpointRecord(
            runtime_key="rt",
            checkpoint_id="ckpt_c",
            parent_id="ckpt_p",
            bundle={
                "system_prompts": {"core": "same"},
                "hook_configs": {"h1": {"retry": 3}},
                "lexicon_overlay": {"map": {"a": "2", "note": "x" * 2000}},
            },
        )
    )
    await store.put(
        CheckpointRecord(
            runtime_key="rt",
            checkpoint_id="ckpt_leak",
            bundle={"hook_configs": {"h1": {"secret": "MY_LEAK_TOKEN"}}},
        )
    )

    def _admin() -> dict[str, Any]:
        return {"username": "adm"}

    app = FastAPI()
    app.include_router(
        create_evolve_admin_router(
            checkpoint_store=store,
            default_runtime_key="rt",
            admin_auth_dependency=Depends(_admin),
            leak_markers=("my_leak_token",),
        )
    )
    client = TestClient(app)

    r_ok = client.get("/checkpoints/ckpt_c/inspection", params={"maxBytes": 1024})
    assert r_ok.status_code == 200
    insp = r_ok.json()
    assert insp["surfaceDiff"]["changed"] == ["hook_configs/h1", "lexicon_overlay/map"]
    assert insp["truncated"] is True

    r_leak = client.get("/checkpoints/ckpt_leak/inspection")
    assert r_leak.status_code == 400


@pytest.mark.asyncio
async def test_r3_server_extracted_display_name_override_and_fallback() -> None:
    """R3：服务端 display_name 提取覆盖客户端伪造值，缺失时回退 body.reviewed_by_name。"""
    assert _extract_actor_display_name(None) is None
    assert _extract_actor_display_name("alice") is None
    assert _extract_actor_display_name({"display_name": "  张明  ", "name": "Fallback"}) == "张明"
    assert _extract_actor_display_name({"displayName": "Alice D"}) == "Alice D"
    assert _extract_actor_display_name({"full_name": "Alice F"}) == "Alice F"
    assert _extract_actor_display_name({"fullName": "Alice Camel"}) == "Alice Camel"
    assert _extract_actor_display_name({"name": "Alice N"}) == "Alice N"
    assert _extract_actor_display_name({"display_name": "   "}) is None
    assert _extract_actor_display_name(SimpleNamespace(display_name="Obj DN")) == "Obj DN"
    assert _extract_actor_display_name(SimpleNamespace(displayName="Obj dN")) == "Obj dN"
    assert _extract_actor_display_name(SimpleNamespace(full_name="Obj FN")) == "Obj FN"
    assert _extract_actor_display_name(SimpleNamespace(fullName="Obj fN")) == "Obj fN"
    assert _extract_actor_display_name(SimpleNamespace(name="Obj N")) == "Obj N"
    assert _extract_actor_display_name(SimpleNamespace(username="only_u")) is None

    store = InMemoryCheckpointStore()
    for cid in ("c1", "c2", "c3"):
        await store.put(CheckpointRecord(runtime_key="demo-rt", checkpoint_id=cid, bundle={"v": cid}))

    def _admin_with_mode(x_mode: str = Header(default="dict")) -> Any:
        if x_mode == "dict":
            return {"username": "u_adm", "display_name": "服务端管理员"}
        if x_mode == "no_dn":
            return RequestUser(user_id="u2", username="u_no_dn")
        return SimpleNamespace(username="u_custom", principal={"label": "自定义名"})

    def _user() -> RequestUser:
        return RequestUser(user_id="u1", username="u1")

    # 1. 独立路由：服务端显示名覆盖 vs 回退
    app = FastAPI()
    app.include_router(
        create_evolve_admin_router(
            checkpoint_store=store,
            default_runtime_key="demo-rt",
            admin_auth_dependency=Depends(_admin_with_mode),
        )
    )
    client = TestClient(app)
    r1 = client.post(
        "/checkpoints/c1/review",
        json={"decision": "approve", "reviewedByName": "客户端伪造名"},
        headers={"X-Mode": "dict"},
    )
    assert r1.status_code == 200
    assert r1.json()["reviewedBy"] == "u_adm"
    assert r1.json()["reviewedByName"] == "服务端管理员"

    r2 = client.post(
        "/checkpoints/c2/review",
        json={"decision": "approve", "reviewedByName": "回退显示名"},
        headers={"X-Mode": "no_dn"},
    )
    assert r2.status_code == 200
    assert r2.json()["reviewedByName"] == "回退显示名"

    # 2. create_fastapi_router 透传自定义 admin_display_name_extractor
    def _custom_extractor(actor: Any) -> str | None:
        if not isinstance(actor, SimpleNamespace):
            return None
        return actor.principal.get("label") if isinstance(actor.principal, dict) else None

    app2 = FastAPI()
    app2.include_router(
        create_fastapi_router(
            _make_coordinator(),
            auth_dependency=Depends(_user),
            checkpoint_store=store,
            admin_auth_dependency=Depends(_admin_with_mode),
            admin_display_name_extractor=_custom_extractor,
            include_evolve_admin=True,
        )
    )
    client2 = TestClient(app2)
    r3 = client2.post(
        "/checkpoints/c3/review",
        json={"decision": "approve", "reviewedByName": "应被覆盖"},
        headers={"X-Mode": "custom"},
    )
    assert r3.status_code == 200
    assert r3.json()["reviewedByName"] == "自定义名"


@pytest.mark.asyncio
async def test_r4_legacy_handlers_list_checkpoints_app_version_pushdown_and_fallback() -> None:
    """R4a：旧 AgentRuntimeHandlers.list_checkpoints 对支持 app_version/VAR_KEYWORD 的 Store 下推，老 Store 兜底。"""
    coord = _make_coordinator()

    # 1. 支持 app_version 的 Store：不会因 limit=1 截断后才过滤导致空列表
    modern_store = InMemoryCheckpointStore()
    await modern_store.put(
        CheckpointRecord(runtime_key="demo-rt", checkpoint_id="c_old", app_version="1.0.0", bundle={"v": 1})
    )
    await modern_store.put(
        CheckpointRecord(runtime_key="demo-rt", checkpoint_id="c_new", app_version="2.0.0", bundle={"v": 2})
    )
    h_modern = AgentRuntimeHandlers(coord, checkpoint_store=modern_store)
    res_modern = await h_modern.list_checkpoints(app_version="1.0.0", limit=1, offset=0)
    assert [r.checkpoint_id for r in res_modern] == ["c_old"]

    # 2. 接受 **kwargs (VAR_KEYWORD) 的 Store：同样下推 app_version
    captured_kwargs: dict[str, Any] = {}

    class _KwargsStore:
        async def list_checkpoints(self, runtime_key: str | None = None, **kwargs: Any) -> list[CheckpointRecord]:
            del runtime_key
            captured_kwargs.update(kwargs)
            return [CheckpointRecord(runtime_key="demo-rt", checkpoint_id="c_kw", app_version="3.0.0", bundle={})]

    h_kw = AgentRuntimeHandlers(coord, checkpoint_store=_KwargsStore())  # type: ignore[arg-type]
    res_kw = await h_kw.list_checkpoints(app_version="3.0.0", limit=5)
    assert captured_kwargs.get("app_version") == "3.0.0"
    assert [r.checkpoint_id for r in res_kw] == ["c_kw"]

    # 3. 老自定义 Store（无 app_version 形参且无 **kwargs）：平滑回退内存过滤，不抛 TypeError
    class _LegacyStore:
        async def list_checkpoints(
            self,
            runtime_key: str | None = None,
            *,
            tenant_scope: str = "global",
            status: CheckpointStatus | None = None,
            limit: int = 50,
            offset: int = 0,
        ) -> list[CheckpointRecord]:
            del runtime_key, tenant_scope, status, limit, offset
            return [
                CheckpointRecord(runtime_key="demo-rt", checkpoint_id="leg_1", app_version="1.0.0", bundle={}),
                CheckpointRecord(runtime_key="demo-rt", checkpoint_id="leg_2", app_version="2.0.0", bundle={}),
            ]

    h_leg = AgentRuntimeHandlers(coord, checkpoint_store=_LegacyStore())  # type: ignore[arg-type]
    res_leg = await h_leg.list_checkpoints(app_version="2.0.0")
    assert [r.checkpoint_id for r in res_leg] == ["leg_2"]
