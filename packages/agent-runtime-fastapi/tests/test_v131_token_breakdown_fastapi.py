"""v1.3.1 FastAPI Worker 上报事件 Token 细项零 DDL 透传与单调合并回归测试。"""

from __future__ import annotations

from typing import Any

import pytest
from fastapi import Depends, FastAPI, Header, HTTPException
from fastapi.testclient import TestClient
from tidaltolabs.agent_runtime import InMemoryCheckpointStore, InMemoryEvolveRunStore

from tidaltolabs.agent_runtime_fastapi import WorkerRunEventBody, create_evolve_worker_router
from tidaltolabs.agent_runtime_fastapi.evolve_worker_handlers import _merge_token_breakdown


def _worker_auth(x_worker_token: str = Header(default="")) -> str:
    if x_worker_token != "wrk-ok":
        raise HTTPException(status_code=401, detail="unauthorized")
    return "worker-1"


def _make_client() -> TestClient:
    app = FastAPI()
    app.include_router(
        create_evolve_worker_router(
            checkpoint_store=InMemoryCheckpointStore(),
            evolve_run_store=InMemoryEvolveRunStore(),
            worker_auth_dependency=Depends(_worker_auth),
        )
    )
    return TestClient(app)


def test_token_breakdown_create_monotonic_merge_and_aliases() -> None:
    """首次创建写入、后续单调 max 合并、保留 eval_summary 既有键且兼容 camelCase / snake_case。"""
    client = _make_client()
    headers = {"X-Worker-Token": "wrk-ok"}

    # 1. 首次创建：使用 camelCase 传入细项并携带 eval_summary 业务键
    r1 = client.post(
        "/internal/evolve/runs",
        json={
            "evolveRunId": "ev_tok_1",
            "runtimeKey": "rt-tok",
            "tenantScope": "tenant_a",
            "stage": "collecting",
            "tokensUsed": 150,
            "promptTokens": 100,
            "completionTokens": 40,
            "cachedTokens": 20,
            "reasoningTokens": 10,
            "evalSummary": {
                "baseline": {"score": 0.72},
                "best_candidate": "cand_0",
                "outcomes": ["pass"],
            },
        },
        headers=headers,
    )
    assert r1.status_code == 200
    assert r1.json()["evalSummary"] == {
        "baseline": {"score": 0.72},
        "best_candidate": "cand_0",
        "outcomes": ["pass"],
        "token_breakdown": {
            "prompt_tokens": 100,
            "completion_tokens": 40,
            "cached_tokens": 20,
            "reasoning_tokens": 10,
        },
    }

    # 2. 后续更新：使用 snake_case，较小值不回退，较大值前进，未传字段与既有业务键保留
    r2 = client.post(
        "/internal/evolve/runs",
        json={
            "evolve_run_id": "ev_tok_1",
            "runtime_key": "rt-tok",
            "tenant_scope": "tenant_a",
            "stage": "probing",
            "tokens_used": 260,
            "prompt_tokens": 80,
            "completion_tokens": 90,
            "reasoning_tokens": 0,
            "eval_summary": {
                "best_candidate": "cand_1",
                "token_breakdown": {"prompt_tokens": 50, "cached_tokens": 35, "extra_metric": "keep"},
            },
        },
        headers=headers,
    )
    assert r2.status_code == 200
    assert r2.json()["tokensUsed"] == 260
    assert r2.json()["evalSummary"] == {
        "baseline": {"score": 0.72},
        "best_candidate": "cand_1",
        "outcomes": ["pass"],
        "token_breakdown": {
            "prompt_tokens": 100,
            "completion_tokens": 90,
            "cached_tokens": 35,
            "reasoning_tokens": 10,
            "extra_metric": "keep",
        },
    }

    # 3. 跨租户覆写依然返回 409
    r_cross = client.post(
        "/internal/evolve/runs",
        json={
            "evolveRunId": "ev_tok_1",
            "runtimeKey": "rt-tok",
            "tenantScope": "tenant_b",
            "stage": "probing",
            "promptTokens": 999,
        },
        headers=headers,
    )
    assert r_cross.status_code == 409

    # 4. 未传 eval_summary 仅更新细项时保留全部其他键
    r3 = client.post(
        "/internal/evolve/runs",
        json={
            "evolveRunId": "ev_tok_1",
            "runtimeKey": "rt-tok",
            "tenantScope": "tenant_a",
            "stage": "promoted",
            "promptTokens": 180,
        },
        headers=headers,
    )
    assert r3.status_code == 200
    assert r3.json()["stage"] == "promoted"
    assert r3.json()["evalSummary"]["baseline"] == {"score": 0.72}
    assert r3.json()["evalSummary"]["outcomes"] == ["pass"]
    assert r3.json()["evalSummary"]["token_breakdown"]["prompt_tokens"] == 180
    assert r3.json()["evalSummary"]["token_breakdown"]["extra_metric"] == "keep"

    # 5. 终态不可覆写：后到事件即便带更大细项也不改写已有记录
    r4 = client.post(
        "/internal/evolve/runs",
        json={
            "evolveRunId": "ev_tok_1",
            "runtimeKey": "rt-tok",
            "tenantScope": "tenant_a",
            "stage": "failed",
            "promptTokens": 9999,
            "reasoningTokens": 888,
        },
        headers=headers,
    )
    assert r4.status_code == 200
    assert r4.json()["stage"] == "promoted"
    assert r4.json()["evalSummary"]["token_breakdown"]["prompt_tokens"] == 180
    assert r4.json()["evalSummary"]["token_breakdown"]["reasoning_tokens"] == 10


def test_token_breakdown_zero_intrusion_and_explicit_zero() -> None:
    """四个细项全为 None 时保持原 eval_summary 逻辑零侵入；显式 0 仍会写入 token_breakdown。"""
    client = _make_client()
    headers = {"X-Worker-Token": "wrk-ok"}

    # 未传细项且未传 eval_summary -> evalSummary 维持 None
    r1 = client.post(
        "/internal/evolve/runs",
        json={"evolveRunId": "ev_noop", "runtimeKey": "rt-tok", "stage": "collecting"},
        headers=headers,
    )
    assert r1.status_code == 200
    assert r1.json()["evalSummary"] is None

    # 未传细项但传 eval_summary -> 原样写入不注入 token_breakdown
    r2 = client.post(
        "/internal/evolve/runs",
        json={
            "evolveRunId": "ev_noop",
            "runtimeKey": "rt-tok",
            "stage": "diagnosing",
            "evalSummary": {"baseline": {"score": 0.5}},
        },
        headers=headers,
    )
    assert r2.status_code == 200
    assert r2.json()["evalSummary"] == {"baseline": {"score": 0.5}}

    # 未传细项更新 eval_summary -> 维持原替换语义零侵入
    r3 = client.post(
        "/internal/evolve/runs",
        json={
            "evolveRunId": "ev_noop",
            "runtimeKey": "rt-tok",
            "stage": "probing",
            "evalSummary": {"outcomes": ["ok"]},
        },
        headers=headers,
    )
    assert r3.status_code == 200
    assert r3.json()["evalSummary"] == {"outcomes": ["ok"]}

    # 首次创建显式传 0 -> 正常记录
    r_zero = client.post(
        "/internal/evolve/runs",
        json={
            "evolveRunId": "ev_zero",
            "runtimeKey": "rt-tok",
            "stage": "collecting",
            "cachedTokens": 0,
        },
        headers=headers,
    )
    assert r_zero.status_code == 200
    assert r_zero.json()["evalSummary"] == {"token_breakdown": {"cached_tokens": 0}}


@pytest.mark.parametrize(
    "field_name",
    [
        "promptTokens",
        "completionTokens",
        "cachedTokens",
        "reasoningTokens",
        "prompt_tokens",
        "completion_tokens",
        "cached_tokens",
        "reasoning_tokens",
    ],
)
def test_token_breakdown_negative_values_return_422(field_name: str) -> None:
    """任一 Token 细项传入负数时必须返回 422。"""
    client = _make_client()
    r = client.post(
        "/internal/evolve/runs",
        json={
            "evolveRunId": "ev_neg",
            "runtimeKey": "rt-tok",
            "stage": "collecting",
            field_name: -1,
        },
        headers={"X-Worker-Token": "wrk-ok"},
    )
    assert r.status_code == 422


def test_merge_token_breakdown_ignores_invalid_existing_values() -> None:
    """历史或嵌套 token_breakdown 含 bool/负数/非 Mapping 时不污染单调统计。"""
    body = WorkerRunEventBody(
        evolve_run_id="ev_edge",
        runtime_key="rt-tok",
        stage="collecting",
        reasoning_tokens=12,
    )
    existing: dict[str, Any] = {
        "baseline": 0.6,
        "token_breakdown": {
            "prompt_tokens": True,
            "completion_tokens": -5,
            "cached_tokens": 20,
            "note": "old",
        },
    }
    incoming: dict[str, Any] = {
        "token_breakdown": {
            "prompt_tokens": 30,
            "cached_tokens": False,
            "note": "new",
        }
    }
    merged = _merge_token_breakdown(existing, incoming, body)
    assert merged == {
        "baseline": 0.6,
        "token_breakdown": {
            "prompt_tokens": 30,
            "cached_tokens": 20,
            "reasoning_tokens": 12,
            "note": "new",
        },
    }
    # 非 Mapping 的历史 token_breakdown 不应抛异常
    assert _merge_token_breakdown({"token_breakdown": "corrupted"}, None, body) == {
        "token_breakdown": {"reasoning_tokens": 12}
    }
    # 不原地污染输入字典
    assert existing["token_breakdown"]["note"] == "old"
