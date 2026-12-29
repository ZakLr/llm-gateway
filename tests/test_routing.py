"""Routing policies, fallback rules, deadlines and mid-stream failure."""

import asyncio
import json
import random

import httpx
import pytest

from helpers import (AUTH, ScriptedStream, asgi_client, build_app, chat_body, completion,
                     make_config, provider, sse_parts)
from llm_gateway.config import ProviderConfig
from llm_gateway.providers import make_provider
from llm_gateway.router import Router, backoff_delay
from llm_gateway.metrics import Metrics
from llm_gateway.config import GatewayConfig
import time


def ok(request):
    return httpx.Response(200, json=completion())


def server_error(request):
    return httpx.Response(500, json={"error": "boom"})


def run(coro):
    return asyncio.run(coro)


def test_fallback_on_5xx_reaches_backup():
    seen = []

    def backup(request):
        seen.append("backup")
        return httpx.Response(200, json=completion())

    cfg = make_config([provider("a", 1), provider("b", 2)])
    app = build_app(cfg, {"a": server_error, "b": backup})

    async def go():
        async with asgi_client(app) as c:
            return await c.post("/v1/chat/completions", json=chat_body(), headers=AUTH)

    r = run(go())
    assert r.status_code == 200 and r.headers["X-Gateway-Provider"] == "b"
    assert seen == ["backup"]


@pytest.mark.parametrize("status", [429, 503])
def test_fallback_on_429_and_503(status):
    cfg = make_config([provider("a", 1), provider("b", 2)])
    app = build_app(cfg, {"a": lambda r: httpx.Response(status), "b": ok})

    async def go():
        async with asgi_client(app) as c:
            return await c.post("/v1/chat/completions", json=chat_body(), headers=AUTH)

    assert run(go()).headers["X-Gateway-Provider"] == "b"


def test_fallback_on_timeout():
    async def slow(request):
        await asyncio.sleep(2.0)
        return httpx.Response(200, json=completion())

    cfg = make_config([provider("a", 1, timeout_s=0.05), provider("b", 2)])
    app = build_app(cfg, {"a": slow, "b": ok})

    async def go():
        async with asgi_client(app) as c:
            return await c.post("/v1/chat/completions", json=chat_body(), headers=AUTH)

    r = run(go())
    assert r.status_code == 200 and r.headers["X-Gateway-Provider"] == "b"


def test_client_error_is_not_retried_on_another_provider():
    backup_calls = []

    def backup(request):
        backup_calls.append(1)
        return ok(request)

    cfg = make_config([provider("a", 1), provider("b", 2)])
    app = build_app(cfg, {"a": lambda r: httpx.Response(400, json={}), "b": backup})

    async def go():
        async with asgi_client(app) as c:
            return await c.post("/v1/chat/completions", json=chat_body(), headers=AUTH)

    r = run(go())
    assert r.status_code == 400 and r.json()["error"]["type"] == "upstream_rejected"
    assert backup_calls == []


def test_all_providers_failing_returns_503():
    cfg = make_config([provider("a", 1), provider("b", 2)], max_attempts=4)
    app = build_app(cfg, {"a": server_error, "b": server_error})

    async def go():
        async with asgi_client(app) as c:
            return await c.post("/v1/chat/completions", json=chat_body(), headers=AUTH)

    r = run(go())
    assert r.status_code == 503 and r.json()["error"]["type"] == "all_providers_failed"


def test_deadline_stops_retries_with_504():
    async def slow(request):
        await asyncio.sleep(0.3)
        return httpx.Response(500)

    cfg = make_config([provider("a", 1, timeout_s=0.2)], deadline=0.25, max_attempts=10)
    app = build_app(cfg, {"a": slow})

    async def go():
        async with asgi_client(app) as c:
            return await c.post("/v1/chat/completions", json=chat_body(), headers=AUTH)

    r = run(go())
    assert r.status_code == 504 and r.json()["error"]["type"] == "deadline_exceeded"


def test_priority_order_and_cheapest_order():
    metrics = Metrics()
    clock = time.monotonic
    cheap = make_provider(provider("cheap", 2, input_price_per_1k=0.1, output_price_per_1k=0.1), clock)
    dear = make_provider(provider("dear", 1, input_price_per_1k=2.0, output_price_per_1k=2.0), clock)
    base = make_config([provider("x")])
    pri = Router([cheap, dear], base, metrics, clock, random.Random(0))
    assert [p.name for p in pri.order()] == ["dear", "cheap"]
    cfg = GatewayConfig(providers=base.providers, keys=base.keys, policy="cheapest")
    cheapest = Router([cheap, dear], cfg, metrics, clock, random.Random(0))
    assert [p.name for p in cheapest.order()] == ["cheap", "dear"]


def test_weighted_order_is_reproducible_with_seed_and_respects_weights():
    clock = time.monotonic
    a = make_provider(provider("a", weight=9), clock)
    b = make_provider(provider("b", weight=1), clock)
    base = make_config([provider("x")])
    cfg = GatewayConfig(providers=base.providers, keys=base.keys, policy="weighted")
    first = [Router([a, b], cfg, Metrics(), clock, random.Random(7)).order()[0].name for _ in range(1)]
    again = [Router([a, b], cfg, Metrics(), clock, random.Random(7)).order()[0].name for _ in range(1)]
    assert first == again
    rng = random.Random(1)
    r = Router([a, b], cfg, Metrics(), clock, rng)
    firsts = [r.order()[0].name for _ in range(1000)]
    assert firsts.count("a") > 800


def test_backoff_is_jittered_and_capped():
    rng = random.Random(3)
    for attempt in range(1, 10):
        d = backoff_delay(0.05, 1.0, attempt, rng)
        assert 0.0 <= d <= 1.0


def test_stream_falls_back_before_first_token():
    def dead(request):
        return httpx.Response(503)

    def backup(request):
        return httpx.Response(200, stream=ScriptedStream(sse_parts(
            [{"choices": [{"index": 0, "delta": {"content": "hi"}, "finish_reason": None}]}])))

    cfg = make_config([provider("a", 1), provider("b", 2)])
    app = build_app(cfg, {"a": dead, "b": backup})

    async def go():
        async with asgi_client(app) as c:
            return await c.post("/v1/chat/completions", json=chat_body(stream=True), headers=AUTH)

    r = run(go())
    assert r.headers["X-Gateway-Provider"] == "b"
    assert b'"hi"' in r.content and r.content.endswith(b"data: [DONE]\n\n")


def test_midstream_failure_never_switches_provider_and_ends_with_error_event():
    backup_calls = []

    def cut(request):
        chunks = [{"choices": [{"index": 0, "delta": {"content": f"w{i} "}, "finish_reason": None}]}
                  for i in range(2)]
        parts = sse_parts(chunks, done=False)
        return httpx.Response(200, stream=ScriptedStream(
            parts, error=httpx.RemoteProtocolError("connection cut")))

    def backup(request):
        backup_calls.append(1)
        return ok(request)

    cfg = make_config([provider("a", 1), provider("b", 2)])
    app = build_app(cfg, {"a": cut, "b": backup})

    async def go():
        async with asgi_client(app) as c:
            return await c.post("/v1/chat/completions", json=chat_body(stream=True), headers=AUTH)

    r = run(go())
    assert backup_calls == []
    body = r.content.decode()
    assert '"w0 "' in body and '"w1 "' in body
    assert "upstream_stream_error" in body
    assert body.rstrip().endswith("data: [DONE]")
