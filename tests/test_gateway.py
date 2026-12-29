"""Cache, single-flight, key isolation, budget race over HTTP, auth, rate limit, logs, Ollama."""

import asyncio
import json
import logging
import sqlite3

import httpx

from helpers import (AUTH, RAW_KEY, asgi_client, build_app, chat_body, completion, make_config,
                     provider, ScriptedStream, sse_parts)
from llm_gateway.app import create_app
from llm_gateway.auth import hash_key
from llm_gateway.cache import ResponseCache, cache_key
from llm_gateway.config import KeyConfig, ProviderConfig
from llm_gateway.metrics import Metrics
from llm_gateway.providers import make_provider


def run(coro):
    return asyncio.run(coro)


class Clock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now


def counting_upstream(delay: float = 0.05, fail: bool = False):
    calls = {"n": 0}

    async def handler(request):
        calls["n"] += 1
        await asyncio.sleep(delay)
        if fail:
            return httpx.Response(500)
        return httpx.Response(200, json=completion(prompt=10, completion_tokens=5))

    return calls, handler


def post(app, body, headers=AUTH):
    async def go():
        async with asgi_client(app) as c:
            return await c.post("/v1/chat/completions", json=body, headers=headers)
    return run(go())


def test_single_flight_identical_parallel_requests_make_one_upstream_call():
    calls, handler = counting_upstream()
    app = build_app(make_config([provider("a")]), {"a": handler})

    async def go():
        async with asgi_client(app) as c:
            return await asyncio.gather(*(c.post("/v1/chat/completions", json=chat_body("same"),
                                                 headers=AUTH) for _ in range(20)))

    results = run(go())
    assert calls["n"] == 1
    assert all(r.status_code == 200 for r in results)


def test_single_flight_failure_reaches_every_waiter_and_is_not_cached():
    calls, handler = counting_upstream(fail=True)
    cfg = make_config([provider("a")], max_attempts=1)
    app = build_app(cfg, {"a": handler})

    async def go():
        async with asgi_client(app) as c:
            return await asyncio.gather(*(c.post("/v1/chat/completions", json=chat_body("boom"),
                                                 headers=AUTH) for _ in range(5)))

    results = run(go())
    assert all(r.status_code == 503 for r in results)
    assert calls["n"] == 1  # all waiters shared the one failed call
    post(app, chat_body("boom"))  # nothing cached, so a new call happens
    assert calls["n"] == 2


def test_cache_hit_serves_second_request_without_upstream_call():
    calls, handler = counting_upstream(delay=0)
    app = build_app(make_config([provider("a")]), {"a": handler})
    assert post(app, chat_body("repeat")).status_code == 200
    assert post(app, chat_body("repeat")).status_code == 200
    assert calls["n"] == 1


def test_cache_is_separated_per_api_key():
    calls, handler = counting_upstream(delay=0)
    cfg = make_config([provider("a")])
    other = KeyConfig(name="team-b", key_sha256=hash_key("other-key"))
    from dataclasses import replace
    cfg = replace(cfg, keys=cfg.keys + (other,))
    app = build_app(cfg, {"a": handler})
    post(app, chat_body("same"), headers=AUTH)
    post(app, chat_body("same"), headers=AUTH)
    post(app, chat_body("same"), headers={"Authorization": "Bearer other-key"})
    assert calls["n"] == 2


def test_cache_entries_expire_after_ttl():
    clock = Clock()
    metrics = Metrics()
    cache = ResponseCache(ttl_s=10.0, max_entries=8, clock=clock, metrics=metrics)
    calls = {"n": 0}

    async def compute():
        calls["n"] += 1
        return calls["n"]

    async def go():
        k = cache_key("team", {"messages": []})
        first = await cache.get_or_compute(k, compute)
        clock.now = 9.9
        second = await cache.get_or_compute(k, compute)
        clock.now = 10.1
        third = await cache.get_or_compute(k, compute)
        return first, second, third

    assert run(go()) == (1, 1, 2)


def test_cache_key_ignores_stream_flag_but_not_content():
    a = cache_key("team", {"messages": [{"role": "user", "content": "x"}], "stream": False})
    b = cache_key("team", {"messages": [{"role": "user", "content": "x"}], "stream": True})
    c = cache_key("team", {"messages": [{"role": "user", "content": "y"}]})
    assert a == b and a != c


def test_budget_parallel_requests_never_exceed_limit(tmp_path):
    # Cost of each call is 1 micro-dollar-scale: price 1.0 per 1k on 10+5 tokens = 0.015 USD.
    calls, handler = counting_upstream(delay=0.01)
    cfg = make_config([provider("a")], budget_usd=0.2, cache_ttl=0)
    cfg = type(cfg)(**{**cfg.__dict__, "db_path": str(tmp_path / "budget.db")})
    app = build_app(cfg, {"a": handler})

    async def go():
        async with asgi_client(app) as c:
            return await asyncio.gather(*(
                c.post("/v1/chat/completions", json=chat_body(f"parallel {i}", max_tokens=100),
                       headers=AUTH) for i in range(40)))

    results = run(go())
    ok = sum(r.status_code == 200 for r in results)
    refused = sum(r.status_code == 402 for r in results)
    assert ok + refused == 40 and ok >= 1 and refused >= 1
    conn = sqlite3.connect(tmp_path / "budget.db")
    spent, reserved, limit = conn.execute(
        "SELECT spent_micro, reserved_micro, limit_micro FROM budgets WHERE key_name='team'").fetchone()
    conn.close()
    assert spent <= limit and reserved == 0
    assert calls["n"] == ok


def test_budget_database_holds_no_raw_key(tmp_path):
    cfg = make_config([provider("a")], budget_usd=1.0)
    cfg = type(cfg)(**{**cfg.__dict__, "db_path": str(tmp_path / "b.db")})
    _, handler = counting_upstream(delay=0)
    app = build_app(cfg, {"a": handler})
    post(app, chat_body("x"))
    raw = (tmp_path / "b.db").read_bytes()
    assert RAW_KEY.encode() not in raw


def test_missing_or_wrong_key_is_401():
    _, handler = counting_upstream(delay=0)
    app = build_app(make_config([provider("a")]), {"a": handler})
    assert post(app, chat_body(), headers={}).status_code == 401
    assert post(app, chat_body(), headers={"Authorization": "Bearer nope"}).status_code == 401


def test_rate_limit_token_bucket_with_retry_after():
    clock = Clock()
    _, handler = counting_upstream(delay=0)
    cfg = make_config([provider("a")], rate=1.0, burst=2, cache_ttl=0)
    app = build_app(cfg, {"a": handler}, clock=clock)
    assert post(app, chat_body("1")).status_code == 200
    assert post(app, chat_body("2")).status_code == 200
    r = post(app, chat_body("3"))
    assert r.status_code == 429 and r.headers["Retry-After"] == "1"
    clock.now = 1.0
    assert post(app, chat_body("4")).status_code == 200


def test_invalid_bodies_are_400():
    _, handler = counting_upstream(delay=0)
    app = build_app(make_config([provider("a")]), {"a": handler})
    assert post(app, {"messages": []}).status_code == 400
    assert post(app, {"messages": [{"role": "user", "content": "x"}], "max_tokens": 0}).status_code == 400


def test_logs_carry_request_id_but_never_prompt_text(caplog):
    secret = "SECRET-PROMPT-7f3a"
    _, handler = counting_upstream(delay=0)
    app = build_app(make_config([provider("a")]), {"a": handler})
    with caplog.at_level(logging.INFO, logger="llm_gateway"):
        r = post(app, chat_body(secret))
    text = "\n".join(rec.getMessage() for rec in caplog.records)
    assert r.headers["X-Request-Id"] in text
    assert secret not in text
    events = [json.loads(rec.getMessage())["event"] for rec in caplog.records]
    assert "attempt" in events and "http_request" in events


def test_metrics_endpoint_exposes_counters():
    _, handler = counting_upstream(delay=0)
    app = build_app(make_config([provider("a")]), {"a": handler})
    post(app, chat_body("m"))

    async def go():
        async with asgi_client(app) as c:
            return await c.get("/metrics")

    text = run(go()).text
    assert 'gateway_upstream_attempts_total{outcome="ok",provider="a"} 1.0' in text
    assert "gateway_breaker_state" in text and "gateway_cache_events_total" in text


def test_ollama_adapter_converts_complete_and_stream():
    seen = []

    def handler(request):
        body = json.loads(request.content)
        seen.append(body)
        if body["stream"]:
            parts = [json.dumps({"message": {"content": "Hel"}, "done": False}).encode() + b"\n",
                     json.dumps({"message": {"content": "lo"}, "done": False}).encode() + b"\n",
                     json.dumps({"done": True, "prompt_eval_count": 7, "eval_count": 2}).encode() + b"\n"]
            return httpx.Response(200, stream=ScriptedStream(parts))
        return httpx.Response(200, json={"message": {"content": "Hello"}, "done": True,
                                         "prompt_eval_count": 7, "eval_count": 2})

    cfg = ProviderConfig(name="local", kind="ollama", base_url="http://ollama", model="llama3.2:3b")
    p = make_provider(cfg, Clock(), httpx.MockTransport(handler))
    body = {"messages": [{"role": "user", "content": "hi"}], "max_tokens": 16}
    result = run(p.complete(body))
    assert result["choices"][0]["message"]["content"] == "Hello"
    assert result["usage"] == {"prompt_tokens": 7, "completion_tokens": 2}
    assert seen[0]["options"]["num_predict"] == 16 and seen[0]["options"]["seed"] == 0

    async def collect():
        return [c async for c in p.stream(body)]

    chunks = run(collect())
    text = "".join(c["choices"][0]["delta"].get("content", "") for c in chunks)
    assert text == "Hello"
    assert chunks[-1]["usage"] == {"prompt_tokens": 7, "completion_tokens": 2}


def test_stream_without_done_marker_is_reported_as_truncated():
    chunks = [{"choices": [{"index": 0, "delta": {"content": "a"}, "finish_reason": None}]}]
    parts = sse_parts(chunks, done=False)

    def handler(request):
        return httpx.Response(200, stream=ScriptedStream(parts))

    cfg = make_config([provider("a")], max_attempts=1)
    app = build_app(cfg, {"a": handler})
    r = post(app, chat_body(stream=True))
    assert r.status_code == 200  # the stream had already started, so no fallback
    assert "upstream_stream_error" in r.text and r.text.rstrip().endswith("data: [DONE]")
