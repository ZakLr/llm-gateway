"""Shared builders for offline tests: config, mock upstreams, ASGI client."""

from __future__ import annotations

import time
from collections.abc import Callable
from typing import Any

import httpx
from fastapi import FastAPI

from llm_gateway.app import create_app
from llm_gateway.auth import hash_key
from llm_gateway.config import GatewayConfig, KeyConfig, ProviderConfig

RAW_KEY = "test-key-123"
AUTH = {"Authorization": f"Bearer {RAW_KEY}"}


def provider(name: str, priority: int = 1, **kw: Any) -> ProviderConfig:
    defaults: dict[str, Any] = dict(
        kind="openai", base_url=f"http://{name}", model="m", priority=priority, timeout_s=0.5,
        breaker_failures=3, breaker_reset_s=5.0, input_price_per_1k=1.0, output_price_per_1k=1.0,
    )
    defaults.update(kw)
    return ProviderConfig(name=name, **defaults)


def make_config(
    providers: list[ProviderConfig] | None = None,
    budget_usd: float | None = None,
    policy: str = "priority",
    max_attempts: int = 3,
    cache_ttl: float = 60.0,
    rate: float = 1000.0,
    burst: int = 1000,
    deadline: float = 5.0,
) -> GatewayConfig:
    return GatewayConfig(
        providers=tuple(providers or [provider("a")]),
        keys=(KeyConfig(name="team", key_sha256=hash_key(RAW_KEY), rate_per_s=rate,
                        burst=burst, budget_usd=budget_usd),),
        policy=policy,
        db_path=":memory:",
        max_attempts=max_attempts,
        backoff_base_s=0.001,
        backoff_cap_s=0.002,
        cache_ttl_s=cache_ttl,
        request_deadline_s=deadline,
    )


def build_app(cfg: GatewayConfig, handlers: dict[str, Callable], clock=time.monotonic) -> FastAPI:
    transports = {name: httpx.MockTransport(h) for name, h in handlers.items()}
    return create_app(cfg, transports=transports, clock=clock)


def asgi_client(app: FastAPI) -> httpx.AsyncClient:
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://gw")


def chat_body(text: str = "hello there", stream: bool = False, **extra: Any) -> dict[str, Any]:
    return {"model": "client-model", "messages": [{"role": "user", "content": text}],
            "stream": stream, **extra}


def completion(prompt: int = 10, completion_tokens: int = 5, text: str = "ok") -> dict[str, Any]:
    return {
        "id": "c1", "object": "chat.completion", "model": "m",
        "choices": [{"index": 0, "message": {"role": "assistant", "content": text},
                     "finish_reason": "stop"}],
        "usage": {"prompt_tokens": prompt, "completion_tokens": completion_tokens,
                  "total_tokens": prompt + completion_tokens},
    }


class ScriptedStream(httpx.AsyncByteStream):
    """Yields given byte parts, then optionally raises (simulates a cut connection)."""

    def __init__(self, parts: list[bytes], error: Exception | None = None) -> None:
        self._parts = parts
        self._error = error

    async def __aiter__(self):
        for part in self._parts:
            yield part
        if self._error is not None:
            raise self._error


def sse_parts(chunks: list[dict[str, Any]], done: bool = True) -> list[bytes]:
    import json

    parts = [f"data: {json.dumps(c)}\n\n".encode() for c in chunks]
    if done:
        parts.append(b"data: [DONE]\n\n")
    return parts
