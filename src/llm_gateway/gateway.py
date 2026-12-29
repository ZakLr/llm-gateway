"""Request pipeline: auth, rate limit, cache and single-flight, budget reservation, routing."""

from __future__ import annotations

import json
import math
import time
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass
from typing import Any

from .auth import bearer_token, hash_key
from .budget import Budget, usd_to_micro
from .cache import ResponseCache, cache_key
from .config import GatewayConfig, KeyConfig
from .errors import GatewayError
from .events import emit
from .metrics import Metrics
from .providers import Provider
from .ratelimit import RateLimiter
from .router import Router

Body = dict[str, Any]


def cost_micro(provider: Provider, usage: dict[str, Any] | None) -> int:
    if not usage:
        return 0
    usd = (
        usage.get("prompt_tokens", 0) * provider.cfg.input_price_per_1k
        + usage.get("completion_tokens", 0) * provider.cfg.output_price_per_1k
    ) / 1000
    return math.ceil(usd * 1_000_000)


@dataclass
class StreamSession:
    key: KeyConfig
    reserved: int
    provider: Provider
    chunks: AsyncIterator[dict[str, Any]]
    first: dict[str, Any]


class Gateway:
    def __init__(
        self,
        cfg: GatewayConfig,
        providers: list[Provider],
        router: Router,
        budget: Budget,
        cache: ResponseCache,
        limiter: RateLimiter,
        metrics: Metrics,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._keys = {k.key_sha256: k for k in cfg.keys}
        self._deadline_s = cfg.request_deadline_s
        self._default_max_tokens = cfg.default_max_tokens
        self._max_in = max(p.cfg.input_price_per_1k for p in providers)
        self._max_out = max(p.cfg.output_price_per_1k for p in providers)
        self._router = router
        self._budget = budget
        self._cache = cache
        self._limiter = limiter
        self._metrics = metrics
        self._clock = clock

    # --- edge checks -------------------------------------------------------

    def authenticate(self, header: str | None) -> KeyConfig:
        token = bearer_token(header)
        key = self._keys.get(hash_key(token)) if token else None
        if key is None:
            raise GatewayError(401, "invalid_api_key", "missing or invalid API key")
        return key

    def check_rate(self, key: KeyConfig) -> None:
        wait = self._limiter.take(key.name, key.rate_per_s, key.burst)
        if wait > 0:
            self._metrics.rate_limited.inc()
            raise GatewayError(
                429, "rate_limited", "rate limit exceeded",
                {"Retry-After": str(math.ceil(wait))},
            )

    def prepare(self, body: Any) -> Body:
        if not isinstance(body, dict) or not isinstance(body.get("messages"), list) or not body["messages"]:
            raise GatewayError(400, "invalid_request", "messages must be a non-empty list")
        out = dict(body)
        if out.get("max_tokens") is None:
            out["max_tokens"] = self._default_max_tokens
        if not isinstance(out["max_tokens"], int) or out["max_tokens"] < 1:
            raise GatewayError(400, "invalid_request", "max_tokens must be a positive integer")
        return out

    # --- budget ------------------------------------------------------------

    def estimate_micro(self, body: Body) -> int:
        # Conservative: 3 chars per token, and the highest price of any provider.
        prompt_tokens = math.ceil(len(json.dumps(body["messages"])) / 3)
        usd = (prompt_tokens * self._max_in + body["max_tokens"] * self._max_out) / 1000
        return math.ceil(usd * 1_000_000)

    def _reserve(self, key: KeyConfig, body: Body) -> int:
        if key.budget_usd is None:
            return 0
        amount = self.estimate_micro(body)
        if not self._budget.reserve(key.name, amount):
            self._metrics.budget_rejected.inc()
            raise GatewayError(402, "budget_exceeded", "the budget for this key is used up")
        return amount

    def _settle(self, key: KeyConfig, reserved: int, actual: int) -> None:
        if key.budget_usd is not None:
            self._budget.settle(key.name, reserved, actual)

    # --- non-streaming -----------------------------------------------------

    async def complete(self, key: KeyConfig, body: Body, rid: str) -> tuple[str, dict[str, Any]]:
        key_id = cache_key(key.name, body)
        return await self._cache.get_or_compute(
            key_id, lambda: self._complete_uncached(key, body, rid)
        )

    async def _complete_uncached(self, key: KeyConfig, body: Body, rid: str) -> tuple[str, dict[str, Any]]:
        reserved = self._reserve(key, body)
        try:
            provider, resp = await self._router.complete(body, self._clock() + self._deadline_s, rid)
        except BaseException:
            self._settle(key, reserved, 0)
            raise
        actual = cost_micro(provider, resp.get("usage")) if resp.get("usage") else reserved
        self._settle(key, reserved, actual)
        emit("completed", request_id=rid, key=key.name, provider=provider.name, cost_micro=actual)
        return provider.name, resp

    # --- streaming ---------------------------------------------------------

    async def open_stream(self, key: KeyConfig, body: Body, rid: str) -> StreamSession:
        """Runs fallback until the first token exists. After this, the provider is fixed."""
        reserved = self._reserve(key, body)
        try:
            provider, chunks, first = await self._router.open_stream(
                body, self._clock() + self._deadline_s, rid
            )
        except BaseException:
            self._settle(key, reserved, 0)
            raise
        return StreamSession(key, reserved, provider, chunks, first)

    async def sse(self, s: StreamSession, rid: str) -> AsyncIterator[str]:
        usage = s.first.get("usage")
        try:
            yield _sse(s.first)
            async for chunk in s.chunks:
                if chunk.get("usage"):
                    usage = chunk["usage"]
                yield _sse(chunk)
            yield "data: [DONE]\n\n"
        except Exception as exc:
            reason = getattr(exc, "reason", type(exc).__name__)
            emit("stream_failed", request_id=rid, provider=s.provider.name, reason=reason)
            yield _sse({"error": {
                "type": "upstream_stream_error",
                "message": "the provider failed after the stream started; the answer is incomplete",
                "request_id": rid,
            }})
            yield "data: [DONE]\n\n"
        finally:
            await s.chunks.aclose()
            # No usage seen: charge the whole reservation, the safe side.
            actual = cost_micro(s.provider, usage) if usage else s.reserved
            self._settle(s.key, s.reserved, actual)


def _sse(obj: dict[str, Any]) -> str:
    return f"data: {json.dumps(obj)}\n\n"
