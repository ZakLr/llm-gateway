"""Routing policy, fallback, jittered retries and one total deadline per request.

Fallback happens only before the first streamed token reaches the client. After that
the caller ends the stream with an error event (see gateway.py).
"""

from __future__ import annotations

import asyncio
import random
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from typing import Any

from .breaker import STATE_VALUE
from .config import GatewayConfig
from .errors import GatewayError, UpstreamError
from .events import emit
from .metrics import Metrics
from .providers import Provider

Attempt = Callable[[Provider], Awaitable[Any]]


def backoff_delay(base_s: float, cap_s: float, attempt: int, rng: random.Random) -> float:
    """Full jitter: uniform in [0, min(cap, base * 2**attempt)]."""
    return rng.uniform(0.0, min(cap_s, base_s * (2**attempt)))


class Router:
    def __init__(
        self,
        providers: list[Provider],
        cfg: GatewayConfig,
        metrics: Metrics,
        clock: Callable[[], float],
        rng: random.Random,
    ) -> None:
        self.providers = providers
        self._policy = cfg.policy
        self._max_attempts = cfg.max_attempts
        self._base_s = cfg.backoff_base_s
        self._cap_s = cfg.backoff_cap_s
        self._metrics = metrics
        self._clock = clock
        self._rng = rng
        for p in providers:
            metrics.breaker.labels(p.name).set(STATE_VALUE[p.breaker.state])

    def order(self) -> list[Provider]:
        if self._policy == "priority":
            return sorted(self.providers, key=lambda p: (p.cfg.priority, p.name))
        if self._policy == "cheapest":
            return sorted(self.providers, key=lambda p: (p.price_per_1k, p.cfg.priority, p.name))
        remaining = list(self.providers)
        out: list[Provider] = []
        while remaining:
            pick = self._rng.choices(remaining, weights=[p.cfg.weight for p in remaining])[0]
            out.append(pick)
            remaining.remove(pick)
        return out

    async def complete(
        self, body: dict[str, Any], deadline_at: float, rid: str
    ) -> tuple[Provider, dict[str, Any]]:
        return await self._run(deadline_at, rid, lambda p: p.complete(body))

    async def open_stream(
        self, body: dict[str, Any], deadline_at: float, rid: str
    ) -> tuple[Provider, AsyncIterator[dict[str, Any]], dict[str, Any]]:
        async def attempt(p: Provider) -> tuple[Any, dict[str, Any]]:
            chunks = p.stream(body)
            try:
                first = await chunks.__anext__()
            except StopAsyncIteration:
                await chunks.aclose()
                raise UpstreamError("empty_stream") from None
            except BaseException:
                await chunks.aclose()
                raise
            return chunks, first

        provider, (chunks, first) = await self._run(deadline_at, rid, attempt)
        return provider, chunks, first

    async def _run(self, deadline_at: float, rid: str, attempt: Attempt) -> tuple[Provider, Any]:
        ordered = self.order()
        pos = 0
        attempts = 0
        reason = "none"
        while attempts < self._max_attempts:
            if attempts > 0:
                delay = backoff_delay(self._base_s, self._cap_s, attempts, self._rng)
                await asyncio.sleep(max(0.0, min(delay, deadline_at - self._clock())))
            remaining = deadline_at - self._clock()
            if remaining <= 0:
                raise GatewayError(504, "deadline_exceeded", "request deadline exceeded")
            provider: Provider | None = None
            for _ in range(len(ordered)):
                candidate = ordered[pos % len(ordered)]
                pos += 1
                if candidate.breaker.allow():
                    provider = candidate
                    break
            if provider is None:
                raise GatewayError(503, "all_providers_unavailable", "all circuit breakers are open")
            attempts += 1
            try:
                result = await asyncio.wait_for(
                    attempt(provider), timeout=min(provider.cfg.timeout_s, remaining)
                )
            except UpstreamError as exc:
                if not exc.retriable:
                    provider.breaker.record_success()
                    self._record(provider, "rejected", rid, exc.reason)
                    raise GatewayError(
                        400, "upstream_rejected",
                        f"provider {provider.name} rejected the request ({exc.reason})",
                    ) from exc
                reason = exc.reason
            except asyncio.CancelledError:
                # Without this, a client that leaves during a half-open probe blocks the provider for good.
                provider.breaker.release_probe()
                raise
            except TimeoutError:
                reason = "timeout"
            except Exception as exc:  # any other adapter failure counts as a transport failure
                reason = type(exc).__name__
            else:
                provider.breaker.record_success()
                self._record(provider, "ok", rid)
                return provider, result
            provider.breaker.record_failure()
            self._record(provider, "retriable", rid, reason)
        raise GatewayError(503, "all_providers_failed", f"all upstream attempts failed (last: {reason})")

    def _record(self, provider: Provider, outcome: str, rid: str, reason: str | None = None) -> None:
        self._metrics.upstream.labels(provider.name, outcome).inc()
        self._metrics.breaker.labels(provider.name).set(STATE_VALUE[provider.breaker.state])
        emit("attempt", request_id=rid, provider=provider.name, outcome=outcome, reason=reason)

