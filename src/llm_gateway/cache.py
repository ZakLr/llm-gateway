"""Exact-match response cache with TTL and single-flight.

The key includes the API key name, so one key never sees another key's cached answer.
Single-flight: identical concurrent requests share one upstream task. The task runs
detached from any caller, so a client disconnect does not cancel the shared call.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
from collections import OrderedDict
from collections.abc import Awaitable, Callable
from typing import Any

from .metrics import Metrics


def cache_key(key_name: str, body: dict[str, Any]) -> str:
    payload = {k: v for k, v in body.items() if k not in ("stream", "user")}
    raw = key_name + "\n" + json.dumps(payload, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


class ResponseCache:
    def __init__(
        self,
        ttl_s: float,
        max_entries: int,
        clock: Callable[[], float],
        metrics: Metrics,
    ) -> None:
        self._ttl_s = ttl_s
        self._max = max_entries
        self._clock = clock
        self._metrics = metrics
        self._entries: OrderedDict[str, tuple[float, Any]] = OrderedDict()
        self._inflight: dict[str, asyncio.Task[Any]] = {}

    async def get_or_compute(self, key: str, compute: Callable[[], Awaitable[Any]]) -> Any:
        entry = self._entries.get(key)
        if entry is not None:
            if entry[0] > self._clock():
                self._metrics.cache.labels("hit").inc()
                return entry[1]
            del self._entries[key]
        task = self._inflight.get(key)
        if task is None:
            self._metrics.cache.labels("miss").inc()
            task = asyncio.create_task(self._lead(key, compute))
            self._inflight[key] = task
        else:
            self._metrics.cache.labels("join").inc()
        return await asyncio.shield(task)

    async def _lead(self, key: str, compute: Callable[[], Awaitable[Any]]) -> Any:
        try:
            value = await compute()
        finally:
            self._inflight.pop(key, None)
        if self._ttl_s > 0:
            self._entries[key] = (self._clock() + self._ttl_s, value)
            while len(self._entries) > self._max:
                self._entries.popitem(last=False)
        return value
