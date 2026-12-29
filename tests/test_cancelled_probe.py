"""A client that disconnects during a half-open probe must not lock the provider out."""

import asyncio
import random

import pytest

from helpers import make_config, provider
from llm_gateway.breaker import HALF_OPEN, CircuitBreaker
from llm_gateway.metrics import Metrics
from llm_gateway.router import Router


class HangingProvider:
    def __init__(self) -> None:
        self.cfg = provider("a", breaker_failures=1, breaker_reset_s=0.0)
        self.name = "a"
        self.price_per_1k = 1.0
        self.breaker = CircuitBreaker(1, 0.0, lambda: 0.0)
        self.started = asyncio.Event()

    async def complete(self, body):
        self.started.set()
        await asyncio.sleep(60)


def test_cancelled_probe_lets_the_next_request_probe_again():
    async def go():
        p = HangingProvider()
        p.breaker.record_failure()
        router = Router([p], make_config([p.cfg]), Metrics(), lambda: 0.0, random.Random(0))
        task = asyncio.create_task(router.complete({}, 5.0, "r1"))
        await p.started.wait()
        assert p.breaker.state == HALF_OPEN and not p.breaker.allow()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert p.breaker.allow()

    asyncio.run(go())
