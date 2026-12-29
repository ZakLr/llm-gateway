"""Circuit breaker states and the budget ledger, including a thread race."""

from concurrent.futures import ThreadPoolExecutor

from llm_gateway.breaker import CLOSED, HALF_OPEN, OPEN, CircuitBreaker
from llm_gateway.budget import Budget


class Clock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now


def test_breaker_opens_after_threshold_failures():
    b = CircuitBreaker(3, 5.0, Clock())
    b.record_failure()
    b.record_failure()
    assert b.state == CLOSED and b.allow()
    b.record_failure()
    assert b.state == OPEN


def test_open_breaker_refuses_until_reset_time():
    clock = Clock()
    b = CircuitBreaker(1, 5.0, clock)
    b.record_failure()
    clock.now = 4.9
    assert b.allow() is False
    clock.now = 5.0
    assert b.allow() is True and b.state == HALF_OPEN


def test_half_open_lets_only_one_probe_through():
    clock = Clock()
    b = CircuitBreaker(1, 1.0, clock)
    b.record_failure()
    clock.now = 2.0
    assert b.allow() is True
    assert b.allow() is False


def test_successful_probe_closes_breaker():
    clock = Clock()
    b = CircuitBreaker(1, 1.0, clock)
    b.record_failure()
    clock.now = 2.0
    b.allow()
    b.record_success()
    assert b.state == CLOSED and b.allow() is True


def test_failed_probe_reopens_breaker_with_new_timer():
    clock = Clock()
    b = CircuitBreaker(1, 1.0, clock)
    b.record_failure()
    clock.now = 2.0
    b.allow()
    b.record_failure()
    assert b.state == OPEN
    clock.now = 2.5
    assert b.allow() is False


def test_success_resets_failure_count():
    b = CircuitBreaker(2, 5.0, Clock())
    b.record_failure()
    b.record_success()
    b.record_failure()
    assert b.state == CLOSED


def test_budget_refuses_reservation_over_limit():
    db = Budget(":memory:")
    db.set_limit("team", 100)
    assert db.reserve("team", 60) is True
    assert db.reserve("team", 41) is False
    assert db.reserve("team", 40) is True


def test_budget_settle_moves_reservation_to_spent():
    db = Budget(":memory:")
    db.set_limit("team", 100)
    db.reserve("team", 60)
    db.settle("team", 60, 25)
    assert db.snapshot("team") == {"limit_micro": 100, "spent_micro": 25, "reserved_micro": 0}


def test_budget_unknown_key_is_refused():
    db = Budget(":memory:")
    assert db.reserve("nobody", 1) is False


def test_budget_thread_race_never_over_reserves():
    db = Budget(":memory:")
    db.set_limit("team", 10)
    with ThreadPoolExecutor(max_workers=32) as pool:
        results = list(pool.map(lambda _: db.reserve("team", 1), range(200)))
    assert sum(results) == 10
    assert db.snapshot("team")["reserved_micro"] == 10
