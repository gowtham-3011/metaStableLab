"""Retry budget and circuit breaker (Python mirrors used by the simulator).

The Go originals have the same tests in services/internal/resilience.
"""

import pytest

from sim.policies import BreakerConfig, BreakerState, CircuitBreaker, RetryBudget, full_jitter


# --------------------------------------------------------------- retry budget

def test_budget_caps_retries_at_ratio_plus_burst():
    ratio, burst, requests = 0.1, 5.0, 1000
    b = RetryBudget(ratio, burst)
    retries = 0
    for _ in range(requests):
        b.on_request()
        for _ in range(5):          # every request fails and wants 5 retries
            retries += b.try_retry()
    assert retries <= ratio * requests + burst
    assert retries >= ratio * requests - 1   # and it does not starve retries


def test_budget_healthy_system_keeps_full_bucket():
    b = RetryBudget(0.1, 10)
    for _ in range(500):
        b.on_request()
    assert b.tokens == 10
    assert all(b.try_retry() for _ in range(10))  # burst available
    assert not b.try_retry()
    assert b.denied == 1


def test_budget_refills_with_new_requests():
    b = RetryBudget(0.5, 1)
    assert b.try_retry()
    assert not b.try_retry()
    b.on_request()
    b.on_request()
    assert b.try_retry()


# ------------------------------------------------------------ circuit breaker

def make_breaker() -> CircuitBreaker:
    return CircuitBreaker(BreakerConfig(window_s=1.0, min_requests=10, failure_ratio=0.5,
                                        open_s=2.0, half_open_probes=3))


def feed(b: CircuitBreaker, ok: bool, n: int, now: float) -> None:
    for _ in range(n):
        allowed, gen = b.allow(now)
        if allowed:
            b.record(gen, ok, now)


def test_breaker_needs_min_requests():
    b = make_breaker()
    feed(b, False, 9, now=0.0)
    assert b.current(0.0) == BreakerState.CLOSED


def test_breaker_trips_at_failure_ratio():
    b = make_breaker()
    feed(b, True, 5, now=0.0)
    feed(b, False, 4, now=0.0)
    assert b.current(0.0) == BreakerState.CLOSED     # 4/9
    feed(b, False, 1, now=0.0)
    assert b.current(0.0) == BreakerState.OPEN       # 5/10
    assert b.allow(0.1)[0] is False
    assert b.trips == 1


def test_breaker_window_forgets_old_failures():
    b = make_breaker()
    feed(b, False, 9, now=0.0)
    feed(b, False, 1, now=1.5)
    assert b.current(1.5) == BreakerState.CLOSED


def test_breaker_full_cycle_closed_open_halfopen_closed():
    b = make_breaker()
    feed(b, False, 10, now=0.0)
    assert b.current(1.9) == BreakerState.OPEN
    assert b.current(2.0) == BreakerState.HALF_OPEN
    probes = [b.allow(2.0) for _ in range(4)]
    assert [p[0] for p in probes] == [True, True, True, False]   # only 3 probes
    for allowed, gen in probes[:3]:
        b.record(gen, True, 2.1)
    assert b.current(2.1) == BreakerState.CLOSED


def test_breaker_failed_probe_reopens():
    b = make_breaker()
    feed(b, False, 10, now=0.0)
    allowed, gen = b.allow(2.0)
    assert allowed and b.state == BreakerState.HALF_OPEN
    b.record(gen, False, 2.0)
    assert b.current(2.0) == BreakerState.OPEN
    assert b.trips == 2


def test_breaker_ignores_outcomes_from_previous_generation():
    b = make_breaker()
    _, stale = b.allow(0.0)
    feed(b, False, 10, now=0.0)
    b.current(2.0)                     # now half-open
    b.record(stale, False, 2.0)        # late failure from before the trip
    assert b.current(2.0) == BreakerState.HALF_OPEN


# ------------------------------------------------------------------- backoff

@pytest.mark.parametrize("retry,ceiling", [(1, 0.05), (2, 0.1), (3, 0.2), (4, 0.4), (10, 0.4)])
def test_full_jitter_ceiling(retry, ceiling):
    assert full_jitter(retry, 0.05, 0.4, lambda: 0.999999) == pytest.approx(ceiling, rel=1e-5)
    assert full_jitter(retry, 0.05, 0.4, lambda: 0.0) == 0.0
