"""Python mirrors of the Go resilience policies (services/internal/resilience).

They take the current time as an argument instead of reading a clock, which
makes them usable in simulated time and trivially testable.
"""

from __future__ import annotations

import enum
from dataclasses import dataclass
from typing import Callable


def full_jitter(retry: int, base_s: float, cap_s: float, rnd: Callable[[], float]) -> float:
    """Exponential backoff with full jitter: uniform(0, min(cap, base*2^(retry-1)))."""
    if retry < 1 or base_s <= 0:
        return 0.0
    return rnd() * min(cap_s, base_s * 2 ** (retry - 1))


class RetryBudget:
    """Token bucket: each request deposits ``ratio``, each retry costs 1.

    Long-run guarantee: retries <= ratio * requests + burst.
    """

    def __init__(self, ratio: float, burst: float) -> None:
        self.ratio, self.burst = ratio, burst
        self.tokens = burst
        self.denied = 0

    def on_request(self) -> None:
        self.tokens = min(self.burst, self.tokens + self.ratio)

    def try_retry(self) -> bool:
        if self.tokens >= 1:
            self.tokens -= 1
            return True
        self.denied += 1
        return False


class BreakerState(enum.IntEnum):
    CLOSED = 0
    OPEN = 1
    HALF_OPEN = 2


@dataclass
class BreakerConfig:
    window_s: float
    min_requests: int
    failure_ratio: float
    open_s: float
    half_open_probes: int


class CircuitBreaker:
    """Three-state breaker with a bucketed rolling window (mirrors Go).

    Outcomes carry the generation they were admitted in; outcomes from an
    older generation are ignored after a state change.
    """

    BUCKETS = 10

    def __init__(self, cfg: BreakerConfig) -> None:
        self.cfg = cfg
        self.state = BreakerState.CLOSED
        self.gen = 0
        self.opened_at = 0.0
        self.issued = self.passed = 0
        self.trips = self.rejected = 0
        self._buckets: list[list[float]] = [[-1.0, 0, 0] for _ in range(self.BUCKETS)]

    def _width(self) -> float:
        return max(self.cfg.window_s / self.BUCKETS, 1e-3)

    def _bucket(self, now: float) -> list[float]:
        w = self._width()
        start = (now // w) * w
        b = self._buckets[int(now // w) % self.BUCKETS]
        if b[0] != start:
            b[0], b[1], b[2] = start, 0, 0
        return b

    def _totals(self, now: float) -> tuple[int, int]:
        oldest = now - self.cfg.window_s
        ok = fails = 0
        for start, o, f in self._buckets:
            if start > oldest:
                ok += int(o)
                fails += int(f)
        return ok, fails

    def _transition(self, to: BreakerState, now: float) -> None:
        if to == BreakerState.OPEN:
            self.trips += 1
            self.opened_at = now
        self.state = to
        self.gen += 1
        self.issued = self.passed = 0
        self._buckets = [[-1.0, 0, 0] for _ in range(self.BUCKETS)]

    def current(self, now: float) -> BreakerState:
        if self.state == BreakerState.OPEN and now - self.opened_at >= self.cfg.open_s:
            self._transition(BreakerState.HALF_OPEN, now)
        return self.state

    def allow(self, now: float) -> tuple[bool, int]:
        state = self.current(now)
        if state == BreakerState.CLOSED:
            return True, self.gen
        if state == BreakerState.HALF_OPEN and self.issued < self.cfg.half_open_probes:
            self.issued += 1
            return True, self.gen
        self.rejected += 1
        return False, self.gen

    def record(self, gen: int, success: bool, now: float) -> None:
        if gen != self.gen:
            return
        if self.state == BreakerState.CLOSED:
            b = self._bucket(now)
            if success:
                b[1] += 1
                return
            b[2] += 1
            ok, fails = self._totals(now)
            total = ok + fails
            if total >= self.cfg.min_requests and fails / total >= self.cfg.failure_ratio:
                self._transition(BreakerState.OPEN, now)
        elif self.state == BreakerState.HALF_OPEN:
            if not success:
                self._transition(BreakerState.OPEN, now)
                return
            self.passed += 1
            if self.passed >= self.cfg.half_open_probes:
                self._transition(BreakerState.CLOSED, now)

    @classmethod
    def from_config(cls, policy: dict) -> "CircuitBreaker":
        return cls(BreakerConfig(window_s=policy["window_ms"] / 1000, min_requests=policy["min_requests"],
                                 failure_ratio=policy["failure_ratio"], open_s=policy["open_ms"] / 1000,
                                 half_open_probes=policy["half_open_probes"]))
