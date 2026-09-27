"""A fluid model of retry amplification at the bottleneck tier.

The idea in one paragraph
-------------------------
Treat the bottleneck (the app tier) as a single queue with service rate mu
and queue limit L. Let q be the number of queued attempts, so the queueing
delay is w = q / mu. An attempt only helps if it finishes within its timeout
tau. As w grows, fewer attempts succeed, clients retry more, and the attempt
arrival rate becomes

    a(q) = lambda * m(p(q))     where p = P(attempt succeeds), and
    m(p) = expected attempts per user request, from 1 (p=1) to A (p=0).

So the queue obeys dq/dt = a(q) - mu. Because a(q) GROWS with q, there can be
two stable states: q = 0 (healthy) and q = L (collapsed), separated by an
unstable point q* where a(q*) = mu. A trigger that pushes the queue past q*
leaves the system collapsed after the trigger ends: a metastable failure.
The collapsed state exists only if

    lambda * A > mu        (retries alone keep the queue above capacity), and
    L / mu > tau           (the queue can hold enough work to make it all stale).

Hence the critical load lambda_c = mu / A. Below it, no trigger can cause a
metastable failure; above it, the higher the load, the smaller q*, so the
smaller the trigger that tips the system over.

Simplifications (documented in docs/design.md):
  * One bottleneck tier; the DB and the cache hit rate enter only through the
    mean hold time of an app worker.
  * Attempt service times are exponential; the two retry layers (client x
    gateway) are collapsed into one geometric retry process with A = A_c * A_g.
  * Retries are instantaneous (no timeout delay) and health checks are
    ignored. The discrete-event simulator models all of these.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, replace
from typing import Any, Mapping

import numpy as np
import pandas as pd


@dataclass(frozen=True)
class SystemParams:
    """The handful of numbers the model needs, derived from system.yaml."""

    replicas: int
    app_workers: int
    app_work_s: float
    app_queue_limit: int
    db_slots: int
    db_service_s: float
    hit_rate: float
    cache_op_s: float
    hop_s: float
    overhead_s: float          # calibrated per-request stack overhead
    client_attempts: int
    gateway_attempts: int
    attempt_timeout_s: float   # budget of one app attempt (gateway per-try timeout)
    client_timeout_s: float    # client per-attempt timeout
    deadline_s: float          # client (user) deadline
    retry_budget: float | None  # ratio per layer, if the retry budget is on
    drop_expired: bool          # deadline propagation: skip stale work for free
    lifo: bool                  # adaptive LIFO while congested
    min_budget_s: float

    @classmethod
    def from_config(cls, cfg: Mapping[str, Any]) -> "SystemParams":
        m, sim = cfg["mitigations"], cfg.get("sim", {})
        ls = cfg["policies"]["load_shedding"]
        keys = cfg["keys"]
        # Warm hit rate: every hot key fits in the cache, cold keys always miss.
        hot_fits = min(1.0, cfg["cache"]["capacity"] / max(1, keys["hot_keys"]))
        return cls(
            replicas=cfg["gateway"]["replicas_active"],
            app_workers=cfg["app"]["workers"],
            app_work_s=cfg["app"]["work_ms"] / 1000,
            app_queue_limit=ls["app_queue_limit"] if m["load_shedding"] else cfg["app"]["queue_limit"],
            db_slots=cfg["db"]["slots"],
            db_service_s=cfg["db"]["service_ms"] / 1000,
            hit_rate=(1 - keys["cold_fraction"]) * hot_fits,
            cache_op_s=sim.get("cache_op_ms", 0.6) / 1000,
            hop_s=sim.get("hop_latency_ms", 0.4) / 1000,
            overhead_s=sim.get("request_overhead_ms", 0.0) / 1000,
            client_attempts=cfg["client"]["max_attempts"],
            gateway_attempts=cfg["gateway"]["max_attempts"],
            attempt_timeout_s=cfg["gateway"]["attempt_timeout_ms"] / 1000,
            client_timeout_s=cfg["client"]["attempt_timeout_ms"] / 1000,
            deadline_s=cfg["client"]["deadline_ms"] / 1000,
            retry_budget=cfg["policies"]["retry_budget"]["ratio"] if m["retry_budget"] else None,
            drop_expired=bool(m["deadline_propagation"]),
            lifo=bool(m["load_shedding"] and ls["adaptive_lifo"]),
            min_budget_s=cfg["policies"]["deadline"]["min_budget_ms"] / 1000,
        )

    # ---- capacities --------------------------------------------------------
    @property
    def app_hold_s(self) -> float:
        """Mean time one request holds an app worker (no queueing at the DB)."""
        db_call = self.db_service_s + self.cache_op_s + 2 * self.hop_s
        return self.app_work_s + self.overhead_s + self.cache_op_s + (1 - self.hit_rate) * db_call

    @property
    def app_capacity(self) -> float:
        return self.replicas * self.app_workers / self.app_hold_s

    @property
    def db_capacity(self) -> float:
        return self.db_slots / self.db_service_s

    @property
    def first_principles_capacity(self) -> float:
        """Capacity from the configured service times alone (no calibration)."""
        return replace(self, overhead_s=0.0).capacity

    @property
    def capacity(self) -> float:
        """User requests/s the system can serve: the tighter of the two tiers."""
        return min(self.app_capacity, self.db_capacity / max(1e-9, 1 - self.hit_rate))

    @property
    def queue_limit(self) -> int:
        return self.replicas * self.app_queue_limit

    @property
    def max_amplification(self) -> float:
        """Attempts per user request that COST capacity when every attempt fails."""
        if self.retry_budget is not None:
            return (1 + self.retry_budget) ** 2
        return float(self.costly_attempts)

    @property
    def costly_attempts(self) -> int:
        """Attempts that consume server capacity in the collapsed state.

        Baseline: all client x gateway attempts, since servers run expired work.
        With deadline propagation, work is dropped for free once its budget is
        gone, and in the collapsed state only work that arrived with a FULL
        per-try budget survives long enough to be served. That is the
        first gateway try of each client attempt that starts early enough to
        still have tau of the user's deadline left:
        floor((deadline - tau) / client_timeout) + 1 of them. The gateway's
        second try (budget = client_timeout - tau) and late client attempts
        expire in the queue at no cost.
        """
        if not self.drop_expired:
            return self.client_attempts * self.gateway_attempts
        early = int((self.deadline_s - self.attempt_timeout_s) // self.client_timeout_s) + 1
        return max(1, min(self.client_attempts, early))

    @property
    def critical_load(self) -> float:
        """Below this arrival rate no metastable (collapsed) state exists.

        If the queue is too short to hold tau worth of work (load shedding),
        or it serves newest-first, work never goes stale in the queue, so the
        only failure mode is plain overload: the critical load is capacity.
        """
        if self.lifo or self.queue_limit / self.app_capacity < self.attempt_timeout_s:
            return self.app_capacity
        return self.app_capacity / self.max_amplification


def success_within(budget_s: float, mean_s: float) -> float:
    """P(an exponential service time with mean ``mean_s`` fits in budget_s)."""
    return 0.0 if budget_s <= 0 else 1.0 - math.exp(-budget_s / mean_s)


def attempts_per_request(p: float, max_attempts: float) -> float:
    """Expected attempts when each succeeds independently with prob. p.

    Geometric distribution truncated at ``max_attempts``: 1 + (1-p) + ... .
    """
    if p <= 0:
        return float(max_attempts)
    n = max(1.0, max_attempts)
    return (1 - (1 - p) ** n) / p


class FluidModel:
    """Deterministic fluid dynamics of the bottleneck queue."""

    def __init__(self, params: SystemParams) -> None:
        self.p = params

    # ---- instantaneous relations -------------------------------------------
    def served_success(self, q: float, mu: float) -> float:
        """Probability that an attempt the server STARTS finishes in time."""
        tau, s = self.p.attempt_timeout_s, self.p.app_hold_s
        if self.p.lifo and q > 0:
            return success_within(tau, s)  # newest first: no queueing delay
        wait = q / mu
        if self.p.drop_expired:
            # Stale work is skipped for free, so served work has waited at
            # most tau - min_budget.
            wait = min(wait, tau - self.p.min_budget_s)
        return success_within(tau - wait, s)

    def amplification(self, p: float) -> float:
        """Capacity-consuming attempts per user request, given success prob. p."""
        m = attempts_per_request(p, self.p.costly_attempts)
        if self.p.retry_budget is not None:
            m = min(m, (1 + self.p.retry_budget) ** 2)
        return m

    def attempt_rate(self, q: float, lam: float, mu: float) -> tuple[float, float]:
        """Return (attempt arrival rate, per-attempt success probability).

        While the queue has room, excess arrivals simply queue (and pay for
        it through a longer wait). Once it is full, or under LIFO where old
        work starves, only mu attempts/s get served, so a fraction mu/a of
        attempts can succeed at all. p depends on a, so we solve the fixed
        point a = lam * m(p(a)) by damped iteration.
        """
        ps = self.served_success(q, mu)
        full = q >= self.effective_limit(mu) - 1e-9
        rationed = full or (self.p.lifo and q > 0)
        a = lam
        for _ in range(50):
            p = ps * (min(1.0, mu / max(a, 1e-9)) if rationed else 1.0)
            a_new = lam * self.amplification(p)
            if abs(a_new - a) < 1e-6 * max(1.0, a):
                break
            a = 0.5 * (a + a_new)  # damped: the map can oscillate near q*
        return a, p

    def drift(self, q: float, lam: float, mu: float) -> float:
        """dq/dt at queue length q."""
        a, _ = self.attempt_rate(q, lam, mu)
        return a - mu

    # ---- steady states -------------------------------------------------------
    def tipping_queue(self, lam: float, mu: float | None = None) -> float:
        """The unstable equilibrium q*: queues longer than this never drain.

        Returns 0 if even an empty queue is overloaded (lam at or above
        capacity) and inf if no collapsed state exists (the system always
        recovers).
        """
        mu = mu or self.p.app_capacity
        qmax = self.effective_limit(mu)
        if self.drift(0.0, lam, mu) >= 0:
            return 0.0
        if self.drift(qmax, lam, mu) < 0 or not self.collapsed_state_exists(lam, mu):
            return math.inf
        lo, hi = 0.0, qmax
        for _ in range(60):
            mid = 0.5 * (lo + hi)
            if self.drift(mid, lam, mu) < 0:
                lo = mid
            else:
                hi = mid
        return 0.5 * (lo + hi)

    def effective_limit(self, mu: float) -> float:
        """Largest queue that can build up (deadline dropping caps it)."""
        limit = float(self.p.queue_limit)
        if self.p.drop_expired:
            limit = min(limit, mu * self.p.attempt_timeout_s)
        return limit

    def collapsed_state_exists(self, lam: float, mu: float) -> bool:
        """Is the full-queue state self-sustaining with goodput near zero?"""
        qmax = self.effective_limit(mu)
        a, p = self.attempt_rate(qmax, lam, mu)
        return a > mu and self.goodput_fraction(p) < 0.5

    def goodput_fraction(self, p: float) -> float:
        """Share of user requests that eventually succeed."""
        n = self.p.costly_attempts
        if self.p.retry_budget is not None:
            n = min(n, (1 + self.p.retry_budget) ** 2)
        return 1 - (1 - p) ** n

    # ---- transient dynamics --------------------------------------------------
    def simulate(self, lam: float, *, load_mult: float = 1.0, cap_mult: float = 1.0,
                 trigger_start: float = 5.0, trigger_len: float = 10.0,
                 horizon: float = 90.0, dt: float = 0.005) -> pd.DataFrame:
        """Integrate the queue through a trigger: offered load x load_mult and
        capacity x cap_mult during [trigger_start, trigger_start+trigger_len)."""
        mu0 = self.p.app_capacity
        steps = int(horizon / dt)
        rows = np.zeros((steps, 5))
        q = 0.0
        for i in range(steps):
            t = i * dt
            in_trig = trigger_start <= t < trigger_start + trigger_len
            lam_t = lam * (load_mult if in_trig else 1.0)
            mu_t = mu0 * (cap_mult if in_trig else 1.0)
            a, p = self.attempt_rate(q, lam_t, mu_t)
            q = min(max(0.0, q + (a - mu_t) * dt), self.effective_limit(mu_t))
            rows[i] = (t, q, a, lam_t * self.goodput_fraction(p), lam_t)
        return pd.DataFrame(rows, columns=["t", "queue", "attempt_rate", "goodput", "offered"])

    def recovers(self, lam: float, *, load_mult: float = 1.0, cap_mult: float = 1.0,
                 trigger_len: float = 10.0, observe_s: float = 60.0) -> bool:
        """True if goodput returns to >= 90% of offered load after the trigger."""
        df = self.simulate(lam, load_mult=load_mult, cap_mult=cap_mult, trigger_start=1.0,
                           trigger_len=trigger_len, horizon=1.0 + trigger_len + observe_s)
        tail = df[df.t >= df.t.max() - 5.0]
        return bool((tail.goodput / tail.offered).mean() >= 0.9)

    def critical_duration(self, lam: float, *, load_mult: float = 1.0, cap_mult: float = 1.0,
                          max_len: float = 60.0) -> float:
        """Shortest trigger that causes a metastable failure (inf if none)."""
        if self.recovers(lam, load_mult=load_mult, cap_mult=cap_mult, trigger_len=max_len):
            return math.inf
        lo, hi = 0.0, max_len
        for _ in range(12):
            mid = 0.5 * (lo + hi)
            if self.recovers(lam, load_mult=load_mult, cap_mult=cap_mult, trigger_len=mid):
                lo = mid
            else:
                hi = mid
        return hi

    def spike_boundary_estimate(self, lam: float, load_mult: float) -> float:
        """Closed-form estimate of the critical spike length.

        Before retries kick in, the queue grows at (M*lam - mu); the system
        tips once it passes q*. So D* ~= q* / (M*lam - mu). This ignores the
        retries that start during the spike, so it OVERestimates D*; the
        numerical ``critical_duration`` is the model's actual prediction.
        """
        mu = self.p.app_capacity
        excess = load_mult * lam - mu
        q_star = self.tipping_queue(lam, mu)
        if excess <= 0 or math.isinf(q_star):
            return math.inf
        return q_star / excess

    def with_params(self, **changes: Any) -> "FluidModel":
        return FluidModel(replace(self.p, **changes))
