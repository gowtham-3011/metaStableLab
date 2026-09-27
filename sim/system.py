"""Simulated components that mirror the Go services one-to-one.

Each class below corresponds to a service in services/ and reproduces the
behaviour that matters for overload:

  Client   - services/loadgen  (open-loop Poisson, retries, budget, breaker)
  Gateway  - services/gateway  (round-robin, health checks, panic mode, retries)
  App      - services/app      (worker pool held for the whole request)
  Cache    - services/cache    (LRU)
  Database - services/db       (slots + bounded queue)
  faults   - services/faultproxy (replica down, DB latency, cache flush)

Cancellation is the subtle part, and it mirrors Go's context propagation:
  * A caller that gives up calls ``Call.abort()``. That cancels the call and,
    recursively, every child call the callee LINKED to it.
  * The gateway always links its upstream calls to the client's call (like
    r.Context() in Go).
  * The app and DB only look at ``call.cancelled`` / ``call.deadline`` when
    deadline propagation is on. In the baseline they do the work anyway.
"""

from __future__ import annotations

import bisect
from collections import OrderedDict
from functools import partial
from typing import Any, Callable, Optional

from sim.engine import Simulator, Timer
from sim.policies import CircuitBreaker, RetryBudget, full_jitter
from sim.queue import Job, QueueOptions, WorkQueue


class Call:
    """One request/response exchange in flight."""

    __slots__ = ("deadline", "on_response", "on_abort", "cancelled", "done", "children")

    def __init__(self, deadline: Optional[float] = None) -> None:
        self.deadline = deadline
        self.on_response: Optional[Callable[[int, str], None]] = None
        self.on_abort: Optional[Callable[[], None]] = None
        self.cancelled = False
        self.done = False
        self.children: list[Call] = []

    def respond(self, status: int, reason: str = "") -> None:
        """Deliver the callee's answer (ignored if the caller already left)."""
        if self.done:
            return
        self.done = True
        if self.on_response is not None:
            self.on_response(status, reason)

    def abort(self) -> None:
        """The CALLER gives up: cancel this call and everything linked to it."""
        if self.done:
            return
        self.done = self.cancelled = True
        for c in self.children:
            c._parent_aborted()

    def sever(self) -> None:
        """The connection dies (crash): the callee sees a cancellation but the
        caller will still get an error response from the proxy."""
        self.cancelled = True
        for c in self.children:
            c._parent_aborted()

    def _parent_aborted(self) -> None:
        if self.done:
            return
        self.done = self.cancelled = True
        for c in self.children:
            c._parent_aborted()
        if self.on_abort is not None:
            self.on_abort()


def expo(rng: Any, mean: float) -> float:
    """Exponential sample capped at 20x the mean (same cap as the Go code)."""
    if mean <= 0:
        return 0.0
    return min(rng.expovariate(1.0 / mean), 20.0 * mean)


class Cache:
    def __init__(self, capacity: int) -> None:
        self.cap = capacity
        self.d: OrderedDict[str, None] = OrderedDict()
        self.hits = self.misses = self.sets = self.flushes = 0

    def get(self, key: str) -> bool:
        if key in self.d:
            self.d.move_to_end(key)
            self.hits += 1
            return True
        self.misses += 1
        return False

    def set(self, key: str) -> None:
        self.sets += 1
        d = self.d
        if key in d:
            d.move_to_end(key)
            return
        d[key] = None
        if len(d) > self.cap:
            d.popitem(last=False)

    def flush(self) -> None:
        self.d.clear()
        self.flushes += 1

    def prewarm(self, n: int) -> None:
        for i in range(n):
            self.set(f"h{i}")
        self.sets = 0


class KeyGen:
    """Zipf hot set + one-off cold keys (mirror of services/loadgen/keys.go)."""

    def __init__(self, hot_keys: int, zipf_s: float, cold_fraction: float) -> None:
        weights = [1.0 / (i + 1) ** zipf_s for i in range(hot_keys)]
        total, acc, cdf = sum(weights), 0.0, []
        for w in weights:
            acc += w
            cdf.append(acc / total)
        self.cdf, self.cold = cdf, cold_fraction

    def next(self, rng: Any, rid: int) -> tuple[str, bool]:
        if rng.random() < self.cold:
            return f"c{rid}", True
        i = min(bisect.bisect_left(self.cdf, rng.random()), len(self.cdf) - 1)
        return f"h{i}", False


class System:
    """The whole simulated deployment plus fault state and metric sampling."""

    def __init__(self, sim: Simulator, cfg: dict[str, Any]) -> None:
        self.sim, self.cfg = sim, cfg
        s = cfg.get("sim", {})
        self.hop = s.get("hop_latency_ms", 0.4) / 1000
        self.cache_op = s.get("cache_op_ms", 0.6) / 1000
        m = cfg["mitigations"]
        self.prop = bool(m["deadline_propagation"])
        self.min_budget = cfg["policies"]["deadline"]["min_budget_ms"] / 1000

        n = cfg["gateway"]["replicas_provisioned"]
        self.down_until = [-1.0] * n
        self.db_latency, self.db_latency_until = 0.0, -1.0
        self.cache = Cache(cfg["cache"]["capacity"])
        self.cache.prewarm(cfg["keys"]["hot_keys"])
        self.db = Database(self)
        self.apps = [App(self, i) for i in range(n)]
        self.inflight: list[set[Call]] = [set() for _ in range(n)]
        self.gateway = Gateway(self)

    # ---- network paths ----------------------------------------------------
    def net(self, hops: int, fn: Callable[..., Any], *args: Any) -> None:
        self.sim.after(hops * self.hop, fn, *args)

    def replica_down(self, i: int) -> bool:
        return self.sim.now < self.down_until[i]

    def send_to_replica(self, i: int, call: Call, key: str) -> None:
        """gateway -> app-i (a crashed replica refuses the connection)."""
        if self.replica_down(i):
            self.net(1, call.respond, 502, "replica_down")
            return
        self.inflight[i].add(call)
        self.net(1, self.apps[i].receive, call, key)

    def reply_from_replica(self, i: int, call: Call, status: int, reason: str) -> None:
        self.inflight[i].discard(call)
        self.net(1, call.respond, status, reason)

    def send_health(self, i: int, call: Call) -> None:
        if self.replica_down(i):
            self.net(1, call.respond, 502, "replica_down")
            return
        self.net(1, self.apps[i].health, call)

    def send_db(self, call: Call, key: str) -> None:
        """app -> faultproxy (+ injected latency) -> db."""
        extra = self.db_latency if self.sim.now < self.db_latency_until else 0.0
        self.sim.after(2 * self.hop + extra, self.db.receive, call, key)

    # ---- faults (what the fault proxy does) --------------------------------
    def crash_replica(self, i: int, duration_s: float) -> None:
        """Refuse traffic for duration_s, fail waiting requests, lose the queue."""
        self.down_until[i] = self.sim.now + duration_s
        for call in list(self.inflight[i]):
            call.sever()
            self.net(1, call.respond, 502, "replica_down")
        self.inflight[i].clear()
        self.apps[i].queue.flush()
        if self.apps[i].breaker is not None:
            self.apps[i].breaker = CircuitBreaker.from_config(self.cfg["policies"]["circuit_breaker"])

    def apply_event(self, ev: dict[str, Any]) -> None:
        kind = ev["kind"]
        if kind == "cache_flush":
            self.cache.flush()
        elif kind == "replica_down":
            self.crash_replica(int(ev["replica"]) - 1, float(ev["duration_s"]))
        elif kind == "db_slowdown":
            self.db.slow_factor = float(ev["factor"])
            self.db.slow_until = self.sim.now + float(ev["duration_s"])
        elif kind == "db_latency":
            self.db_latency = float(ev["latency_ms"]) / 1000
            self.db_latency_until = self.sim.now + float(ev["duration_s"])
        elif kind == "scale_out":
            self.cfg["gateway"]["replicas_active"] = int(ev["replicas"])
        elif kind != "spike":
            raise ValueError(f"unknown event kind {kind!r}")

    # ---- metrics -----------------------------------------------------------
    def sample(self) -> dict[str, float]:
        """One row with the same column names as the real server.csv."""
        row: dict[str, float] = {"ts": self.sim.now}
        g = self.gateway
        act = range(self.cfg["gateway"]["replicas_active"])
        row.update({
            "gateway.requests": g.requests, "gateway.attempts": g.attempts, "gateway.retries": g.retries,
            "gateway.ok": g.ok, "gateway.failed": g.failed, "gateway.no_healthy_upstream": g.no_upstream,
            "gateway.budget_denied": g.budget.denied, "gateway.health_ejections": g.ejections,
            "gateway.healthy_active": sum(1 for i in act if g.healthy[i]),
            "gateway.replicas_active": len(act),
            "cache.hits": self.cache.hits, "cache.misses": self.cache.misses, "cache.size": len(self.cache.d),
            "db.queue.len": len(self.db.queue), "db.queue.busy": self.db.queue.busy,
            "db.slowdown_factor": self.db.factor(),
        })
        for k, v in self.db.queue.stats.items():
            row[f"db.queue.{k}"] = v
        for a in self.apps:
            p = a.name
            row[f"{p}.queue.len"] = len(a.queue)
            row[f"{p}.queue.busy"] = a.queue.busy
            for k, v in a.queue.stats.items():
                row[f"{p}.queue.{k}"] = v
            for k, v in a.counters.items():
                row[f"{p}.{k}"] = v
        return row


class Database:
    def __init__(self, sys: System) -> None:
        self.sys, self.sim = sys, sys.sim
        cfg = sys.cfg
        m, ls = cfg["mitigations"], cfg["policies"]["load_shedding"]
        opts = QueueOptions(workers=cfg["db"]["slots"], limit=cfg["db"]["queue_limit"])
        if m["deadline_propagation"]:
            opts.drop_expired, opts.min_budget_s = True, sys.min_budget
        if m["load_shedding"]:
            opts.limit, opts.codel, opts.adaptive_lifo = ls["db_queue_limit"], True, ls["adaptive_lifo"]
            opts.codel_target_s, opts.codel_interval_s = ls["codel_target_ms"] / 1000, ls["codel_interval_ms"] / 1000
        self.queue = WorkQueue(self.sim, opts)
        self.rng = self.sim.rng("db.service")
        self.mean = cfg["db"]["service_ms"] / 1000
        self.slow_factor, self.slow_until = 1.0, -1.0

    def factor(self) -> float:
        return self.slow_factor if self.sim.now < self.slow_until else 1.0

    def receive(self, call: Call, key: str) -> None:
        prop = self.sys.prop
        job = Job(run=partial(self._run, call), reject=partial(self._respond, call, 503),
                  deadline=call.deadline if prop else None, call=call if prop else None)
        if not self.queue.submit(job):
            self._respond(call, 503, "queue_full")

    def _run(self, call: Call, release: Callable[[], None]) -> None:
        # The slowdown factor is read when the query STARTS, as in the Go DB.
        self.sim.after(expo(self.rng, self.mean * self.factor()), self._done, call, release)

    def _done(self, call: Call, release: Callable[[], None]) -> None:
        self._respond(call, 200, "")
        release()

    def _respond(self, call: Call, status: int, reason: str) -> None:
        self.sys.net(2, call.respond, status, reason)


class App:
    """One replica: a worker pool held for the whole request."""

    def __init__(self, sys: System, idx: int) -> None:
        self.sys, self.sim = sys, sys.sim
        self.name = f"app-{idx + 1}"
        self.idx = idx
        cfg = sys.cfg
        m, ls = cfg["mitigations"], cfg["policies"]["load_shedding"]
        opts = QueueOptions(workers=cfg["app"]["workers"], limit=cfg["app"]["queue_limit"])
        if m["deadline_propagation"]:
            opts.drop_expired, opts.min_budget_s = True, sys.min_budget
        if m["load_shedding"]:
            opts.limit, opts.codel, opts.adaptive_lifo = ls["app_queue_limit"], True, ls["adaptive_lifo"]
            opts.codel_target_s, opts.codel_interval_s = ls["codel_target_ms"] / 1000, ls["codel_interval_ms"] / 1000
        self.queue = WorkQueue(self.sim, opts)
        self.rng = self.sim.rng(f"{self.name}.work")
        self.work_mean = cfg["app"]["work_ms"] / 1000
        # Calibrated per-request stack overhead (proxy hops, HTTP/2, runtime)
        # that the synthetic model does not capture; see configs/system.yaml.
        self.overhead = cfg.get("sim", {}).get("request_overhead_ms", 0.0) / 1000
        self.db_timeout = cfg["app"]["db_timeout_ms"] / 1000
        self.health_in_queue = cfg["app"]["health_in_queue"]
        self.single_flight = bool(m["single_flight"])
        self.breaker = CircuitBreaker.from_config(cfg["policies"]["circuit_breaker"]) if m["circuit_breaker"] else None
        self.flights: dict[str, list[Callable[[int, str], None]]] = {}
        self.counters = dict(requests=0, ok=0, failed=0, cache_hits=0, cache_misses=0, db_calls=0,
                             db_timeouts=0, db_errors=0, coalesced=0, db_breaker_rejected=0,
                             expired_before_db=0)

    # ---- request path --------------------------------------------------------
    def receive(self, call: Call, key: str) -> None:
        self.counters["requests"] += 1
        prop = self.sys.prop
        job = Job(run=partial(self._run, call, key), reject=partial(self._rejected, call),
                  deadline=call.deadline if prop else None, call=call if prop else None)
        if not self.queue.submit(job):
            self._rejected(call, "queue_full")

    def _rejected(self, call: Call, reason: str) -> None:
        self.counters["failed"] += 1
        self.sys.reply_from_replica(self.idx, call, 503, reason)

    def _finish(self, call: Call, release: Callable[[], None], status: int, reason: str = "") -> None:
        self.counters["ok" if status == 200 else "failed"] += 1
        self.sys.reply_from_replica(self.idx, call, status, reason)
        release()

    def _run(self, call: Call, key: str, release: Callable[[], None]) -> None:
        self.sim.after(expo(self.rng, self.work_mean) + self.overhead, self._after_work, call, key, release)

    def _after_work(self, call: Call, key: str, release: Callable[[], None]) -> None:
        if self.sys.prop and (call.cancelled or
                              (call.deadline is not None and call.deadline - self.sim.now < self.sys.min_budget)):
            self.counters["expired_before_db"] += 1
            self._finish(call, release, 504, "expired")
            return
        hit = self.sys.cache.get(key)
        self.sim.after(self.sys.cache_op, self._after_cache, call, key, release, hit)

    def _after_cache(self, call: Call, key: str, release: Callable[[], None], hit: bool) -> None:
        if hit:
            self.counters["cache_hits"] += 1
            self._finish(call, release, 200)
            return
        self.counters["cache_misses"] += 1
        self._fetch(call, key, release)

    def _fetch(self, call: Call, key: str, release: Callable[[], None]) -> None:
        now = self.sim.now
        deadline = now + self.db_timeout
        if self.sys.prop and call.deadline is not None:
            deadline = min(deadline, call.deadline)
        gen = None
        if self.breaker is not None:
            allowed, gen = self.breaker.allow(now)
            if not allowed:
                self.counters["db_breaker_rejected"] += 1
                self._finish(call, release, 503, "db_breaker_open")
                return
        done = partial(self._db_result, call, key, release)
        if self.single_flight and key in self.flights:
            self.counters["coalesced"] += 1
            self._follow(call, key, deadline, done)
            return
        if self.single_flight:
            self.flights[key] = []
        self.counters["db_calls"] += 1
        dbcall = Call(deadline=deadline if self.sys.prop else None)
        if self.sys.prop:
            call.children.append(dbcall)  # caller cancellation propagates to the DB call
        timer = self.sim.at(deadline, self._db_timeout_fired, dbcall, key, gen, done)
        dbcall.on_response = partial(self._db_response, key, gen, timer, done)
        dbcall.on_abort = partial(self._db_cancelled, key, gen, timer, done)
        self.sys.send_db(dbcall, key)

    def _follow(self, call: Call, key: str, deadline: float, done: Callable[[int, str], None]) -> None:
        """Wait for the leader's result, but no longer than our own deadline."""
        waiter = Call(deadline=deadline)
        if self.sys.prop:
            call.children.append(waiter)
        timer = self.sim.at(deadline, lambda: (not waiter.done) and (waiter.abort(), done(504, "db_timeout")))
        def on_result(status: int, reason: str) -> None:
            if not waiter.done:
                waiter.done = True
                timer.cancel()
                done(status, reason)
        waiter.on_abort = lambda: (timer.cancel(), done(502, "db_error"))
        self.flights[key].append(on_result)

    def _resolve(self, key: str, status: int, reason: str) -> None:
        for waiter in self.flights.pop(key, []) if self.single_flight else []:
            waiter(status, reason)

    def _db_response(self, key: str, gen: Optional[int], timer: Timer, done: Callable[[int, str], None],
                     status: int, reason: str) -> None:
        timer.cancel()
        if status == 200:
            self._record(gen, True)
            self._resolve(key, 200, "")
            done(200, "")
        else:
            self._record(gen, False)
            self.counters["db_errors"] += 1
            self._resolve(key, 502, "db_error")
            done(502, "db_error")

    def _db_timeout_fired(self, dbcall: Call, key: str, gen: Optional[int], done: Callable[[int, str], None]) -> None:
        if dbcall.done:
            return
        dbcall.abort()
        self._record(gen, False)
        self.counters["db_timeouts"] += 1
        self._resolve(key, 504, "db_timeout")
        done(504, "db_timeout")

    def _db_cancelled(self, key: str, gen: Optional[int], timer: Timer, done: Callable[[int, str], None]) -> None:
        timer.cancel()
        self._record(gen, False)
        self.counters["db_errors"] += 1
        self._resolve(key, 502, "db_error")
        done(502, "db_error")

    def _record(self, gen: Optional[int], ok: bool) -> None:
        if self.breaker is not None and gen is not None:
            self.breaker.record(gen, ok, self.sim.now)

    def _db_result(self, call: Call, key: str, release: Callable[[], None], status: int, reason: str) -> None:
        if status != 200:
            self._finish(call, release, status, reason)
            return
        self.sys.cache.set(key)
        self.sim.after(self.sys.cache_op, self._finish, call, release, 200, "")

    # ---- health ----------------------------------------------------------------
    def health(self, call: Call) -> None:
        if not self.health_in_queue:
            self.sys.net(1, call.respond, 200, "")
            return
        def run(release: Callable[[], None]) -> None:
            self.sys.net(1, call.respond, 200, "")
            self.sim.after(0.0, release)
        self.queue.submit(Job(run=run, reject=lambda r: self.sys.net(1, call.respond, 503, r), exempt=True))


class _GwReq:
    __slots__ = ("call", "key", "tried", "n", "status", "reason", "timer")

    def __init__(self, call: Call, key: str) -> None:
        self.call, self.key = call, key
        self.tried: set[int] = set()
        self.n = 0
        self.status, self.reason = 503, "no_attempt"
        self.timer: Optional[Timer] = None


class Gateway:
    def __init__(self, sys: System) -> None:
        self.sys, self.sim = sys, sys.sim
        cfg = sys.cfg
        self.g = cfg["gateway"]
        m, pol = cfg["mitigations"], cfg["policies"]
        n = self.g["replicas_provisioned"]
        self.healthy = [True] * n
        self.ok_streak, self.fail_streak = [0] * n, [0] * n
        self.rr = 0
        self.use_budget, self.use_backoff = bool(m["retry_budget"]), bool(m["backoff_jitter"])
        self.budget = RetryBudget(pol["retry_budget"]["ratio"], pol["retry_budget"]["burst"])
        self.backoff = (pol["backoff"]["base_ms"] / 1000, pol["backoff"]["cap_ms"] / 1000)
        self.rng = self.sim.rng("gateway.jitter")
        self.requests = self.attempts = self.retries = self.ok = self.failed = 0
        self.no_upstream = self.ejections = 0
        hc = self.g["health_check"]
        phase = self.sim.rng("gateway.health_phase")
        for i in range(n):  # health loops start at different phases, as processes do
            self.sim.after(phase.random() * hc["interval_ms"] / 1000, self._health_check, i)

    # ---- routing -------------------------------------------------------------
    def pick(self, tried: set[int]) -> Optional[int]:
        act = range(self.sys.cfg["gateway"]["replicas_active"])
        healthy = sum(1 for i in act if self.healthy[i])
        panic = healthy < self.g["panic_threshold"] * len(act)
        self.rr += 1
        fallback = None
        for k in range(len(act)):
            i = act[(self.rr + k) % len(act)]
            if not panic and not self.healthy[i]:
                continue
            if i not in tried:
                return i
            if fallback is None:
                fallback = i
        return fallback

    def receive(self, call: Call, key: str) -> None:
        self.requests += 1
        if self.use_budget:
            self.budget.on_request()
        self._attempt(_GwReq(call, key))

    def _expired(self, st: _GwReq) -> bool:
        return st.call.cancelled or (self.sys.prop and st.call.deadline is not None
                                     and self.sim.now >= st.call.deadline)

    def _attempt(self, st: _GwReq) -> None:
        st.n += 1
        if st.n > self.g["max_attempts"]:
            self._fail(st)
            return
        if st.n > 1:
            if self.use_budget and not self.budget.try_retry():
                self._fail(st)
                return
            if self.use_backoff:
                delay = full_jitter(st.n - 1, *self.backoff, self.rng.random)
                self.sim.after(delay, self._after_backoff, st)
                return
            self.retries += 1
        self._forward(st)

    def _after_backoff(self, st: _GwReq) -> None:
        if self._expired(st):
            self._abandon(st)
            return
        self.retries += 1
        self._forward(st)

    def _forward(self, st: _GwReq) -> None:
        i = self.pick(st.tried)
        if i is None:
            self.no_upstream += 1
            st.status, st.reason = 503, "no_healthy_upstream"
            self._fail(st)
            return
        st.tried.add(i)
        self.attempts += 1
        timeout_at = self.sim.now + self.g["attempt_timeout_ms"] / 1000
        if self.sys.prop and st.call.deadline is not None:
            timeout_at = min(timeout_at, st.call.deadline)
        up = Call(deadline=timeout_at if self.sys.prop else None)
        st.call.children.append(up)  # client disconnect cancels this attempt
        up.on_response = partial(self._on_response, st)
        up.on_abort = partial(self._on_client_gone, st)
        st.timer = self.sim.at(timeout_at, self._on_timeout, st, up)
        self.sys.send_to_replica(i, up, st.key)

    def _on_timeout(self, st: _GwReq, up: Call) -> None:
        if up.done:
            return
        up.abort()
        st.status, st.reason = 504, "upstream_timeout"
        self._after_failure(st)

    def _on_response(self, st: _GwReq, status: int, reason: str) -> None:
        if st.timer is not None:
            st.timer.cancel()
        if st.call.cancelled:
            return
        if status == 200:
            self.ok += 1
            self.sys.net(1, st.call.respond, 200, "")
            return
        st.status, st.reason = status, reason
        self._after_failure(st)

    def _on_client_gone(self, st: _GwReq) -> None:
        if st.timer is not None:
            st.timer.cancel()

    def _after_failure(self, st: _GwReq) -> None:
        if st.call.cancelled:
            return
        if self._expired(st):
            self._abandon(st)
            return
        self._attempt(st)

    def _abandon(self, st: _GwReq) -> None:
        self.failed += 1
        self.sys.net(1, st.call.respond, 504, "deadline")

    def _fail(self, st: _GwReq) -> None:
        self.failed += 1
        self.sys.net(1, st.call.respond, st.status, st.reason)

    # ---- health checks -------------------------------------------------------
    def _health_check(self, i: int) -> None:
        hc = self.g["health_check"]
        call = Call()
        timer = self.sim.after(hc["timeout_ms"] / 1000, self._health_timeout, i, call)
        call.on_response = lambda status, _r: (timer.cancel(), self._health_update(i, status == 200))
        self.sys.send_health(i, call)

    def _health_timeout(self, i: int, call: Call) -> None:
        if call.done:
            return
        call.abort()
        self._health_update(i, False)

    def _health_update(self, i: int, ok: bool) -> None:
        hc = self.g["health_check"]
        if ok:
            self.ok_streak[i], self.fail_streak[i] = self.ok_streak[i] + 1, 0
            if not self.healthy[i] and self.ok_streak[i] >= hc["healthy_threshold"]:
                self.healthy[i] = True
        else:
            self.ok_streak[i], self.fail_streak[i] = 0, self.fail_streak[i] + 1
            if self.healthy[i] and self.fail_streak[i] >= hc["unhealthy_threshold"]:
                self.healthy[i] = False
                self.ejections += 1
        self.sim.after(hc["interval_ms"] / 1000, self._health_check, i)


class _Req:
    __slots__ = ("id", "sched", "key", "cold", "attempts", "reason", "deadline")

    def __init__(self, rid: int, sched: float, key: str, cold: bool, deadline: float) -> None:
        self.id, self.sched, self.key, self.cold = rid, sched, key, cold
        self.attempts, self.reason, self.deadline = 0, "", deadline


class Client:
    """Open-loop Poisson user population (mirror of services/loadgen)."""

    def __init__(self, sys: System, base_rate: float, segments: list[dict[str, float]],
                 duration_s: float) -> None:
        self.sys, self.sim = sys, sys.sim
        cfg = sys.cfg
        self.c, m, pol = cfg["client"], cfg["mitigations"], cfg["policies"]
        self.base_rate, self.segments, self.duration = base_rate, segments, duration_s
        self.arrivals = self.sim.rng("client.arrivals")
        self.jitter = self.sim.rng("client.jitter")
        k = cfg["keys"]
        self.keys = KeyGen(k["hot_keys"], k["zipf_s"], k["cold_fraction"])
        self.use_budget, self.use_backoff = bool(m["retry_budget"]), bool(m["backoff_jitter"])
        self.budget = RetryBudget(pol["retry_budget"]["ratio"], pol["retry_budget"]["burst"])
        self.breaker = CircuitBreaker.from_config(pol["circuit_breaker"]) if m["circuit_breaker"] else None
        self.backoff = (pol["backoff"]["base_ms"] / 1000, pol["backoff"]["cap_ms"] / 1000)
        self.t, self.next_id = 0.0, 0
        self.requests: list[tuple] = []
        self.attempt_rows: list[tuple] = []

    def start(self) -> None:
        self._schedule_next()

    def _rate_at(self, t: float) -> tuple[float, float]:
        until = self.duration
        for s in self.segments:
            if s["start_s"] <= t < s["end_s"]:
                return s["rate"], s["end_s"]
            if t < s["start_s"] < until:
                until = s["start_s"]
        return self.base_rate, until

    def _schedule_next(self) -> None:
        t = self.t
        while t < self.duration:
            rate, until = self._rate_at(t)
            if rate <= 0:
                t = until
                continue
            gap = self.arrivals.expovariate(rate)
            if t + gap >= until:
                t = until  # memoryless: redraw at the rate change
                continue
            t += gap
            self.t = t
            self.sim.at(t, self._arrive)
            return
        self.t = t

    def _arrive(self) -> None:
        self.next_id += 1
        key, cold = self.keys.next(self.arrivals, self.next_id)
        now = self.sim.now
        req = _Req(self.next_id, now, key, cold, now + self.c["deadline_ms"] / 1000)
        if self.use_budget:
            self.budget.on_request()
        self._attempt(req, 1)
        self._schedule_next()

    def _attempt(self, req: _Req, n: int) -> None:
        if n > 1:
            if self.sys.prop and self.sim.now >= req.deadline:
                self._finish(req, False, "deadline")
                return
            if self.use_budget and not self.budget.try_retry():
                self._finish(req, False, "budget_exhausted")
                return
            if self.use_backoff:
                self.sim.after(full_jitter(n - 1, *self.backoff, self.jitter.random), self._send, req, n)
                return
        self._send(req, n)

    def _send(self, req: _Req, n: int) -> None:
        now = self.sim.now
        gen = None
        if self.breaker is not None:
            allowed, gen = self.breaker.allow(now)
            if not allowed:
                self.attempt_rows.append((req.id, n, now, now, 0, "breaker_open"))
                self._finish(req, False, "breaker_open")
                return
        timeout = self.c["attempt_timeout_ms"] / 1000
        if self.sys.prop:
            timeout = min(timeout, req.deadline - now)
            if timeout <= 0:
                self._finish(req, False, "deadline")
                return
        req.attempts += 1
        call = Call(deadline=now + timeout if self.sys.prop else None)
        timer = self.sim.after(timeout, self._timeout, req, n, call, now, gen)
        call.on_response = partial(self._response, req, n, now, gen, timer)
        self.sys.net(1, self.sys.gateway.receive, call, req.key)

    def _timeout(self, req: _Req, n: int, call: Call, start: float, gen: Optional[int]) -> None:
        if call.done:
            return
        call.abort()
        self.attempt_rows.append((req.id, n, start, self.sim.now, 0, "timeout"))
        if self.breaker is not None:
            self.breaker.record(gen, False, self.sim.now)
        self._next(req, n, "timeout")

    def _response(self, req: _Req, n: int, start: float, gen: Optional[int], timer: Timer,
                  status: int, reason: str) -> None:
        timer.cancel()
        self.attempt_rows.append((req.id, n, start, self.sim.now, status, reason))
        if self.breaker is not None:
            self.breaker.record(gen, status == 200, self.sim.now)
        if status == 200:
            self._finish(req, True, "")
        else:
            self._next(req, n, reason)

    def _next(self, req: _Req, n: int, reason: str) -> None:
        req.reason = reason
        if n >= self.c["max_attempts"]:
            self._finish(req, False, reason)
        else:
            self._attempt(req, n + 1)

    def _finish(self, req: _Req, ok: bool, reason: str) -> None:
        now = self.sim.now
        good = ok and now <= req.deadline
        self.requests.append((req.id, req.sched, now, req.attempts, int(ok), int(good), reason, int(req.cold)))
