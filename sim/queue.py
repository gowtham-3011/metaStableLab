"""Simulated work queue: a line-by-line mirror of services/internal/workqueue."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
from typing import Callable, Optional

from sim.engine import Simulator


@dataclass
class QueueOptions:
    workers: int
    limit: int = 0                 # <= 0: unbounded
    drop_expired: bool = False
    min_budget_s: float = 0.0
    codel: bool = False
    codel_target_s: float = 0.0
    codel_interval_s: float = 0.0
    adaptive_lifo: bool = False


@dataclass
class Job:
    """run(release) must call release() when the worker is free again."""

    run: Callable[[Callable[[], None]], None]
    reject: Callable[[str], None]
    deadline: Optional[float] = None
    call: Optional["object"] = None   # anything with a .cancelled attribute
    exempt: bool = False
    enqueued: float = field(default=0.0, init=False)


class WorkQueue:
    def __init__(self, sim: Simulator, opts: QueueOptions) -> None:
        self.sim, self.opts = sim, opts
        self.items: deque[Job] = deque()
        self.busy = 0
        self.last_empty = 0.0
        self.stats = dict(admitted=0, rejected_full=0, completed=0, dropped_expired=0,
                          dropped_cancelled=0, dropped_codel=0, flushed=0, wait_us_total=0)

    def __len__(self) -> int:
        return len(self.items)

    def submit(self, job: Job) -> bool:
        """Admit job (True) or reject it immediately because the queue is full."""
        o = self.opts
        if not job.exempt and o.limit > 0 and len(self.items) >= o.limit:
            self.stats["rejected_full"] += 1
            return False
        if not self.items:
            self.last_empty = self.sim.now
        job.enqueued = self.sim.now
        self.items.append(job)
        self.stats["admitted"] += 1
        self._dispatch()
        return True

    def flush(self) -> int:
        jobs, self.items = list(self.items), deque()
        self.last_empty = self.sim.now
        for j in jobs:
            self.stats["flushed"] += 1
            j.reject("flushed")
        return len(jobs)

    def _dispatch(self) -> None:
        o, now = self.opts, self.sim.now
        while self.busy < o.workers and self.items:
            congested = now - self.last_empty > o.codel_interval_s
            job = self.items.pop() if (o.adaptive_lifo and congested) else self.items.popleft()
            if not self.items:
                self.last_empty = now
            reason = self._drop_reason(job, now, congested)
            if reason:
                self.stats["dropped_" + reason] += 1
                job.reject(reason)
                continue
            self.stats["wait_us_total"] += int((now - job.enqueued) * 1e6)
            self.busy += 1
            job.run(self._release)

    def _release(self) -> None:
        self.busy -= 1
        self.stats["completed"] += 1
        self._dispatch()

    def _drop_reason(self, job: Job, now: float, congested: bool) -> str:
        if job.exempt:
            return ""
        o = self.opts
        if o.drop_expired:
            if job.call is not None and getattr(job.call, "cancelled", False):
                return "cancelled"
            if job.deadline is not None and job.deadline - now < o.min_budget_s:
                return "expired"
        if o.codel:
            limit = o.codel_target_s if congested else o.codel_interval_s
            if now - job.enqueued > limit:
                return "codel"
        return ""
