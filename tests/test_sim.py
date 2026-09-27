"""Simulator determinism and component behaviour."""

import pandas as pd
import pytest

from experiments.lab import resolve_system
from sim.engine import Simulator
from sim.queue import Job, QueueOptions, WorkQueue
from sim.run import simulate

SHORT = {"name": "t", "duration_s": 20, "warmup_s": 2, "base_load": 0.7,
         "events": [{"at_s": 8, "kind": "spike", "multiplier": 2.0, "duration_s": 3}]}


@pytest.fixture(scope="module")
def cfg():
    return resolve_system()


def test_same_seed_gives_identical_output(cfg):
    a = simulate(cfg, SHORT, seed=7, rate=150)
    b = simulate(cfg, SHORT, seed=7, rate=150)
    pd.testing.assert_frame_equal(a.requests, b.requests)
    pd.testing.assert_frame_equal(a.attempts, b.attempts)
    pd.testing.assert_frame_equal(a.server, b.server)


def test_different_seed_gives_different_output(cfg):
    a = simulate(cfg, SHORT, seed=7, rate=150)
    b = simulate(cfg, SHORT, seed=8, rate=150)
    assert not a.requests["t_sched_ms"].equals(b.requests["t_sched_ms"])


def test_open_loop_arrivals_do_not_depend_on_the_system(cfg):
    """The arrival process must be identical whatever the system does:
    that is what open-loop means (and what closed-loop gets wrong)."""
    healthy = simulate(cfg, {**SHORT, "events": []}, seed=3, rate=150)
    slow = dict(cfg, app={**cfg["app"], "work_ms": 500})   # a far slower system
    overloaded = simulate(slow, {**SHORT, "events": []}, seed=3, rate=150)
    pd.testing.assert_series_equal(healthy.requests["t_sched_ms"], overloaded.requests["t_sched_ms"])


def test_poisson_rate_is_respected(cfg):
    res = simulate(cfg, {**SHORT, "duration_s": 60, "events": []}, seed=1, rate=100)
    assert 100 * 60 * 0.95 < len(res.requests) < 100 * 60 * 1.05


def test_queue_limit_rejects_immediately():
    sim = Simulator(1)
    q = WorkQueue(sim, QueueOptions(workers=2, limit=3))
    outcomes: list[str] = []
    def job() -> Job:
        return Job(run=lambda release: sim.after(1.0, lambda: (outcomes.append("ran"), release())),
                   reject=lambda r: outcomes.append(r))
    admitted = [q.submit(job()) for _ in range(6)]
    assert admitted == [True, True, True, True, True, False]  # 2 running + 3 queued
    assert q.busy == 2 and len(q) == 3
    sim.run(until=10)
    assert outcomes.count("ran") == 5


def test_queue_drop_expired_is_free():
    sim = Simulator(1)
    q = WorkQueue(sim, QueueOptions(workers=1, drop_expired=True))
    ran: list[int] = []
    q.submit(Job(run=lambda release: sim.after(1.0, release), reject=lambda r: None))
    for i in range(5):  # all expire while the first job runs
        q.submit(Job(run=lambda release, i=i: (ran.append(i), release()), reject=lambda r: None,
                     deadline=0.5))
    sim.run(until=5)
    assert ran == []
    assert q.stats["dropped_expired"] == 5
    assert sim.now == 5  # nothing else was scheduled: the drops cost no time


def test_baseline_spike_is_metastable_and_mitigation_recovers(cfg):
    from analysis.detect import window_fraction
    from analysis.metrics import per_second_client
    sc = {"name": "t", "duration_s": 70, "warmup_s": 5, "base_load": 0.7,
          "events": [{"at_s": 15, "kind": "spike", "multiplier": 2.0, "duration_s": 5}]}
    base = simulate(cfg, sc, seed=1, rate=210)
    tl = per_second_client(base.requests, base.attempts, 1000, 70)
    assert window_fraction(tl, 25, 55) < 0.1          # collapsed and stays collapsed
    shed = simulate(resolve_system("load_shedding"), sc, seed=1, rate=210)
    tl = per_second_client(shed.requests, shed.attempts, 1000, 70)
    assert window_fraction(tl, 25, 55) > 0.9          # recovers
