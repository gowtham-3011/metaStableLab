"""Properties of the fluid model that the docs rely on."""

import math

import pytest

from experiments.lab import resolve_system
from model.fluid import FluidModel, SystemParams, attempts_per_request


@pytest.fixture(scope="module")
def base() -> FluidModel:
    return FluidModel(SystemParams.from_config(resolve_system()))


def test_capacity_formula(base):
    p = base.p
    hold = (p.app_work_s + p.overhead_s + p.cache_op_s
            + (1 - p.hit_rate) * (p.db_service_s + p.cache_op_s + 2 * p.hop_s))
    assert p.app_capacity == pytest.approx(p.replicas * p.app_workers / hold)
    assert p.db_capacity == pytest.approx(4 / 0.025)
    assert p.capacity == pytest.approx(min(p.app_capacity, p.db_capacity / (1 - p.hit_rate)))


def test_attempts_per_request_limits():
    assert attempts_per_request(1.0, 6) == pytest.approx(1.0)
    assert attempts_per_request(0.0, 6) == 6
    assert attempts_per_request(0.5, 2) == pytest.approx(1.5)


def test_critical_load_is_capacity_over_amplification(base):
    assert base.p.max_amplification == 6
    assert base.p.critical_load == pytest.approx(base.p.app_capacity / 6)


def test_no_collapsed_state_below_critical_load(base):
    lam = 0.9 * base.p.critical_load
    assert math.isinf(base.tipping_queue(lam))


def test_tipping_queue_shrinks_as_load_grows(base):
    mu = base.p.app_capacity
    qs = [base.tipping_queue(f * mu) for f in (0.3, 0.5, 0.7, 0.9)]
    assert all(math.isfinite(q) for q in qs)
    assert qs == sorted(qs, reverse=True)


def test_bistability_at_70_percent(base):
    """Healthy state drains, a big backlog grows: two stable states."""
    mu = base.p.app_capacity
    lam = 0.7 * mu
    q_star = base.tipping_queue(lam)
    assert base.drift(0.5 * q_star, lam, mu) < 0
    assert base.drift(1.5 * q_star, lam, mu) > 0


def test_long_spike_tips_short_spike_does_not(base):
    lam = 0.7 * base.p.app_capacity
    assert not base.recovers(lam, load_mult=2.0, trigger_len=10.0)
    assert base.recovers(lam, load_mult=2.0, trigger_len=0.2)


def test_retry_budget_removes_the_collapsed_state():
    m = FluidModel(SystemParams.from_config(resolve_system("retry_budget")))
    lam = 0.7 * m.p.app_capacity
    assert math.isinf(m.tipping_queue(lam))
    assert m.recovers(lam, load_mult=2.0, trigger_len=10.0)


def test_short_queues_remove_the_collapsed_state():
    m = FluidModel(SystemParams.from_config(resolve_system("load_shedding")))
    assert m.p.critical_load == pytest.approx(m.p.app_capacity)
    assert m.recovers(0.7 * m.p.app_capacity, load_mult=2.0, trigger_len=10.0)


def test_backoff_alone_does_not_change_the_fluid_prediction(base):
    m = FluidModel(SystemParams.from_config(resolve_system("backoff_jitter")))
    lam = 0.7 * base.p.app_capacity
    assert m.tipping_queue(lam) == pytest.approx(base.tipping_queue(lam))
