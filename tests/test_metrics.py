"""Percentile, goodput and per-second aggregation on hand-checkable toy data."""

import math

import numpy as np
import pandas as pd
import pytest

from analysis.metrics import goodput_mask, per_second_client, percentile


def test_percentile_nearest_rank_matches_hand_computation():
    data = [15, 20, 35, 40, 50]
    # nearest rank: ceil(p/100 * n)-th smallest value
    assert percentile(data, 50) == 35      # rank ceil(2.5) = 3
    assert percentile(data, 30) == 20      # rank ceil(1.5) = 2
    assert percentile(data, 100) == 50
    assert percentile(data, 0) == 15       # rank clamps to 1
    assert percentile(data, 99) == 50


def test_percentile_is_order_independent_and_returns_a_real_sample():
    rng = np.random.default_rng(0)
    data = rng.exponential(30, size=1001)
    p99 = percentile(rng.permutation(data), 99)
    assert p99 in data                      # never an interpolated value
    assert p99 == np.sort(data)[math.ceil(0.99 * 1001) - 1]


def test_percentile_edge_cases():
    assert math.isnan(percentile([], 50))
    assert percentile([7.0], 99) == 7.0
    with pytest.raises(ValueError):
        percentile([1, 2], 101)


def toy_requests() -> pd.DataFrame:
    # id, scheduled (ms), end (ms), ok, reason
    rows = [
        (1, 100, 150, 1, ""),            # fast success
        (2, 200, 1150, 1, ""),           # success, but 950 ms: within 1000 ms deadline
        (3, 300, 1400, 1, ""),           # success after 1100 ms: NOT goodput
        (4, 400, 800, 0, "timeout"),     # failure
        (5, 1100, 1200, 1, ""),          # second 1, fast success
        (6, 1500, 1520, 0, "queue_full"),  # fast policy rejection
    ]
    df = pd.DataFrame(rows, columns=["id", "t_sched_ms", "t_end_ms", "ok", "reason"])
    df["latency_ms"] = df["t_end_ms"] - df["t_sched_ms"]
    df["attempts"] = [1, 1, 2, 3, 1, 1]
    return df


def toy_attempts() -> pd.DataFrame:
    rows = [(1, 1, 100), (2, 1, 200), (3, 1, 300), (3, 2, 700), (4, 1, 400), (4, 2, 500), (4, 3, 600),
            (5, 1, 1100), (6, 1, 1500)]
    df = pd.DataFrame(rows, columns=["id", "attempt", "t_start_ms"])
    df["t_end_ms"] = df["t_start_ms"] + 10
    df["status"] = 200
    df["reason"] = ""
    return df


def test_goodput_mask_requires_success_and_deadline():
    g = goodput_mask(toy_requests(), deadline_ms=1000)
    assert g.tolist() == [True, True, False, False, True, False]


def test_per_second_client_buckets():
    tl = per_second_client(toy_requests(), toy_attempts(), deadline_ms=1000, horizon_s=3)
    # offered is bucketed by SCHEDULED time: 4 requests in second 0, 2 in second 1
    assert tl["offered"].tolist() == [4, 2, 0]
    # throughput/goodput by COMPLETION time
    assert tl["throughput"].tolist() == [1, 3, 0]       # ids 1 | 2,3,5
    assert tl["goodput"].tolist() == [1, 2, 0]          # id 3 was late
    assert tl["failed"].tolist() == [1, 1, 0]           # id 4 at 800 ms | id 6
    assert tl["rejected"].tolist() == [0, 1, 0]         # queue_full counts as a policy rejection
    assert tl["attempts"].tolist() == [7, 2, 0]
    assert tl["retries"].tolist() == [3, 0, 0]
    assert tl.loc[0, "amplification"] == pytest.approx(7 / 4)
    # p50 of successes completing in second 1: latencies 950, 1100, 100 -> 950
    assert tl.loc[1, "p50_ms"] == 950
    assert math.isnan(tl.loc[2, "p50_ms"])


def test_busy_but_useless_system_has_zero_goodput():
    """Throughput can be high while goodput is zero: every success is late."""
    n = 100
    df = pd.DataFrame({"id": range(n), "t_sched_ms": 0.0, "t_end_ms": 1500.0, "ok": 1, "reason": "",
                       "latency_ms": 1500.0, "attempts": 1})
    att = pd.DataFrame({"id": range(n), "attempt": 1, "t_start_ms": 0.0, "t_end_ms": 1500.0,
                        "status": 200, "reason": ""})
    tl = per_second_client(df, att, deadline_ms=1000, horizon_s=2)
    assert tl["throughput"].sum() == n
    assert tl["goodput"].sum() == 0
