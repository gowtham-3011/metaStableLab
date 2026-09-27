"""Operational definition of a metastable failure, and per-run summaries.

DEFINITION (also in docs/design.md)
-----------------------------------
Let B be the pre-trigger goodput fraction (goodput / offered, averaged over
the steady window after warm-up and before the trigger). After the trigger
ends, a run is METASTABLE if

    the goodput fraction, averaged over [end + 5 s, end + 35 s],
    stays below 50% of B,
    while offered load in that window is no higher than before the trigger.

In words: the trigger is gone, demand is back to a level the system handled
fine a minute ago, and yet for 30 s at least half of the users who were being
served are no longer served. The 5 s grace period lets queues left by any
short trigger drain. A system that recovers even slowly (for example after
20 s) is not metastable by this definition. It is "slow to recover", which
the recovery time captures.

RECOVERY TIME: seconds from the end of the trigger to the START of the first
5-second window whose goodput fraction reaches 90% of B, provided the next
windows also stay above 90% for 5 seconds. Resolution is about 1 s: a window
can qualify while one of its seconds is still partly degraded. If recovery
never happens before the run ends, it is censored (reported as NaN with
recovered = False).
"""

from __future__ import annotations

import math
from dataclasses import asdict, dataclass
from typing import Any

import numpy as np
import pandas as pd

from analysis.metrics import POLICY_REJECTIONS, Run, percentile, timeline

METASTABLE_FRACTION = 0.5   # "goodput below X% of pre-trigger level" ...
METASTABLE_WINDOW_S = 30.0  # ... "for Y seconds after the trigger ends"
GRACE_S = 5.0
RECOVERY_FRACTION = 0.9
RECOVERY_HOLD_S = 5
ROLLING_S = 5


@dataclass
class RunSummary:
    """Headline numbers for one run. NaN means "not applicable/measurable"."""

    run_id: str
    scenario: str
    mitigation: str
    seed: int
    source: str
    base_rate: float
    pre_goodput_frac: float     # B: steady state before the trigger
    trigger_goodput_frac: float  # during the trigger window
    post_goodput_frac: float    # [end+5s, end+35s]
    metastable: bool
    recovered: bool
    recovery_s: float
    pre_p50_ms: float
    pre_p99_ms: float
    pre_rejected_frac: float    # cost: legit requests rejected in normal operation
    rejected_frac: float        # all policy rejections / all requests after warm-up
    post_amplification: float   # attempts per request after the trigger
    peak_app_queue: float
    peak_db_queue: float

    def as_dict(self) -> dict[str, Any]:
        return asdict(self)


def rolling_fraction(tl: pd.DataFrame, window_s: int = ROLLING_S) -> pd.Series:
    """Trailing-window goodput / offered (sums, not a mean of ratios)."""
    good = tl["goodput"].rolling(window_s, min_periods=window_s).sum()
    off = tl["offered"].rolling(window_s, min_periods=window_s).sum()
    return good / off.replace(0, np.nan)


def window_fraction(tl: pd.DataFrame, start: float, end: float) -> float:
    """Goodput fraction over [start, end) seconds, as a ratio of sums."""
    w = tl.loc[(tl.index >= start) & (tl.index < end)]
    off = w["offered"].sum()
    return float(w["goodput"].sum() / off) if off > 0 else math.nan


def recovery_time(tl: pd.DataFrame, trigger_end: float, baseline: float) -> float:
    """Seconds after trigger_end until goodput stays >= 90% of baseline."""
    frac = rolling_fraction(tl)
    ok = (frac >= RECOVERY_FRACTION * baseline).to_numpy()
    t = tl.index.to_numpy()
    for i in range(len(t)):
        if t[i] < trigger_end:
            continue
        if i + RECOVERY_HOLD_S <= len(t) and ok[i:i + RECOVERY_HOLD_S].all():
            # the rolling window ending at t[i] must lie after the trigger
            return float(max(0.0, t[i] - (ROLLING_S - 1) - trigger_end))
    return math.nan


def is_metastable(tl: pd.DataFrame, trigger: tuple[float, float], warmup_s: float) -> bool:
    """Apply the operational definition from the module docstring."""
    t0, t1 = trigger
    base = window_fraction(tl, warmup_s, t0)
    lo, hi = t1 + GRACE_S, t1 + GRACE_S + METASTABLE_WINDOW_S
    if hi > tl.index.max() + 1 or math.isnan(base):
        return False  # not enough observation time to judge
    post = window_fraction(tl, lo, hi)
    pre_rate = tl.loc[(tl.index >= warmup_s) & (tl.index < t0), "offered"].mean()
    post_rate = tl.loc[(tl.index >= lo) & (tl.index < hi), "offered"].mean()
    load_back_to_normal = post_rate <= 1.05 * pre_rate + 3 * math.sqrt(max(pre_rate, 1.0))
    return bool(load_back_to_normal and post < METASTABLE_FRACTION * base)


def summarize(run: Run, tl: pd.DataFrame | None = None) -> RunSummary:
    """Compute the headline numbers for one run."""
    tl = timeline(run) if tl is None else tl
    warm = float(run.scenario["warmup_s"])
    trig = run.trigger_window or (float(run.scenario["duration_s"]),) * 2
    t0, t1 = trig
    base = window_fraction(tl, warm, t0)
    rec = recovery_time(tl, t1, base) if run.trigger_window else math.nan
    pre = tl.loc[(tl.index >= warm) & (tl.index < t0)]
    req = run.requests
    after_warm = req[req["t_sched_ms"] >= warm * 1000]
    pre_req = after_warm[after_warm["t_sched_ms"] < t0 * 1000]

    def rejected(df: pd.DataFrame) -> float:
        if df.empty:
            return math.nan
        return float(((df["ok"] == 0) & df["reason"].isin(POLICY_REJECTIONS)).mean())

    post_lo, post_hi = t1 + GRACE_S, t1 + GRACE_S + METASTABLE_WINDOW_S
    post = tl.loc[(tl.index >= post_lo) & (tl.index < post_hi)]
    ok_pre = pre_req[pre_req["ok"] == 1]["latency_ms"].to_numpy()
    return RunSummary(
        run_id=str(run.meta.get("run_id", run.path.name)),
        scenario=str(run.meta.get("scenario", run.scenario.get("name"))),
        mitigation=str(run.meta.get("mitigation", "?")),
        seed=int(run.meta.get("seed", -1)),
        source=str(run.meta.get("source", "real")),
        base_rate=float(run.meta.get("base_rate", math.nan)),
        pre_goodput_frac=base,
        trigger_goodput_frac=window_fraction(tl, t0, max(t1, t0 + 1)) if run.trigger_window else math.nan,
        post_goodput_frac=window_fraction(tl, post_lo, post_hi) if run.trigger_window else math.nan,
        metastable=is_metastable(tl, trig, warm) if run.trigger_window else False,
        recovered=not math.isnan(rec),
        recovery_s=rec,
        pre_p50_ms=percentile(ok_pre, 50),
        pre_p99_ms=percentile(ok_pre, 99),
        pre_rejected_frac=rejected(pre_req),
        rejected_frac=rejected(after_warm),
        post_amplification=float(post["attempts"].sum() / post["offered"].sum()) if post["offered"].sum() else math.nan,
        peak_app_queue=float(tl["app_queue"].max()) if "app_queue" in tl else math.nan,
        peak_db_queue=float(tl["db_queue"].max()) if "db_queue" in tl else math.nan,
    )
