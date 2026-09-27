"""The operational metastability definition, on synthetic timelines."""

import math

import numpy as np
import pandas as pd

from analysis.detect import is_metastable, recovery_time, window_fraction


def timeline(goodput_frac_after: float, recover_at: float | None = None, n: int = 110,
             trigger: tuple[int, int] = (35, 45), rate: float = 200.0) -> pd.DataFrame:
    """Offered load constant; goodput = rate before the trigger, zero during it,
    then goodput_frac_after * rate (or full rate from recover_at onwards)."""
    t = np.arange(n)
    good = np.full(n, rate)
    good[(t >= trigger[0]) & (t < trigger[1])] = 0
    after = t >= trigger[1]
    good[after] = goodput_frac_after * rate
    if recover_at is not None:
        good[t >= recover_at] = rate
    return pd.DataFrame({"offered": rate, "goodput": good}, index=pd.Index(t, name="t"))


def test_collapsed_system_is_metastable():
    tl = timeline(0.0)
    assert is_metastable(tl, (35, 45), warmup_s=15)
    assert math.isnan(recovery_time(tl, 45, baseline=1.0))


def test_quick_recovery_is_not_metastable():
    tl = timeline(0.0, recover_at=48)
    assert not is_metastable(tl, (35, 45), warmup_s=15)
    assert recovery_time(tl, 45, baseline=1.0) == 3


def test_slow_recovery_is_not_metastable_but_slow():
    # 50% of users served until t=70, then full recovery: the average over
    # [50, 80) is above half of the baseline, so by the definition this is a
    # slow recovery, not a metastable failure.
    tl = timeline(0.5, recover_at=70)
    assert not is_metastable(tl, (35, 45), warmup_s=15)
    # full goodput from t=70 (25 s after the trigger); the window [69, 74)
    # already averages 90% of baseline, so recovery is measured at 24 s
    assert recovery_time(tl, 45, baseline=1.0) == 24


def test_degraded_state_below_threshold_is_metastable():
    tl = timeline(0.3)
    assert is_metastable(tl, (35, 45), warmup_s=15)


def test_higher_offered_load_after_trigger_is_not_counted():
    """If demand stays above the pre-trigger level, low goodput is overload,
    not metastability: the definition requires load back to normal."""
    tl = timeline(0.0)
    tl.loc[45:, "offered"] = 400.0
    assert not is_metastable(tl, (35, 45), warmup_s=15)


def test_not_enough_observation_time():
    tl = timeline(0.0, n=60)  # window [50, 80) does not fit
    assert not is_metastable(tl, (35, 45), warmup_s=15)


def test_window_fraction_is_ratio_of_sums():
    tl = pd.DataFrame({"offered": [100, 300], "goodput": [100, 0]}, index=[0, 1])
    assert window_fraction(tl, 0, 2) == 0.25  # not the mean of ratios (0.5)
