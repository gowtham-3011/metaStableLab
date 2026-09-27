"""Aggregate per-run summaries into tables (mean, spread, confidence intervals).

Every headline number in docs/findings.md comes from here. Rules:
  * never a single run: each cell aggregates all seeds (n is always shown);
  * 95% confidence intervals use Student's t with n-1 degrees of freedom,
    because with n = 3 a normal approximation would be badly overconfident;
  * recovery time is CENSORED when a run never recovered. Averaging only the
    runs that recovered would flatter a mitigation, so we report
    "recovered k/n" and the median with censored runs counted as infinite.
"""

from __future__ import annotations

import json
import math
from pathlib import Path
from typing import Iterable

import numpy as np
import pandas as pd
from scipy import stats

from experiments.lab import RESULTS_DIR

MITIGATION_ORDER = ["none", "deadline_propagation", "backoff_jitter", "retry_budget", "load_shedding",
                    "circuit_breaker", "single_flight", "recommended"]
SCENARIO_ORDER = ["spike", "cache_flush", "replica_crash", "slow_db"]
LABELS = {
    "none": "No mitigation", "deadline_propagation": "Deadline propagation",
    "backoff_jitter": "Backoff + jitter", "retry_budget": "Retry budget", "load_shedding": "Load shedding",
    "circuit_breaker": "Circuit breaker", "single_flight": "Single-flight", "recommended": "Recommended combo",
    "no_retries": "No retries (ablation)", "shallow_health": "Shallow health checks (ablation)",
    "fail_closed": "Fail-closed LB (ablation)",
    "spike": "Traffic spike", "cache_flush": "Cache flush", "replica_crash": "Replica crash", "slow_db": "Slow DB",
}


def collect(source: str = "real", prefix: str | None = None, root: Path | None = None) -> pd.DataFrame:
    """Load every summary.json under results/runs (real) or results/sim (sim)."""
    base = root or RESULTS_DIR / ("runs" if source == "real" else "sim")
    rows = []
    for p in sorted(base.glob("*/summary.json")):
        if prefix and not p.parent.name.startswith(prefix):
            continue
        d = json.loads(p.read_text())
        d["run_dir"] = str(p.parent)
        rows.append(d)
    df = pd.DataFrame(rows)
    if df.empty:
        return df
    for col in ("metastable", "recovered"):
        df[col] = df[col].astype(bool)
    return df


def t_ci(values: Iterable[float], level: float = 0.95) -> tuple[float, float, float, int]:
    """(mean, std, half-width of the CI, n) with Student's t; NaNs ignored."""
    x = np.asarray([v for v in values if v is not None and not math.isnan(v)], dtype=float)
    n = len(x)
    if n == 0:
        return math.nan, math.nan, math.nan, 0
    if n == 1:
        return float(x[0]), math.nan, math.nan, 1
    sd = float(x.std(ddof=1))
    half = float(stats.t.ppf(0.5 + level / 2, n - 1) * sd / math.sqrt(n))
    return float(x.mean()), sd, half, n


def censored_median(recovery_s: pd.Series, recovered: pd.Series) -> float:
    """Median recovery time with never-recovered runs counted as +inf."""
    vals = np.where(recovered.to_numpy(), recovery_s.to_numpy(dtype=float), np.inf)
    return float(np.median(vals)) if len(vals) else math.nan


def aggregate(df: pd.DataFrame, by: list[str] | None = None) -> pd.DataFrame:
    """One row per group with the headline statistics."""
    by = by or ["scenario", "mitigation"]
    out = []
    for key, g in df.groupby(by, sort=False):
        key = key if isinstance(key, tuple) else (key,)
        row = dict(zip(by, key))
        row["n"] = len(g)
        for col in ("post_goodput_frac", "trigger_goodput_frac", "pre_goodput_frac", "pre_rejected_frac",
                    "pre_p50_ms", "pre_p99_ms", "post_amplification", "rejected_frac"):
            mean, sd, half, _ = t_ci(g[col])
            row[f"{col}_mean"], row[f"{col}_sd"], row[f"{col}_ci95"] = mean, sd, half
        row["metastable_runs"] = int(g["metastable"].sum())
        row["recovered_runs"] = int(g["recovered"].sum())
        row["recovery_median_s"] = censored_median(g["recovery_s"], g["recovered"])
        rec = g.loc[g["recovered"], "recovery_s"]
        row["recovery_mean_s_if_recovered"] = float(rec.mean()) if len(rec) else math.nan
        out.append(row)
    res = pd.DataFrame(out)
    return sort_frame(res)


def sort_frame(df: pd.DataFrame) -> pd.DataFrame:
    """Order rows by the canonical scenario / mitigation order."""
    def rank(col: str, order: list[str]) -> pd.Series:
        return df[col].map(lambda v: order.index(v) if v in order else len(order))
    keys = []
    if "scenario" in df:
        df = df.assign(_s=rank("scenario", SCENARIO_ORDER))
        keys.append("_s")
    if "mitigation" in df:
        df = df.assign(_m=rank("mitigation", MITIGATION_ORDER))
        keys.append("_m")
    return df.sort_values(keys).drop(columns=keys).reset_index(drop=True) if keys else df


def fmt_ci(mean: float, half: float, pct: bool = True, digits: int = 0) -> str:
    """'42% ± 7' style cell; '—' for missing."""
    if mean is None or math.isnan(mean):
        return "—"
    scale = 100 if pct else 1
    unit = "%" if pct else ""
    if half is None or math.isnan(half):
        return f"{mean * scale:.{digits}f}{unit}"
    return f"{mean * scale:.{digits}f}{unit} ± {half * scale:.{digits}f}"


def fmt_recovery(row: pd.Series) -> str:
    n, k = int(row["n"]), int(row["recovered_runs"])
    if k == 0:
        return f"never (0/{n})"
    med = row["recovery_median_s"]
    med_s = "∞" if math.isinf(med) else f"{med:.0f} s"
    return f"{med_s} ({k}/{n})"


def markdown_table(agg: pd.DataFrame, columns: dict[str, callable]) -> str:
    """Render selected aggregate columns as a GitHub markdown table."""
    header = "| " + " | ".join(columns) + " |"
    sep = "|" + "|".join("---" for _ in columns) + "|"
    lines = [header, sep]
    for _, row in agg.iterrows():
        lines.append("| " + " | ".join(str(f(row)) for f in columns.values()) + " |")
    return "\n".join(lines)


def label(key: str) -> str:
    return LABELS.get(key, key)
