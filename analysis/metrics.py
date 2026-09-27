"""Turn raw per-request / per-attempt logs into per-second metrics.

The same functions process real-system runs and simulator runs (both write
the same CSV schema), so the two are compared like with like.

Definitions (all per 1-second bucket):
  offered     user requests SCHEDULED in the second (open loop: this is
              demand, independent of how the system is coping)
  throughput  requests that completed successfully in the second
  goodput     requests that completed successfully AND within the client
              deadline, the only completions a user actually benefits from
  failed      requests whose final outcome in the second was a failure
  p50/p95/p99 nearest-rank latency percentiles of SUCCESSFUL requests
              completing in the second (failures are reported separately,
              so a fast "503" can never make latency look good)
  attempts    attempts sent over the network (local fail-fast excluded)
  retries     attempts that were not a request's first
  amplification = attempts / offered (1.0 = no retries)
"""

from __future__ import annotations

import json
import math
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable, Sequence

import numpy as np
import pandas as pd
import yaml

# Failure reasons produced deliberately by a mitigation (fast rejections),
# as opposed to timeouts and errors. Used to measure a mitigation's cost.
POLICY_REJECTIONS = frozenset({
    "queue_full", "codel", "expired", "cancelled", "breaker_open", "db_breaker_open",
    "budget_exhausted", "deadline", "no_healthy_upstream",
})


def percentile(values: Sequence[float] | np.ndarray, p: float) -> float:
    """Nearest-rank percentile: the smallest value with at least p% of the
    data at or below it. Returns NaN for empty input.

    Nearest-rank (not linear interpolation) is used because it always
    returns a latency that some request actually had, and it is the same
    definition the Go load generator uses for its live view.
    """
    if not 0 <= p <= 100:
        raise ValueError(f"percentile must be in [0, 100], got {p}")
    arr = np.sort(np.asarray(values, dtype=float))
    if arr.size == 0:
        return math.nan
    rank = max(1, math.ceil(p / 100 * arr.size))
    return float(arr[rank - 1])


def goodput_mask(requests: pd.DataFrame, deadline_ms: float) -> pd.Series:
    """True for requests that succeeded within the client deadline."""
    return (requests["ok"] == 1) & (requests["latency_ms"] <= deadline_ms)


def _bucket(ms: pd.Series) -> pd.Series:
    return (ms // 1000).astype(int)


def per_second_client(requests: pd.DataFrame, attempts: pd.DataFrame,
                      deadline_ms: float, horizon_s: int) -> pd.DataFrame:
    """Client-side metrics per second, from the raw request/attempt logs."""
    idx = pd.RangeIndex(0, horizon_s, name="t")
    req = requests.assign(sched_s=_bucket(requests["t_sched_ms"]), end_s=_bucket(requests["t_end_ms"]))
    good = goodput_mask(req, deadline_ms)
    ok = req[req["ok"] == 1]

    out = pd.DataFrame(index=idx)
    out["offered"] = req.groupby("sched_s").size()
    out["throughput"] = ok.groupby("end_s").size()
    out["goodput"] = req[good].groupby("end_s").size()
    out["failed"] = req[req["ok"] == 0].groupby("end_s").size()
    rejected = req[(req["ok"] == 0) & req["reason"].isin(POLICY_REJECTIONS)]
    out["rejected"] = rejected.groupby("end_s").size()

    sent = attempts[attempts["reason"].fillna("") != "breaker_open"]
    sent = sent.assign(start_s=_bucket(sent["t_start_ms"]))
    out["attempts"] = sent.groupby("start_s").size()
    out["retries"] = sent[sent["attempt"] > 1].groupby("start_s").size()
    out = out.fillna(0).astype(float)

    lat = ok.groupby("end_s")["latency_ms"]
    for p in (50, 95, 99):
        out[f"p{p}_ms"] = lat.apply(lambda s, p=p: percentile(s.to_numpy(), p)).reindex(idx)
    out["amplification"] = out["attempts"] / out["offered"].replace(0, np.nan)
    out["goodput_frac"] = out["goodput"] / out["offered"].replace(0, np.nan)
    return out


def per_second_server(server: pd.DataFrame, start_unix: float, horizon_s: int) -> pd.DataFrame:
    """Server-side metrics per second from the 1 Hz /metrics samples.

    Counters are converted to rates by differencing consecutive samples;
    gauges (queue lengths, healthy replicas) are taken as sampled.
    """
    idx = pd.RangeIndex(0, horizon_s, name="t")
    if server.empty:
        return pd.DataFrame(index=idx)
    s = server.sort_values("ts").copy()
    s["t"] = np.floor(s["ts"] - start_unix).astype(int)
    s = s.groupby("t").last()
    dt = s.index.to_series().diff().replace(0, np.nan)

    def rate(col: str) -> pd.Series:
        return s[col].diff() / dt if col in s else pd.Series(np.nan, index=s.index)

    def total(pattern: str) -> pd.Series:
        cols = [c for c in s.columns if c.startswith("app-") and c.endswith(pattern)]
        return s[cols].sum(axis=1) if cols else pd.Series(0.0, index=s.index)

    out = pd.DataFrame(index=s.index)
    out["app_queue"] = total(".queue.len")
    out["app_busy"] = total(".queue.busy")
    out["db_queue"] = s.get("db.queue.len", np.nan)
    out["db_busy"] = s.get("db.queue.busy", np.nan)
    out["healthy_replicas"] = s.get("gateway.healthy_active", np.nan)
    out["active_replicas"] = s.get("gateway.replicas_active", np.nan)
    hits, misses = rate("cache.hits"), rate("cache.misses")
    out["cache_hit_rate"] = hits / (hits + misses).replace(0, np.nan)
    out["db_qps"] = rate("db.queue.completed")
    out["db_rejected_ps"] = rate("db.queue.rejected_full")
    out["gw_attempts_ps"] = rate("gateway.attempts")
    out["gw_retries_ps"] = rate("gateway.retries")
    app_done = [c for c in s.columns if c.startswith("app-") and c.endswith(".queue.completed")]
    out["app_completed_ps"] = s[app_done].sum(axis=1).diff() / dt if app_done else np.nan
    # Requests a worker actually executed (whether or not anyone was still
    # waiting). Each executed request makes exactly one cache lookup, while
    # health checks make none, so hits + misses counts executed requests.
    lookups = [c for c in s.columns if c.startswith("app-") and c.endswith((".cache_hits", ".cache_misses"))]
    out["app_executed_ps"] = s[lookups].sum(axis=1).diff() / dt if lookups else np.nan
    return out.reindex(idx)


@dataclass
class Run:
    """Everything recorded for one run (real or simulated)."""

    path: Path
    meta: dict[str, Any]
    config: dict[str, Any]
    scenario: dict[str, Any]
    requests: pd.DataFrame
    attempts: pd.DataFrame
    server: pd.DataFrame
    events: list[dict[str, Any]]

    @property
    def deadline_ms(self) -> float:
        return float(self.config["client"]["deadline_ms"])

    @property
    def horizon_s(self) -> int:
        return int(math.ceil(float(self.scenario["duration_s"])))

    @property
    def trigger_window(self) -> tuple[float, float] | None:
        w = self.meta.get("trigger_window")
        return tuple(w) if w else None  # type: ignore[return-value]


def load_run(path: Path | str) -> Run:
    """Load a run directory written by the runner or the simulator."""
    p = Path(path)
    missing = [f for f in ("run.json", "config.yaml", "scenario.yaml", "requests.csv", "attempts.csv")
               if not (p / f).exists()]
    if missing:
        raise FileNotFoundError(f"{p} is not a complete run directory (missing {missing})")
    server = pd.read_csv(p / "server.csv") if (p / "server.csv").exists() else pd.DataFrame()
    events = json.loads((p / "events.json").read_text()) if (p / "events.json").exists() else []
    return Run(
        path=p,
        meta=json.loads((p / "run.json").read_text()),
        config=yaml.safe_load((p / "config.yaml").read_text()),
        scenario=yaml.safe_load((p / "scenario.yaml").read_text()),
        requests=pd.read_csv(p / "requests.csv", keep_default_na=False, na_values={"latency_ms": [""]}),
        attempts=pd.read_csv(p / "attempts.csv", keep_default_na=False),
        server=server,
        events=events,
    )


def timeline(run: Run) -> pd.DataFrame:
    """Per-second client + server metrics for a run, indexed by second."""
    client = per_second_client(run.requests, run.attempts, run.deadline_ms, run.horizon_s)
    server = per_second_server(run.server, float(run.meta.get("start_unix", 0.0)), run.horizon_s)
    return client.join(server, how="left")


def load_runs(paths: Iterable[Path | str]) -> list[Run]:
    return [load_run(p) for p in paths]
