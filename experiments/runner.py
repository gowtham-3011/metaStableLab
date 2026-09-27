"""Drive one scenario against the running system and save its raw data.

A run is: push config -> reset state (flush queues, clear faults, pre-warm
the cache) -> start the metrics poller -> start the load schedule -> fire
the scenario's fault events on time -> wait for the load generator to drain
-> save everything under results/runs/<run_id>/:

    config.yaml        fully resolved system config (reproduce the run from it)
    scenario.yaml      the scenario, including the computed base rate
    requests.csv       one row per user request      (written by loadgen)
    attempts.csv       one row per attempt            (written by loadgen)
    server.csv         1 Hz samples of every service's /metrics
    events.json        when each fault actually fired
    run.json           run metadata (seed, mitigation, backend, clocks)
"""

from __future__ import annotations

import json
import logging
import threading
import time
from pathlib import Path
from typing import Any, Mapping

import pandas as pd
import requests
import yaml

from experiments.lab import (RESULTS_DIR, Endpoints, base_rate, service_config,
                             trigger_window)

log = logging.getLogger("runner")


class Lab:
    """Thin HTTP client for the lab's control and admin endpoints."""

    def __init__(self, endpoints: Endpoints | None = None) -> None:
        self.ep = endpoints or Endpoints.load()
        self.http = requests.Session()

    # -- plumbing ----------------------------------------------------------
    def post(self, url: str, body: Any = None, timeout: float = 5.0) -> dict[str, Any]:
        r = self.http.post(url, json=body, timeout=timeout)
        if r.status_code // 100 != 2:
            raise RuntimeError(f"POST {url} -> {r.status_code}: {r.text.strip()}")
        return r.json() if r.content else {}

    def get(self, url: str, timeout: float = 5.0) -> dict[str, Any]:
        r = self.http.get(url, timeout=timeout)
        r.raise_for_status()
        return r.json()

    def configurable(self) -> list[str]:
        """Base URLs of every service that accepts POST /admin/config."""
        return [self.ep.loadgen, self.ep.gateway, self.ep.cache, self.ep.db, *self.ep.apps]

    # -- configuration and state -------------------------------------------
    def push_config(self, cfg: Mapping[str, Any], only: list[str] | None = None) -> None:
        """Send the resolved config to every service (validated server-side)."""
        body = service_config(cfg)
        for base in only or self.configurable():
            self.post(f"{base}/admin/config", body)

    def reset(self, cfg: Mapping[str, Any]) -> None:
        """Return the system to a clean, warm steady state between runs."""
        self.stop_load()
        self.post(f"{self.ep.faultproxy}/admin/reset")
        for base in [self.ep.db, *self.ep.apps, self.ep.cache]:
            self.post(f"{base}/admin/reset")
        hot = int(cfg["keys"]["hot_keys"])
        self.post(f"{self.ep.cache}/admin/prewarm?count={hot}", timeout=30)
        self.wait_quiescent()
        # Only once every queue is idle: mark all replicas healthy and refill
        # retry budgets, then let a couple of health checks pass, so no run
        # starts with a replica already ejected by the previous run's storm.
        self.post(f"{self.ep.gateway}/admin/reset")
        time.sleep(1.2)

    def stop_load(self, timeout_s: float = 30.0) -> None:
        st = self.get(f"{self.ep.loadgen}/status")
        if st.get("state") in (None, "idle", "done"):
            return
        self.post(f"{self.ep.loadgen}/stop")
        self.wait_loadgen_done(timeout_s)

    def wait_loadgen_done(self, timeout_s: float) -> dict[str, Any]:
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            st = self.get(f"{self.ep.loadgen}/status")
            if st.get("state") in ("idle", "done"):
                return st
            time.sleep(0.5)
        raise TimeoutError(f"loadgen did not finish within {timeout_s:.0f}s")

    def wait_quiescent(self, timeout_s: float = 30.0) -> None:
        """Wait until no queue holds work (in-flight jobs from a previous run
        must not leak into the next one)."""
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            busy = 0.0
            for base in [self.ep.db, *self.ep.apps]:
                m = self.get(f"{base}/metrics")["metrics"]
                busy += m.get("queue.len", 0) + m.get("queue.busy", 0)
            if busy == 0:
                return
            time.sleep(0.25)
        raise TimeoutError("system did not become idle between runs")

    # -- faults ------------------------------------------------------------
    def fire(self, ev: Mapping[str, Any], cfg: Mapping[str, Any]) -> None:
        """Execute one scenario event through the fault proxy (or gateway)."""
        fp, kind = self.ep.faultproxy, ev["kind"]
        if kind == "cache_flush":
            self.post(f"{fp}/fault/cache_flush")
        elif kind == "replica_down":
            self.post(f"{fp}/fault", {"target": f"app-{ev['replica']}", "kind": "down",
                                      "duration_s": ev["duration_s"]})
        elif kind == "db_slowdown":
            self.post(f"{fp}/fault/db_slowdown", {"factor": ev["factor"], "duration_s": ev["duration_s"]})
        elif kind == "db_latency":
            self.post(f"{fp}/fault", {"target": "db", "kind": "latency", "latency_ms": ev["latency_ms"],
                                      "jitter_ms": ev.get("jitter_ms", 0), "duration_s": ev["duration_s"]})
        elif kind == "scale_out":
            new = json.loads(json.dumps(cfg))  # deep copy
            new["gateway"]["replicas_active"] = int(ev["replicas"])
            self.push_config(new, only=[self.ep.gateway])
        elif kind == "spike":
            pass  # spikes are part of the load schedule (deterministic arrivals)
        else:
            raise ValueError(f"unknown event kind {kind!r}")

    # -- metrics -----------------------------------------------------------
    def scrape(self) -> dict[str, float]:
        """One flat sample of every service's /metrics ("app-1.queue.len": 3)."""
        row: dict[str, float] = {}
        urls = {"gateway": self.ep.gateway, "cache": self.ep.cache, "db": self.ep.db,
                "faultproxy": self.ep.faultproxy, "loadgen": self.ep.loadgen}
        urls.update(dict(zip(self.ep.app_names(), self.ep.apps)))
        for name, base in urls.items():
            try:
                snap = self.get(f"{base}/metrics", timeout=2)
            except requests.RequestException:
                continue  # a missing sample is better than a crashed run
            if name == "gateway":
                row["ts"] = snap["ts"]
            for k, v in snap["metrics"].items():
                row[f"{name}.{k}"] = v
        return row


class MetricsPoller(threading.Thread):
    """Samples every service's /metrics at a fixed interval in the background."""

    def __init__(self, lab: Lab, interval_s: float = 1.0) -> None:
        super().__init__(daemon=True)
        self.lab, self.interval = Lab(lab.ep), interval_s  # own HTTP session
        self.rows: list[dict[str, float]] = []
        self._halt = threading.Event()

    def run(self) -> None:
        next_t = time.monotonic()
        while not self._halt.is_set():
            row = self.lab.scrape()
            if "ts" in row:
                self.rows.append(row)
            next_t += self.interval
            self._halt.wait(max(0.0, next_t - time.monotonic()))

    def stop(self) -> pd.DataFrame:
        self._halt.set()
        self.join(timeout=5)
        return pd.DataFrame(self.rows)


def load_segments(scenario: Mapping[str, Any], rate: float) -> list[dict[str, float]]:
    """Encode spike events as constant-rate segments of the load schedule."""
    segs = []
    for ev in scenario.get("events", []):
        if ev["kind"] == "spike":
            start = float(ev["at_s"])
            segs.append({"start_s": start, "end_s": start + float(ev["duration_s"]),
                         "rate": rate * float(ev["multiplier"])})
    return segs


def make_run_id(scenario: str, mitigation: str, seed: int) -> str:
    return f"{scenario}__{mitigation}__s{seed}__{time.strftime('%Y%m%d-%H%M%S')}"


def run_scenario(lab: Lab, scenario: Mapping[str, Any], cfg: Mapping[str, Any], *,
                 mitigation: str, seed: int, backend: str,
                 run_id: str | None = None, rate: float | None = None) -> Path:
    """Execute one scenario run end to end and return its results directory."""
    rate = float(rate if rate is not None else base_rate(scenario, cfg))
    run_id = run_id or make_run_id(scenario["name"], mitigation, seed)
    run_dir = RESULTS_DIR / "runs" / run_id
    c = cfg["client"]
    drain = c["max_attempts"] * (c["attempt_timeout_ms"] + cfg["policies"]["backoff"]["cap_ms"]) / 1000 + 5

    log.info("run %s: base rate %.1f req/s, %s s", run_id, rate, scenario["duration_s"])
    lab.push_config(cfg)
    lab.reset(cfg)

    poller = MetricsPoller(lab)
    poller.start()
    time.sleep(1.5)  # a couple of idle samples before load starts

    spec = {"run_id": run_id, "seed": seed, "duration_s": scenario["duration_s"],
            "base_rate": rate, "segments": load_segments(scenario, rate),
            "drain_s": drain, "record": True}
    started = lab.post(f"{lab.ep.loadgen}/run", spec)
    t0 = time.monotonic() + 0.05  # loadgen starts its clock 50 ms after replying

    fired = []
    for ev in sorted(scenario.get("events", []), key=lambda e: float(e["at_s"])):
        wait = t0 + float(ev["at_s"]) - time.monotonic()
        if wait > 0:
            time.sleep(wait)
        lab.fire(ev, cfg)
        fired.append({**ev, "fired_s": round(time.monotonic() - t0, 3)})
        log.info("t=%.1fs fired %s", fired[-1]["fired_s"], ev["kind"])

    lab.wait_loadgen_done(timeout_s=float(scenario["duration_s"]) + drain + 60)
    time.sleep(1.0)
    server = poller.stop()

    run_dir.mkdir(parents=True, exist_ok=True)
    server.to_csv(run_dir / "server.csv", index=False)
    (run_dir / "events.json").write_text(json.dumps(fired, indent=2))
    (run_dir / "config.yaml").write_text(yaml.safe_dump(dict(cfg), sort_keys=False))
    (run_dir / "scenario.yaml").write_text(yaml.safe_dump({**scenario, "base_rate": rate}, sort_keys=False))
    window = trigger_window(scenario)
    (run_dir / "run.json").write_text(json.dumps({
        "run_id": run_id, "source": "real", "backend": backend, "scenario": scenario["name"],
        "mitigation": mitigation, "seed": seed, "base_rate": rate,
        "start_unix": started["start_unix"], "trigger_window": window,
    }, indent=2))
    log.info("run %s saved to %s", run_id, run_dir)
    return run_dir
