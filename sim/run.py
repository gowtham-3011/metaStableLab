"""Run a scenario in the simulator.

    python -m sim.run --scenario spike --mitigation none --seed 1

The output directory has the same layout as a real run (requests.csv,
attempts.csv, server.csv, ...), with run.json "source": "sim", so every
analysis and plotting function works on both.
"""

from __future__ import annotations

import argparse
import copy
import json
import math
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Mapping

import pandas as pd
import yaml

from experiments.lab import RESULTS_DIR, base_rate, load_scenario, resolve_system, trigger_window
from experiments.runner import load_segments
from sim.engine import Simulator
from sim.system import Client, System

REQUEST_COLS = ["id", "t_sched_ms", "t_end_ms", "latency_ms", "attempts", "ok", "goodput", "reason", "cold"]
ATTEMPT_COLS = ["id", "attempt", "t_start_ms", "t_end_ms", "status", "reason"]


@dataclass
class SimResult:
    requests: pd.DataFrame
    attempts: pd.DataFrame
    server: pd.DataFrame
    events: list[dict[str, Any]]
    wall_s: float


def simulate(cfg: Mapping[str, Any], scenario: Mapping[str, Any], seed: int,
             rate: float | None = None, drain_s: float | None = None) -> SimResult:
    """Simulate one scenario run. Deterministic for a given (cfg, scenario, seed)."""
    wall = time.perf_counter()
    cfg = copy.deepcopy(dict(cfg))  # scale_out mutates the gateway config
    rate = float(rate if rate is not None else base_rate(scenario, cfg))
    duration = float(scenario["duration_s"])
    if drain_s is None:
        c = cfg["client"]
        drain_s = c["max_attempts"] * (c["attempt_timeout_ms"] + cfg["policies"]["backoff"]["cap_ms"]) / 1000 + 1

    sim = Simulator(seed)
    system = System(sim, cfg)
    client = Client(system, rate, load_segments(scenario, rate), duration)
    rows: list[dict[str, float]] = []
    sim.every(1.0, lambda: rows.append(system.sample()), start=0.0)
    fired = []
    for ev in scenario.get("events", []):
        def fire(ev: Mapping[str, Any] = ev) -> None:
            system.apply_event(dict(ev))
            fired.append({**ev, "fired_s": sim.now})
        sim.at(float(ev["at_s"]), fire)
    client.start()
    sim.run(until=duration + drain_s)

    req = pd.DataFrame(client.requests, columns=["id", "s", "e", "attempts", "ok", "goodput", "reason", "cold"])
    requests = pd.DataFrame({
        "id": req["id"], "t_sched_ms": (req["s"] * 1000).round(3), "t_end_ms": (req["e"] * 1000).round(3),
        "latency_ms": ((req["e"] - req["s"]) * 1000).round(3), "attempts": req["attempts"],
        "ok": req["ok"], "goodput": req["goodput"], "reason": req["reason"], "cold": req["cold"],
    }).sort_values("id", kind="stable").reset_index(drop=True)
    att = pd.DataFrame(client.attempt_rows, columns=["id", "attempt", "s", "e", "status", "reason"])
    attempts = pd.DataFrame({
        "id": att["id"], "attempt": att["attempt"], "t_start_ms": (att["s"] * 1000).round(3),
        "t_end_ms": (att["e"] * 1000).round(3), "status": att["status"], "reason": att["reason"],
    })
    return SimResult(requests, attempts, pd.DataFrame(rows), fired, time.perf_counter() - wall)


def save(result: SimResult, out_dir: Path, cfg: Mapping[str, Any], scenario: Mapping[str, Any], *,
         mitigation: str, seed: int, rate: float) -> Path:
    """Write a simulated run in the same layout as a real one."""
    out_dir.mkdir(parents=True, exist_ok=True)
    result.requests.to_csv(out_dir / "requests.csv", index=False)
    result.attempts.to_csv(out_dir / "attempts.csv", index=False)
    result.server.to_csv(out_dir / "server.csv", index=False)
    (out_dir / "events.json").write_text(json.dumps(result.events, indent=2))
    (out_dir / "config.yaml").write_text(yaml.safe_dump(dict(cfg), sort_keys=False))
    (out_dir / "scenario.yaml").write_text(yaml.safe_dump({**scenario, "base_rate": rate}, sort_keys=False))
    (out_dir / "run.json").write_text(json.dumps({
        "run_id": out_dir.name, "source": "sim", "scenario": scenario["name"], "mitigation": mitigation,
        "seed": seed, "base_rate": rate, "start_unix": 0.0, "trigger_window": trigger_window(scenario),
        "wall_s": round(result.wall_s, 2),
    }, indent=2))
    return out_dir


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--scenario", required=True)
    ap.add_argument("--mitigation", default="none")
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--out", type=Path, default=None, help="output dir (default results/sim/<name>)")
    args = ap.parse_args(argv)

    sc = load_scenario(args.scenario)
    cfg = resolve_system(None if args.mitigation == "none" else args.mitigation, seed=args.seed)
    rate = base_rate(sc, cfg)
    res = simulate(cfg, sc, args.seed, rate)
    out = args.out or RESULTS_DIR / "sim" / f"{sc['name']}__{args.mitigation}__s{args.seed}"
    save(res, out, cfg, sc, mitigation=args.mitigation, seed=args.seed, rate=rate)

    from analysis.detect import summarize
    from analysis.metrics import load_run
    s = summarize(load_run(out))
    rec = "censored" if math.isnan(s.recovery_s) else f"{s.recovery_s:.0f}s"
    print(f"{out.name}: {len(res.requests)} requests in {res.wall_s:.1f}s wall | "
          f"pre={s.pre_goodput_frac:.2f} post={s.post_goodput_frac:.2f} metastable={s.metastable} recovery={rec}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
