"""Phase 1: measure the system's capacity with a load ramp.

Runs a short steady-load run at each of several offered-load levels
(fractions of the model's capacity estimate), resetting the system between
levels. For each level we record goodput, throughput and latency.

Two numbers come out of it:

  capacity     = the peak rate at which the app tier EXECUTES requests once
                 it is saturated (server-side, from /metrics). This is a
                 property of the servers, not the clients, and every scenario
                 is sized against it ("base_load: 0.7" = 70% of it).
  goodput knee = the highest offered load at which goodput is still >= 98%
                 of offered. It sits below capacity, and it depends on the
                 client's retry policy and on luck, because near capacity the
                 queueing tail crosses the timeouts. It is measured twice:
                 with retries disabled and with the baseline naive retries.

(Rejected alternative: using the goodput knee as "capacity". It moved by
about 10% between repeated runs, because one queueing excursion near the
knee decides the outcome of a 30 s run.)

Why separate runs instead of one continuous ramp? In this system a
continuous ramp is itself a metastability experiment: once one step
overloads the system, it may stay collapsed during all later, lower steps,
and the "capacity" you read off would depend on the ramp's history. Separate
runs from a clean state measure capacity; the continuous ramp is kept as a
figure because it shows exactly that hysteresis.

Writes configs/capacity.yaml (used to size every scenario's base load) and
results/summary/capacity_curve.csv.

    python -m experiments.find_capacity [--backend docker|local] [--source real|sim]
"""

from __future__ import annotations

import argparse
import logging
import sys
import time

import pandas as pd
import yaml

from analysis.metrics import load_run, timeline
from experiments.lab import CONFIG_DIR, RESULTS_DIR, resolve_system
from model.fluid import SystemParams

log = logging.getLogger("find_capacity")

LEVELS = [0.3, 0.5, 0.7, 0.8, 0.85, 0.88, 0.91, 0.94, 0.97, 1.0, 1.05, 1.1]
NO_RETRIES = {"client": {"max_attempts": 1}, "gateway": {"max_attempts": 1}}
RUN_S, WARMUP_S = 40, 10
GOOD_ENOUGH = 0.98


def level_scenario(frac: float, policy: str) -> dict:
    return {"name": f"capacity_{policy}_{int(round(frac * 100)):03d}", "duration_s": RUN_S,
            "warmup_s": WARMUP_S, "base_load": frac, "events": []}


def measure_level(source: str, cfg: dict, frac: float, est: float, seed: int, backend: str,
                  policy: str) -> dict:
    sc = level_scenario(frac, policy)
    rate = frac * est
    if source == "real":
        from experiments.runner import Lab, run_scenario
        run_dir = run_scenario(Lab(), sc, cfg, mitigation=policy, seed=seed, backend=backend, rate=rate,
                               run_id=f"{sc['name']}__s{seed}__{time.strftime('%Y%m%d-%H%M%S')}")
    else:
        from sim.run import save, simulate
        res = simulate(cfg, sc, seed, rate)
        run_dir = save(res, RESULTS_DIR / "sim" / f"{sc['name']}__s{seed}", cfg, sc,
                       mitigation=policy, seed=seed, rate=rate)
    tl = timeline(load_run(run_dir)).loc[WARMUP_S:RUN_S - 1]
    ok = tl["throughput"].sum()
    return {
        "source": source, "policy": policy, "load_frac": frac, "offered_rps": tl["offered"].mean(),
        "throughput_rps": tl["throughput"].mean(), "goodput_rps": tl["goodput"].mean(),
        "goodput_frac": tl["goodput"].sum() / max(1.0, tl["offered"].sum()),
        "p50_ms": tl["p50_ms"].median(), "p99_ms": tl["p99_ms"].median(),
        "executed_rps": tl["app_executed_ps"].median(),
        "amplification": tl["attempts"].sum() / max(1.0, tl["offered"].sum()),
        "ok_requests": ok, "run_dir": str(run_dir),
    }


def saturated_throughput(curve: pd.DataFrame) -> float:
    """Peak server-side execution rate over the levels where the app tier
    was saturated (offered load clearly above what it executed)."""
    sat = curve[curve["offered_rps"] > 1.02 * curve["executed_rps"]]
    if sat.empty:
        raise RuntimeError("no load level saturated the servers; extend LEVELS upwards")
    return float(sat["executed_rps"].max())


def goodput_knee(curve: pd.DataFrame) -> float:
    """Highest offered rate where goodput kept up (>= 98% of offered)."""
    good = curve[curve["goodput_frac"] >= GOOD_ENOUGH]
    if good.empty:
        raise RuntimeError("no load level was served well; is the system healthy?")
    return float(good["offered_rps"].max())


def recompute_rows(source: str) -> list[dict]:
    """Rebuild the curve from saved capacity runs (latest run per level)."""
    import json
    base = RESULTS_DIR / ("runs" if source == "real" else "sim")
    latest = {}
    for d in sorted(base.glob("capacity_*")):
        policy = json.loads((d / "run.json").read_text())["mitigation"]
        if policy in ("no_retries", "baseline"):
            frac = float(d.name.split("__")[0].rsplit("_", 1)[1]) / 100
            latest[(policy, frac)] = d
    rows = []
    for (policy, frac), d in sorted(latest.items()):
        tl = timeline(load_run(d)).loc[WARMUP_S:RUN_S - 1]
        rows.append({
            "source": source, "policy": policy, "load_frac": frac, "offered_rps": tl["offered"].mean(),
            "throughput_rps": tl["throughput"].mean(), "goodput_rps": tl["goodput"].mean(),
            "goodput_frac": tl["goodput"].sum() / max(1.0, tl["offered"].sum()),
            "p50_ms": tl["p50_ms"].median(), "p99_ms": tl["p99_ms"].median(),
            "executed_rps": tl["app_executed_ps"].median(),
            "amplification": tl["attempts"].sum() / max(1.0, tl["offered"].sum()),
            "ok_requests": tl["throughput"].sum(), "run_dir": str(d)})
    return rows


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--backend", choices=["docker", "local"], default="docker")
    ap.add_argument("--source", choices=["real", "sim"], default="real")
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--no-write", action="store_true", help="do not update configs/capacity.yaml")
    ap.add_argument("--recompute", action="store_true",
                    help="rebuild the curve from existing capacity_* runs without running anything")
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")

    base = resolve_system(seed=args.seed)
    est = SystemParams.from_config(base).capacity
    log.info("model capacity estimate: %.1f req/s", est)
    rows = recompute_rows(args.source) if args.recompute else []
    if not args.recompute:
        for policy, cfg in (("no_retries", resolve_system(overrides=[NO_RETRIES], seed=args.seed)),
                            ("baseline", base)):
            for frac in LEVELS:
                rows.append(measure_level(args.source, cfg, frac, est, args.seed, args.backend, policy))
                r = rows[-1]
                log.info("%s load %.2f -> offered %.0f, goodput %.0f (%.1f%%), executed %.0f/s, p99 %.0f ms",
                         policy, frac, r["offered_rps"], r["goodput_rps"], 100 * r["goodput_frac"],
                         r["executed_rps"], r["p99_ms"])
    curve = pd.DataFrame(rows)
    out = RESULTS_DIR / "summary"
    out.mkdir(parents=True, exist_ok=True)
    path = out / f"capacity_curve_{args.source}.csv"
    curve.to_csv(path, index=False)
    cap = saturated_throughput(curve[curve["policy"] == "no_retries"])
    knee_off = goodput_knee(curve[curve["policy"] == "no_retries"])
    knee_naive = goodput_knee(curve[curve["policy"] == "baseline"])
    log.info("capacity (%s): %.1f req/s executed at saturation; goodput knee %.1f (retries off), "
             "%.1f (naive retries); model estimate %.1f", args.source, cap, knee_off, knee_naive, est)
    if args.source == "real" and not args.no_write:
        (CONFIG_DIR / "capacity.yaml").write_text(yaml.safe_dump({
            "capacity_rps": round(cap, 1),
            "goodput_knee_no_retries_rps": round(knee_off, 1),
            "goodput_knee_naive_retries_rps": round(knee_naive, 1),
            "model_estimate_rps": round(float(est), 1),
            "definition": "capacity = peak rate at which the saturated app tier executes requests "
                          f"(server-side); knee = highest offered load with goodput >= {GOOD_ENOUGH:.0%} "
                          f"of offered ({RUN_S}s runs, {WARMUP_S}s warm-up discarded)",
            "measured_with": f"experiments.find_capacity --backend {args.backend}",
            "measured_on": time.strftime("%Y-%m-%d"),
            "curve": str(path.relative_to(RESULTS_DIR.parent)).replace("\\", "/"),
        }, sort_keys=False))
        log.info("wrote configs/capacity.yaml")
    return 0


if __name__ == "__main__":
    sys.exit(main())
