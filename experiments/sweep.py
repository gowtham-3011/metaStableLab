"""Phase 3/5: recovery heatmap over spike magnitude x duration (simulator).

For every (magnitude, duration) cell and every seed, simulate the spike
scenario and record whether the system recovered. Cells run in parallel.
The fluid model's predicted boundary is computed alongside for the overlay.

    python -m experiments.sweep --mitigation none        --seeds 1 2 3
    python -m experiments.sweep --mitigation recommended --seeds 1 2 3

Outputs results/summary/heatmap_<mitigation>.csv (one row per run) and
results/summary/boundary_<mitigation>.csv (model prediction).
"""

from __future__ import annotations

import argparse
import logging
import math
import sys
from concurrent.futures import ProcessPoolExecutor
from typing import Any

import pandas as pd

from analysis.detect import is_metastable, window_fraction
from analysis.metrics import per_second_client
from experiments.lab import RESULTS_DIR, base_rate, capacity_rps, resolve_system
from model.fluid import FluidModel, SystemParams

log = logging.getLogger("sweep")

MULTIPLIERS = [1.2, 1.3, 1.4, 1.5, 1.6, 1.8, 2.0, 2.5, 3.0]
DURATIONS = [0.5, 1, 2, 3, 5, 7, 10, 15, 20]
TRIGGER_AT, WARMUP, OBSERVE = 25.0, 10.0, 45.0


def spike_scenario(mult: float, dur: float, base_load: float) -> dict[str, Any]:
    return {"name": "spike_sweep", "duration_s": TRIGGER_AT + dur + OBSERVE, "warmup_s": WARMUP,
            "base_load": base_load, "events": [{"at_s": TRIGGER_AT, "kind": "spike",
                                                "multiplier": mult, "duration_s": dur}]}


def one_cell(args: tuple[str | None, float, float, int, float, list[dict]]) -> dict[str, Any]:
    """Simulate one (mitigation, magnitude, duration, seed) point."""
    from sim.run import simulate
    mitigation, mult, dur, seed, base_load, overrides = args
    cfg = resolve_system(mitigation, overrides, seed=seed)
    sc = spike_scenario(mult, dur, base_load)
    rate = base_rate(sc, cfg)
    res = simulate(cfg, sc, seed, rate)
    tl = per_second_client(res.requests, res.attempts, cfg["client"]["deadline_ms"], int(sc["duration_s"]))
    end = TRIGGER_AT + dur
    pre = window_fraction(tl, WARMUP, TRIGGER_AT)
    post = window_fraction(tl, end + 5, end + 35)
    return {"mitigation": mitigation or "none", "multiplier": mult, "duration_s": dur, "seed": seed,
            "base_load": base_load, "pre_goodput_frac": pre, "post_goodput_frac": post,
            "metastable": is_metastable(tl, (TRIGGER_AT, end), WARMUP)}


def model_boundary(mitigation: str | None, base_load: float) -> pd.DataFrame:
    """Shortest metastable spike per magnitude according to the fluid model."""
    cfg = resolve_system(mitigation)
    model = FluidModel(SystemParams.from_config(cfg))
    lam = base_load * capacity_rps(cfg)
    rows = []
    for m in MULTIPLIERS:
        d = model.critical_duration(lam, load_mult=m, max_len=max(DURATIONS))
        rows.append({"multiplier": m, "duration_s": d})
    return pd.DataFrame(rows)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--mitigation", default="none")
    ap.add_argument("--seeds", type=int, nargs="+", default=[1, 2, 3])
    ap.add_argument("--base-load", type=float, default=0.7)
    ap.add_argument("--workers", type=int, default=10)
    ap.add_argument("--tag", default=None, help="output name (default: mitigation)")
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    mit = None if args.mitigation == "none" else args.mitigation
    tag = args.tag or args.mitigation
    jobs = [(mit, m, d, s, args.base_load, []) for m in MULTIPLIERS for d in DURATIONS for s in args.seeds]
    log.info("%d simulations (%d cells x %d seeds), %d workers", len(jobs), len(jobs) // len(args.seeds),
             len(args.seeds), args.workers)
    with ProcessPoolExecutor(args.workers) as ex:
        rows = list(ex.map(one_cell, jobs, chunksize=2))
    out = RESULTS_DIR / "summary"
    out.mkdir(parents=True, exist_ok=True)
    df = pd.DataFrame(rows)
    df.to_csv(out / f"heatmap_{tag}.csv", index=False)
    b = model_boundary(mit, args.base_load)
    b.to_csv(out / f"boundary_{tag}.csv", index=False)
    cells = df.groupby(["multiplier", "duration_s"])["metastable"].mean().unstack()
    log.info("metastable share per cell (rows = magnitude):\n%s", cells.round(2).to_string())
    log.info("model boundary:\n%s", b.to_string(index=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
