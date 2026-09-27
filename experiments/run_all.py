"""Reproduce every result in the lab, in order.

    python -m experiments.run_all                 # everything (about 7 hours on the real system)
    python -m experiments.run_all --sim-only      # simulator + model only (about 15 minutes)
    python -m experiments.run_all --skip-capacity # keep configs/capacity.yaml as is

Steps (each is resumable; completed runs are skipped):
  1. capacity ramp on the real system -> configs/capacity.yaml
  2. capacity ramp in the simulator
  3. simulator campaigns (phases 2, 4, 5 + scale-out) and heatmap sweeps
  4. real-system campaigns (phases 1, 2, 4, 5, 3)
  5. figures and tables
The real system must already be running (python -m experiments.cluster up).
"""

from __future__ import annotations

import argparse
import logging
import sys

from analysis import make_figures
from experiments import campaign, find_capacity, sweep
from experiments.lab import CONFIG_DIR

log = logging.getLogger("run_all")
EXP = CONFIG_DIR / "experiments"
SIM_CAMPAIGNS = ["phase2_baseline", "phase4_mitigations", "phase5_combined", "phase5_scaleout_sim"]
REAL_CAMPAIGNS = ["phase1_steady", "phase2_baseline", "phase4_mitigations", "phase5_combined",
                  "phase3_validation"]
SWEEPS = ["none", "recommended", "retry_budget", "deadline_propagation", "load_shedding"]


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--sim-only", action="store_true")
    ap.add_argument("--skip-capacity", action="store_true")
    ap.add_argument("--backend", choices=["docker", "local"], default="docker")
    ap.add_argument("--workers", type=int, default=8)
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")

    if not args.skip_capacity and not args.sim_only:
        find_capacity.main(["--backend", args.backend])
    find_capacity.main(["--source", "sim"])
    for name in SIM_CAMPAIGNS:
        campaign.main([str(EXP / f"{name}.yaml"), "--source", "sim", "--workers", str(args.workers)])
    for mit in SWEEPS:
        sweep.main(["--mitigation", mit, "--workers", str(args.workers)])
    if not args.sim_only:
        for name in REAL_CAMPAIGNS:
            if name == "phase5_scaleout_sim":
                continue
            campaign.main([str(EXP / f"{name}.yaml"), "--source", "real", "--backend", args.backend])
    make_figures.main([])
    return 0


if __name__ == "__main__":
    sys.exit(main())
