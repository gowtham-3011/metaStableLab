"""Run a scenario on the real system, for one or more seeds.

Examples::

    python -m experiments.run_scenario --scenario spike
    python -m experiments.run_scenario --scenario cache_flush --mitigation retry_budget --seeds 1 2 3
    python -m experiments.run_scenario --scenario steady --backend local

The cluster must be running (``python -m experiments.cluster up``). Each run
is saved under results/runs/<run_id>/ together with summary.json.
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
from pathlib import Path

from analysis.detect import summarize
from analysis.metrics import load_run
from experiments.lab import load_scenario, resolve_system
from experiments.runner import Lab, run_scenario

log = logging.getLogger("run_scenario")


def run_and_summarize(lab: Lab, scenario: str, mitigation: str, seed: int, backend: str,
                      overrides: list[dict] | None = None, tag: str | None = None) -> Path:
    """Run once, then write summary.json next to the raw data."""
    sc = load_scenario(scenario)
    cfg = resolve_system(None if mitigation == "none" else mitigation, overrides or [], seed=seed)
    run_dir = run_scenario(lab, sc, cfg, mitigation=tag or mitigation, seed=seed, backend=backend)
    summary = summarize(load_run(run_dir))
    (run_dir / "summary.json").write_text(json.dumps(summary.as_dict(), indent=2, default=str))
    log.info("%s | %s | seed %d: pre=%.2f post=%.2f metastable=%s recovery=%s s",
             sc["name"], tag or mitigation, seed, summary.pre_goodput_frac, summary.post_goodput_frac,
             summary.metastable, "censored" if not summary.recovered else f"{summary.recovery_s:.0f}")
    return run_dir


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--scenario", required=True, help="name in configs/scenarios/ or a path")
    ap.add_argument("--mitigation", default="none", help="name in configs/mitigations/ or 'none'")
    ap.add_argument("--seeds", type=int, nargs="+", default=[1, 2, 3])
    ap.add_argument("--backend", choices=["docker", "local"], default="docker",
                    help="recorded in run metadata; start the cluster with experiments.cluster")
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    lab = Lab()
    for seed in args.seeds:
        run_and_summarize(lab, args.scenario, args.mitigation, seed, args.backend)
    return 0


if __name__ == "__main__":
    sys.exit(main())
