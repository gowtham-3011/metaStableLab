"""Run a batch of experiments ("campaign") described in YAML.

A campaign file (configs/experiments/*.yaml) lists scenarios x mitigations
x seeds, plus optional variants (config overrides or scenario patches):

    name: phase4_mitigations
    seeds: [1, 2, 3]
    matrix:
      scenarios: [spike, cache_flush, replica_crash, slow_db]
      mitigations: [none, retry_budget, ...]
    variants:                       # optional extra runs
      - tag: no_retries
        scenarios: [spike]
        overrides: {client: {max_attempts: 1}, gateway: {max_attempts: 1}}
      - tag: spike_m1.5_d5
        scenarios: [spike]
        scenario_patch: {events: [{at_s: 35, kind: spike, multiplier: 1.5, duration_s: 5}]}

Run IDs are deterministic (<campaign>.<scenario>.<tag>.s<seed>), and runs
that already have a summary.json are skipped, so an interrupted campaign
resumes where it stopped. Real runs execute one at a time (they share the
system); simulated runs execute in parallel.

    python -m experiments.campaign configs/experiments/phase4_mitigations.yaml --source real
    python -m experiments.campaign configs/experiments/phase4_mitigations.yaml --source sim --workers 12
"""

from __future__ import annotations

import argparse
import copy
import json
import logging
import sys
import traceback
from concurrent.futures import ProcessPoolExecutor, as_completed
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from analysis.detect import summarize
from analysis.metrics import load_run
from experiments.lab import RESULTS_DIR, base_rate, load_scenario, load_yaml, resolve_system

log = logging.getLogger("campaign")


@dataclass
class RunSpec:
    campaign: str
    scenario: str
    tag: str                 # mitigation name or variant tag (recorded as "mitigation")
    mitigation: str | None   # profile in configs/mitigations/
    seed: int
    overrides: list[dict[str, Any]] = field(default_factory=list)
    scenario_patch: dict[str, Any] = field(default_factory=dict)

    @property
    def run_id(self) -> str:
        return f"{self.campaign}.{self.scenario}.{self.tag}.s{self.seed}"

    def resolve(self) -> tuple[dict[str, Any], dict[str, Any]]:
        cfg = resolve_system(self.mitigation, self.overrides, seed=self.seed)
        sc = copy.deepcopy(load_scenario(self.scenario))
        sc.update(copy.deepcopy(self.scenario_patch))
        return cfg, sc


def expand(campaign: dict[str, Any]) -> list[RunSpec]:
    """Turn a campaign file into a flat list of run specs."""
    name, seeds = campaign["name"], campaign.get("seeds", [1, 2, 3])
    specs: list[RunSpec] = []
    mx = campaign.get("matrix")
    if mx:
        for sc in mx["scenarios"]:
            for mit in mx["mitigations"]:
                for seed in seeds:
                    specs.append(RunSpec(name, sc, mit, None if mit == "none" else mit, seed))
    for v in campaign.get("variants", []):
        for sc in v["scenarios"]:
            for seed in v.get("seeds", seeds):
                specs.append(RunSpec(name, sc, v["tag"], v.get("mitigation"), seed,
                                     overrides=[v["overrides"]] if v.get("overrides") else [],
                                     scenario_patch=v.get("scenario_patch", {})))
    return specs


def run_dir_for(spec: RunSpec, source: str) -> Path:
    return RESULTS_DIR / ("runs" if source == "real" else "sim") / spec.run_id


def execute_sim(spec: RunSpec) -> dict[str, Any]:
    """Simulate one run and summarise it (runs in a worker process)."""
    from sim.run import save, simulate
    cfg, sc = spec.resolve()
    rate = base_rate(sc, cfg)
    out = run_dir_for(spec, "sim")
    save(simulate(cfg, sc, spec.seed, rate), out, cfg, sc, mitigation=spec.tag, seed=spec.seed, rate=rate)
    return write_summary(out)


def execute_real(spec: RunSpec, backend: str) -> dict[str, Any]:
    from experiments.runner import Lab, run_scenario
    cfg, sc = spec.resolve()
    out = run_scenario(Lab(), sc, cfg, mitigation=spec.tag, seed=spec.seed, backend=backend, run_id=spec.run_id)
    return write_summary(out)


def write_summary(run_dir: Path) -> dict[str, Any]:
    s = summarize(load_run(run_dir)).as_dict()
    (run_dir / "summary.json").write_text(json.dumps(s, indent=2, default=str))
    return s


def describe(s: dict[str, Any]) -> str:
    rec = "never" if not s["recovered"] else f"{s['recovery_s']:.0f}s"
    return (f"{s['scenario']:>13} {s['mitigation']:>22} s{s['seed']}: pre={s['pre_goodput_frac']:.2f} "
            f"post={s['post_goodput_frac']:.2f} metastable={s['metastable']!s:5} recovery={rec}")


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("campaign", type=Path)
    ap.add_argument("--source", choices=["real", "sim"], default="real")
    ap.add_argument("--backend", choices=["docker", "local"], default="docker")
    ap.add_argument("--workers", type=int, default=8, help="parallel simulations")
    ap.add_argument("--force", action="store_true", help="re-run even if a summary exists")
    ap.add_argument("--only", nargs="*", default=None, help="restrict to these scenarios")
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")

    specs = expand(load_yaml(args.campaign))
    if args.only:
        specs = [s for s in specs if s.scenario in args.only]
    todo = [s for s in specs if args.force or not (run_dir_for(s, args.source) / "summary.json").exists()]
    log.info("%s: %d runs, %d to do (%s)", args.campaign.name, len(specs), len(todo), args.source)
    failures = 0
    if args.source == "sim":
        with ProcessPoolExecutor(max_workers=args.workers) as ex:
            futs = {ex.submit(execute_sim, s): s for s in todo}
            for f in as_completed(futs):
                try:
                    log.info(describe(f.result()))
                except Exception:  # keep the campaign going; report at the end
                    failures += 1
                    log.error("run %s failed:\n%s", futs[f].run_id, traceback.format_exc())
    else:
        for i, s in enumerate(todo, 1):
            try:
                log.info("[%d/%d] %s", i, len(todo), s.run_id)
                log.info(describe(execute_real(s, args.backend)))
            except Exception:
                failures += 1
                log.error("run %s failed:\n%s", s.run_id, traceback.format_exc())
    log.info("done: %d ok, %d failed", len(todo) - failures, failures)
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
