"""Build every figure and summary table from saved results.

    python -m analysis.make_figures            # everything that has data
    python -m analysis.make_figures --only phase4

Inputs are the raw run directories (results/runs, results/sim) and the sweep
CSVs (results/summary). Outputs go to results/figures/*.png and
results/summary/*.csv|*.md. Figures whose inputs are missing are skipped
with a message, so this can run at any point of a campaign.
"""

from __future__ import annotations

import argparse
import json
import logging
import math
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import yaml

from analysis import plots
from analysis.metrics import load_run, timeline
from analysis.report import (LABELS, SCENARIO_ORDER, aggregate, collect, fmt_ci, fmt_recovery, label,
                             markdown_table)
from experiments.lab import CONFIG_DIR, RESULTS_DIR, capacity_rps, load_scenario, resolve_system, trigger_window
from model.fluid import FluidModel, SystemParams

log = logging.getLogger("figures")
FIG = RESULTS_DIR / "figures"
SUM = RESULTS_DIR / "summary"
PHASE4_ROWS = ["none", "deadline_propagation", "backoff_jitter", "retry_budget", "load_shedding",
               "circuit_breaker", "single_flight"]


def runs_for(source: str, campaign: str, scenario: str, tag: str) -> list[Path]:
    base = RESULTS_DIR / ("runs" if source == "real" else "sim")
    return sorted(p for p in base.glob(f"{campaign}.{scenario}.{tag}.s*") if (p / "summary.json").exists())


def timelines(paths: list[Path]) -> list[pd.DataFrame]:
    return [timeline(load_run(p)) for p in paths]


def window_of(scenario: str) -> tuple[float, float] | None:
    return trigger_window(load_scenario(scenario))


# ---------------------------------------------------------------------------
# Phase 1
# ---------------------------------------------------------------------------

def phase1() -> None:
    real = SUM / "capacity_curve_real.csv"
    if not real.exists():
        log.info("skip capacity figure: %s missing", real)
        return
    curves = {"real": pd.read_csv(real)}
    sim = SUM / "capacity_curve_sim.csv"
    if sim.exists():
        curves["sim"] = pd.read_csv(sim)
    cap = yaml.safe_load((CONFIG_DIR / "capacity.yaml").read_text())
    model_cap = SystemParams.from_config(resolve_system()).capacity
    plots.plot_capacity(curves, cap["capacity_rps"], cap.get("goodput_knee_naive_retries_rps"), model_cap,
                        FIG / "fig1_capacity.png")
    steady = runs_for("real", "phase1", "steady", "none")
    if steady:
        plots.plot_timeline(timelines(steady), None, "Steady load at 70% of capacity (no trigger): stable",
                            FIG / "fig1_steady.png", warmup_s=15)
    log.info("phase 1 figures done")


# ---------------------------------------------------------------------------
# Phase 2
# ---------------------------------------------------------------------------

def phase2() -> None:
    for sc in SCENARIO_ORDER:
        paths = runs_for("real", "phase2", sc, "none")
        if not paths:
            log.info("skip phase 2 %s: no runs", sc)
            continue
        plots.plot_timeline(timelines(paths), window_of(sc),
                            f"{label(sc)}, no mitigation: the failure outlives its trigger",
                            FIG / f"fig2_timeline_{sc}.png", warmup_s=15)
        sim = runs_for("sim", "phase2", sc, "none")
        if sim:
            plots.plot_timeline(timelines(sim), window_of(sc), f"{label(sc)}, no mitigation (simulator)",
                                FIG / f"fig2_timeline_{sc}_sim.png", warmup_s=15)
    for source in ("real", "sim"):
        df = collect(source, "phase2.")
        if df.empty:
            continue
        agg = aggregate(df)
        agg.to_csv(SUM / f"phase2_{source}.csv", index=False)
        rows = [r for r in ["none", "no_retries", "shallow_health", "fail_closed"] if r in set(agg["mitigation"])]
        plots.dot_plot(agg, "post_goodput_frac", rows, ordered_scenarios(agg), FIG / f"fig2_ablation_{source}.png",
                       f"Which feedback loop sustains the failure? Remove one at a time ({source})",
                       "goodput after trigger")
        (SUM / f"phase2_{source}.md").write_text(outcome_table(agg), encoding="utf-8")
    log.info("phase 2 figures done")


def ordered_scenarios(agg: pd.DataFrame) -> list[str]:
    return [s for s in SCENARIO_ORDER if s in set(agg["scenario"])]


def outcome_table(agg: pd.DataFrame) -> str:
    return markdown_table(agg, {
        "Scenario": lambda r: label(r["scenario"]),
        "Configuration": lambda r: label(r["mitigation"]),
        "n": lambda r: int(r["n"]),
        "Goodput before": lambda r: fmt_ci(r["pre_goodput_frac_mean"], r["pre_goodput_frac_ci95"]),
        "Goodput during trigger": lambda r: fmt_ci(r["trigger_goodput_frac_mean"], r["trigger_goodput_frac_ci95"]),
        "Goodput after (end+5..35 s)": lambda r: fmt_ci(r["post_goodput_frac_mean"], r["post_goodput_frac_ci95"]),
        "Metastable runs": lambda r: f"{int(r['metastable_runs'])}/{int(r['n'])}",
        "Recovery (median)": fmt_recovery,
        "Attempts/request after": lambda r: fmt_ci(r["post_amplification_mean"], r["post_amplification_ci95"],
                                                   pct=False, digits=1),
    })


# ---------------------------------------------------------------------------
# Phase 3
# ---------------------------------------------------------------------------

def phase3() -> None:
    # the model: drift curves and tipping queue vs load
    cfg = resolve_system()
    model = FluidModel(SystemParams.from_config(cfg))
    mu = model.p.app_capacity
    drift_rows, tipping = [], {}
    qmax = 1.6 * mu * model.p.attempt_timeout_s
    for load in (0.3, 0.7, 0.9):
        tipping[load] = model.tipping_queue(load * mu, mu)
        for q in np.linspace(0, qmax, 241):
            drift_rows.append({"load": load, "queue": q, "drift": model.drift(q, load * mu, mu)})
    q_rows = []
    for name in ("none", "deadline_propagation", "retry_budget"):
        m = FluidModel(SystemParams.from_config(resolve_system(None if name == "none" else name)))
        for load in np.linspace(0.05, 0.98, 94):
            q_rows.append({"policy": name, "load": load, "q_star": m.tipping_queue(load * mu, mu)})
    plots.plot_model(pd.DataFrame(q_rows), pd.DataFrame(drift_rows), FIG / "fig3_model.png",
                     tipping=tipping, xmax=qmax)
    pd.DataFrame(q_rows).to_csv(SUM / "model_tipping_queue.csv", index=False)

    # simulator validation: real vs sim overlay for the baseline spike
    real, sim = runs_for("real", "phase2", "spike", "none"), runs_for("sim", "phase2", "spike", "none")
    if real and sim:
        plots.plot_overlay(timelines(real), timelines(sim), window_of("spike"),
                           "Traffic spike, no mitigation: real system vs simulator", FIG / "fig3_validation_spike.png")
    real, sim = runs_for("real", "phase2", "cache_flush", "none"), runs_for("sim", "phase2", "cache_flush", "none")
    if real and sim:
        plots.plot_overlay(timelines(real), timelines(sim), window_of("cache_flush"),
                           "Cache flush, no mitigation: real system vs simulator", FIG / "fig3_validation_cache.png")
    # scatter over every scenario x mitigation cell that exists in both
    pairs = real_vs_sim_pairs()
    if not pairs.empty:
        pairs.to_csv(SUM / "real_vs_sim.csv", index=False)
        plots.plot_real_vs_sim(pairs, FIG / "fig3_real_vs_sim.png")
    heatmaps("none", "fig3_heatmap_baseline.png", "Recovery map, no mitigation (simulator, 3 seeds per cell)")
    log.info("phase 3 figures done")


def real_vs_sim_pairs() -> pd.DataFrame:
    rows = []
    for campaign in ("phase2.", "phase4.", "phase5."):
        r, s = collect("real", campaign), collect("sim", campaign)
        if r.empty or s.empty:
            continue
        ra, sa = aggregate(r), aggregate(s)
        m = ra.merge(sa, on=["scenario", "mitigation"], suffixes=("_r", "_s"))
        for _, row in m.iterrows():
            rows.append({"scenario": row["scenario"], "mitigation": row["mitigation"],
                         "real_mean": row["post_goodput_frac_mean_r"], "real_ci95": row["post_goodput_frac_ci95_r"],
                         "sim_mean": row["post_goodput_frac_mean_s"], "sim_ci95": row["post_goodput_frac_ci95_s"],
                         "real_metastable": row["metastable_runs_r"] / row["n_r"],
                         "sim_metastable": row["metastable_runs_s"] / row["n_s"]})
    df = pd.DataFrame(rows)
    return df.fillna({"real_ci95": 0.0, "sim_ci95": 0.0})


def heatmaps(tag: str, fig_name: str, title: str, extra: dict[str, str] | None = None) -> None:
    names = {tag: tag, **(extra or {})}
    grids, bounds, points = {}, {}, {}
    for name in names:
        path = SUM / f"heatmap_{name}.csv"
        if not path.exists():
            log.info("skip heatmap %s: %s missing", name, path.name)
            continue
        df = pd.read_csv(path)
        g = (df.groupby(["multiplier", "duration_s"])
               .agg(post_goodput_frac=("post_goodput_frac", "mean"), metastable_runs=("metastable", "sum"),
                    n=("metastable", "size")).reset_index())
        grids[name] = g
        bpath = SUM / f"boundary_{name}.csv"
        if bpath.exists():
            b = pd.read_csv(bpath)
            bounds[name] = b[np.isfinite(b["duration_s"])]
        points[name] = real_grid_points() if name == "none" else pd.DataFrame()
    if grids:
        plots.plot_heatmaps(grids, FIG / fig_name, boundaries=bounds, real_points=points, suptitle=title)


def real_grid_points() -> pd.DataFrame:
    df = collect("real", "phase3.")
    if df.empty:
        return pd.DataFrame()
    rows = []
    for tag, g in df.groupby("mitigation"):
        m, d = tag.split("_")
        rows.append({"multiplier": float(m[1:]), "duration_s": float(d[1:]),
                     "metastable_frac": g["metastable"].mean(), "n": len(g)})
    base = collect("real", "phase2.spike.none")
    if not base.empty:  # the standard spike scenario is also a grid point (2x, 10 s)
        rows.append({"multiplier": 2.0, "duration_s": 10.0, "metastable_frac": base["metastable"].mean(),
                     "n": len(base)})
    return pd.DataFrame(rows)


# ---------------------------------------------------------------------------
# Phases 4 and 5
# ---------------------------------------------------------------------------

def phase4() -> None:
    for source in ("real", "sim"):
        df = pd.concat([collect(source, "phase2."), collect(source, "phase4."), collect(source, "phase5.")],
                       ignore_index=True)
        if df.empty or "phase4" not in " ".join(df["run_id"]):
            log.info("skip phase 4 (%s): no runs", source)
            continue
        df = df[df["mitigation"].isin(PHASE4_ROWS + ["recommended"])]
        agg = aggregate(df)
        agg.to_csv(SUM / f"phase4_{source}.csv", index=False)
        (SUM / f"phase4_{source}.md").write_text(outcome_table(agg), encoding="utf-8")
        (SUM / f"phase4_costs_{source}.md").write_text(cost_table(agg), encoding="utf-8")
        rows = [r for r in PHASE4_ROWS + ["recommended"] if r in set(agg["mitigation"])]
        scen = ordered_scenarios(agg)
        plots.dot_plot(agg, "post_goodput_frac", rows, scen, FIG / f"fig4_goodput_after_{source}.png",
                       f"Goodput after the trigger, by mitigation ({source})", "goodput after trigger",
                       emphasis="recommended")
        plots.dot_plot(agg, "trigger_goodput_frac", rows, scen, FIG / f"fig4_goodput_during_{source}.png",
                       f"Goodput during the trigger, by mitigation ({source})", "goodput during trigger",
                       emphasis="recommended")
        plots.recovery_plot(df, rows, scen, FIG / f"fig4_recovery_{source}.png",
                            f"Recovery time after the trigger ends ({source})")
        plots.dot_plot(agg, "pre_rejected_frac", rows, scen, FIG / f"fig4_cost_rejected_{source}.png",
                       f"Cost in normal operation: legitimate requests rejected before any trigger ({source})",
                       "requests rejected by policy", xlim=(-0.002, max(0.02, float(agg['pre_rejected_frac_mean'].max()) * 1.3)),
                       emphasis="recommended")
        tls, windows = {}, {}
        for sc in scen:
            windows[sc] = window_of(sc)
            for mit in rows:
                camp = "phase2" if mit == "none" else ("phase5" if mit == "recommended" else "phase4")
                paths = runs_for(source, camp, sc, mit)
                if paths:
                    tls[(sc, mit)] = timelines(paths)
        plots.plot_goodput_grid(tls, windows, scen, rows, FIG / f"fig4_grid_{source}.png")
    log.info("phase 4 figures done")


def cost_table(agg: pd.DataFrame) -> str:
    return markdown_table(agg, {
        "Scenario": lambda r: label(r["scenario"]),
        "Mitigation": lambda r: label(r["mitigation"]),
        "Rejected before trigger": lambda r: fmt_ci(r["pre_rejected_frac_mean"], r["pre_rejected_frac_ci95"], digits=2),
        "p50 before trigger (ms)": lambda r: fmt_ci(r["pre_p50_ms_mean"], r["pre_p50_ms_ci95"], pct=False),
        "p99 before trigger (ms)": lambda r: fmt_ci(r["pre_p99_ms_mean"], r["pre_p99_ms_ci95"], pct=False),
        "Rejected overall": lambda r: fmt_ci(r["rejected_frac_mean"], r["rejected_frac_ci95"], digits=1),
    })


def phase5() -> None:
    heatmaps("none", "fig5_heatmaps.png", "Recovery map: no mitigation vs recommended combination (simulator)",
             extra={"recommended": "recommended"})
    for source in ("real", "sim"):
        variants = {}
        for tag in ("none", "scaleout_early", "scaleout_late"):
            camp = "phase2" if tag == "none" else "phase5"
            paths = runs_for(source, camp, "spike", tag)
            if paths:
                variants[tag] = timelines(paths)
        if len(variants) > 1:
            labels = {"none": "No scale-out", "scaleout_early": "Scale 3->5 at t=40 s (early)",
                      "scaleout_late": "Scale 3->5 at t=60 s (late)"}
            LABELS.update(labels)
            plots.plot_scaleout(variants, {k: window_of("spike") for k in variants},
                                {"none": None, "scaleout_early": 40.0, "scaleout_late": 60.0},
                                f"Adding replicas mid-incident, traffic spike ({source})",
                                FIG / f"fig5_scaleout_{source}.png")
        df = pd.concat([collect(source, "phase5."), collect(source, "phase2.")], ignore_index=True)
        if not df.empty:
            df = df[df["mitigation"].isin(["none", "scaleout_early", "scaleout_late", "recommended"])]
            agg = aggregate(df)
            (SUM / f"phase5_{source}.md").write_text(outcome_table(agg), encoding="utf-8")
            agg.to_csv(SUM / f"phase5_{source}.csv", index=False)
    sim = collect("sim", "scaleout.")
    if not sim.empty:
        agg = aggregate(sim)
        agg.to_csv(SUM / "scaleout_sim.csv", index=False)
        (SUM / "scaleout_sim.md").write_text(outcome_table(agg), encoding="utf-8")
    log.info("phase 5 figures done")


STEPS = {"phase1": phase1, "phase2": phase2, "phase3": phase3, "phase4": phase4, "phase5": phase5}


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--only", nargs="*", choices=list(STEPS), default=list(STEPS))
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    FIG.mkdir(parents=True, exist_ok=True)
    SUM.mkdir(parents=True, exist_ok=True)
    for step in args.only:
        STEPS[step]()
    return 0


if __name__ == "__main__":
    sys.exit(main())
