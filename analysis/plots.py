"""Figures for the lab (matplotlib, static PNG).

Visual rules (see docs/design.md, "Figures"):
  * one y-scale per panel; different units get their own panel (small
    multiples sharing the time axis), never a dual axis;
  * a fixed categorical order, validated for colour-vision deficiency
    (worst adjacent CVD delta-E 9.1); every panel with two or more series
    has a legend, so colour is never the only identity channel;
  * offered load is always the neutral reference line (secondary ink);
  * hairline, solid, recessive gridlines; the trigger window is a neutral band.
"""

from __future__ import annotations

import math
from pathlib import Path
from typing import Iterable, Sequence

import matplotlib

matplotlib.use("Agg")  # headless: figures are files, never windows
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
from matplotlib.colors import LinearSegmentedColormap  # noqa: E402

from analysis.report import LABELS, MITIGATION_ORDER, SCENARIO_ORDER, label  # noqa: E402

# Validated reference palette (light mode).
SURFACE, INK, INK2, MUTED = "#fcfcfb", "#0b0b0b", "#52514e", "#898781"
GRID, BASELINE, BAND = "#e1e0d9", "#c3c2b7", "#f0efec"
BLUE, ORANGE, AQUA, YELLOW, MAGENTA, GREEN, VIOLET, RED = (
    "#2a78d6", "#eb6834", "#1baf7a", "#eda100", "#e87ba4", "#008300", "#4a3aa7", "#e34948")
SEQ_BLUE = ["#cde2fb", "#b7d3f6", "#9ec5f4", "#86b6ef", "#6da7ec", "#5598e7", "#3987e5",
            "#2a78d6", "#256abf", "#1c5cab", "#184f95", "#104281", "#0d366b"]
SEQ_CMAP = LinearSegmentedColormap.from_list("seq_blue", SEQ_BLUE)


def apply_style() -> None:
    plt.rcParams.update({
        "figure.facecolor": SURFACE, "axes.facecolor": SURFACE, "savefig.facecolor": SURFACE,
        "font.family": "sans-serif",
        "font.sans-serif": ["Segoe UI", "Helvetica Neue", "Arial", "DejaVu Sans"],
        "font.size": 9.5, "axes.titlesize": 10.5, "axes.titleweight": "semibold",
        "axes.titlecolor": INK, "axes.titlelocation": "left", "axes.labelcolor": INK2,
        "axes.edgecolor": BASELINE, "axes.linewidth": 0.8,
        "axes.spines.top": False, "axes.spines.right": False,
        "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.7, "grid.linestyle": "-",
        "axes.axisbelow": True,
        "xtick.color": MUTED, "ytick.color": MUTED, "xtick.labelcolor": INK2, "ytick.labelcolor": INK2,
        "xtick.major.size": 0, "ytick.major.size": 0,
        "lines.linewidth": 2.0, "lines.solid_capstyle": "round", "lines.solid_joinstyle": "round",
        "legend.frameon": False, "legend.fontsize": 8.5, "legend.labelcolor": INK2,
        "figure.dpi": 110, "savefig.dpi": 150, "savefig.bbox": "tight",
    })


apply_style()


def save(fig: plt.Figure, path: Path) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(path)
    plt.close(fig)
    return path


def shade_trigger(ax: plt.Axes, window: tuple[float, float] | None, text: bool = False) -> None:
    """Mark the trigger window with a neutral band (instant triggers get a line)."""
    if not window:
        return
    t0, t1 = window
    if t1 - t0 < 0.5:
        ax.axvline(t0, color=MUTED, lw=1.0, zorder=0)
    else:
        ax.axvspan(t0, t1, color=BAND, lw=0, zorder=0)
    if text:
        ax.annotate("trigger", xy=(t0, 1.0), xycoords=("data", "axes fraction"), xytext=(3, -2),
                    textcoords="offset points", va="top", ha="left", color=MUTED, fontsize=8)


# ----------------------------------------------------------------------------
# Timelines
# ----------------------------------------------------------------------------

def mean_band(tls: Sequence[pd.DataFrame], col: str) -> tuple[pd.Series, pd.Series, pd.Series]:
    """Mean and min/max across runs (seeds) for one per-second column."""
    m = pd.concat([t[col] for t in tls], axis=1)
    return m.mean(axis=1), m.min(axis=1), m.max(axis=1)


def plot_timeline(tls: Sequence[pd.DataFrame], window: tuple[float, float] | None, title: str,
                  path: Path, warmup_s: float | None = None) -> Path:
    """Five stacked panels sharing the time axis: load/goodput/attempts,
    latency, queues, cache hit rate, healthy replicas. Mean across seeds with
    a min-max band where it helps."""
    fig, axes = plt.subplots(5, 1, figsize=(8.6, 9.6), sharex=True,
                             gridspec_kw={"height_ratios": [2.2, 1.4, 1.4, 1.0, 1.0], "hspace": 0.32})
    t = tls[0].index
    n = len(tls)

    ax = axes[0]
    for col, color, name, lw in (("offered", INK2, "offered load (new requests)", 1.4),
                                 ("attempts", ORANGE, "attempts sent (incl. retries)", 1.6),
                                 ("goodput", BLUE, "goodput (success within deadline)", 2.0)):
        mean, lo, hi = mean_band(tls, col)
        ax.plot(t, mean, color=color, lw=lw, label=name)
        if n > 1 and col != "offered":
            ax.fill_between(t, lo, hi, color=color, alpha=0.10, lw=0)
    ax.set_ylabel("requests / s")
    ax.set_title(title)
    ax.legend(loc="upper right", ncol=1)

    ax = axes[1]
    for col, color, name in (("p50_ms", AQUA, "p50"), ("p99_ms", VIOLET, "p99")):
        mean, _, _ = mean_band(tls, col)
        ax.plot(t, mean, color=color, label=f"{name} of successful requests")
    ax.set_yscale("log")
    ax.set_ylabel("latency (ms)")
    ax.legend(loc="upper right")

    ax = axes[2]
    for col, color, name in (("app_queue", MAGENTA, "app queues (sum)"), ("db_queue", GREEN, "DB queue")):
        mean, _, _ = mean_band(tls, col)
        ax.plot(t, mean, color=color, label=name)
    ax.set_ylabel("queued requests")
    ax.legend(loc="upper right")

    ax = axes[3]
    mean, _, _ = mean_band(tls, "cache_hit_rate")
    ax.plot(t, mean, color=BLUE)
    ax.set_ylim(-0.02, 1.05)
    ax.set_ylabel("cache hit rate")

    ax = axes[4]
    mean, _, _ = mean_band(tls, "healthy_replicas")
    act, _, _ = mean_band(tls, "active_replicas")
    ax.step(t, act, where="post", color=INK2, lw=1.2, label="replicas in pool")
    ax.step(t, mean, where="post", color=ORANGE, label="passing health checks")
    ax.set_ylim(-0.2, max(3.2, float(act.max()) + 0.4))
    ax.set_ylabel("replicas")
    ax.set_xlabel("time since start of run (s)")
    ax.legend(loc="lower right")

    for i, a in enumerate(axes):
        shade_trigger(a, window, text=(i == 0))
        if warmup_s:
            a.axvspan(t.min(), warmup_s, color=SURFACE, alpha=0.6, lw=0, zorder=3)
    if warmup_s:
        axes[0].annotate("warm-up (discarded)", xy=(warmup_s / 2, 1.0), xycoords=("data", "axes fraction"),
                         xytext=(0, -2), textcoords="offset points", ha="center", va="top",
                         color=MUTED, fontsize=8, zorder=4)
    axes[-1].set_xlim(t.min(), t.max())
    if n > 1:
        fig.text(0.99, 0.005, f"mean of {n} seeds; shaded bands show min-max across seeds",
                 ha="right", va="bottom", color=MUTED, fontsize=7.5)
    return save(fig, path)


def plot_goodput_grid(tls: dict[tuple[str, str], list[pd.DataFrame]], windows: dict[str, tuple[float, float]],
                      scenarios: Sequence[str], mitigations: Sequence[str], path: Path) -> Path:
    """Small multiples: goodput fraction over time, rows = mitigations,
    columns = scenarios. The 'where does it recover' overview."""
    fig, axes = plt.subplots(len(mitigations), len(scenarios), figsize=(2.3 * len(scenarios) + 1.2,
                             1.05 * len(mitigations) + 0.9), sharex=True, sharey=True, squeeze=False)
    for r, mit in enumerate(mitigations):
        for c, sc in enumerate(scenarios):
            ax = axes[r][c]
            runs = tls.get((sc, mit), [])
            if runs:
                frac = [t["goodput"].rolling(3, min_periods=1).sum() /
                        t["offered"].rolling(3, min_periods=1).sum().replace(0, np.nan) for t in runs]
                m = pd.concat(frac, axis=1)
                color = INK2 if mit == "none" else BLUE
                ax.fill_between(m.index, m.min(axis=1), m.max(axis=1), color=color, alpha=0.12, lw=0)
                ax.plot(m.index, m.mean(axis=1), color=color, lw=1.4)
            shade_trigger(ax, windows.get(sc))
            ax.set_ylim(-0.05, 1.1)
            ax.set_yticks([0, 0.5, 1])
            ax.set_yticklabels(["0", "50%", "100%"])
            ax.tick_params(labelsize=7.5)
            ax.grid(True, axis="y")
            ax.grid(False, axis="x")
            if r == 0:
                ax.set_title(label(sc), fontsize=9.5)
            if c == 0:
                ax.set_ylabel(label(mit), rotation=0, ha="right", va="center", fontsize=8.5, color=INK2)
    for ax in axes[-1]:
        ax.set_xlabel("time (s)", fontsize=8)
    fig.suptitle("Goodput as a share of offered load, per scenario and mitigation", x=0.01, ha="left",
                 fontsize=11, fontweight="semibold", color=INK)
    fig.text(0.99, 0.003, "3-s rolling; line = mean over seeds, band = min-max; grey band = trigger window",
             ha="right", va="bottom", color=MUTED, fontsize=7.5)
    fig.tight_layout(rect=(0, 0.015, 1, 0.97))
    return save(fig, path)


# ----------------------------------------------------------------------------
# Comparison dot plots
# ----------------------------------------------------------------------------

def dot_plot(agg: pd.DataFrame, metric: str, rows: Sequence[str], scenarios: Sequence[str], path: Path,
             title: str, xlabel: str, xlim: tuple[float, float] = (-0.03, 1.05), pct: bool = True,
             emphasis: str | None = None, row_col: str = "mitigation") -> Path:
    """Mean with 95% CI per (row, scenario); one panel per scenario."""
    fig, axes = plt.subplots(1, len(scenarios), figsize=(2.55 * len(scenarios) + 1.8, 0.42 * len(rows) + 1.3),
                             sharey=True, squeeze=False)
    y = np.arange(len(rows))[::-1]
    for c, sc in enumerate(scenarios):
        ax = axes[0][c]
        sub = agg[agg["scenario"] == sc].set_index(row_col)
        for yi, key in zip(y, rows):
            if key not in sub.index:
                continue
            mean, half = sub.loc[key, f"{metric}_mean"], sub.loc[key, f"{metric}_ci95"]
            color = INK2 if key == "none" else (ORANGE if key == emphasis else BLUE)
            if not math.isnan(half):
                ax.plot([max(xlim[0], mean - half), min(xlim[1], mean + half)], [yi, yi], color=color,
                        lw=1.2, alpha=0.6, solid_capstyle="butt")
            ax.plot([mean], [yi], "o", ms=7.5, color=color, mec=SURFACE, mew=2)
        ax.set_xlim(*xlim)
        ax.set_title(label(sc))
        ax.grid(True, axis="x")
        ax.grid(False, axis="y")
        if pct:
            ax.xaxis.set_major_formatter(matplotlib.ticker.PercentFormatter(1.0, decimals=0))
        ax.set_xlabel(xlabel, fontsize=8.5)
    axes[0][0].set_yticks(y)
    axes[0][0].set_yticklabels([label(r) for r in rows])
    fig.suptitle(title, x=0.01, ha="left", fontsize=11, fontweight="semibold", color=INK)
    fig.text(0.99, 0.003, "dot = mean over seeds; bar = 95% confidence interval (Student t)",
             ha="right", va="bottom", color=MUTED, fontsize=7.5)
    fig.tight_layout(rect=(0, 0.03, 1, 0.94))
    return save(fig, path)


def recovery_plot(df: pd.DataFrame, rows: Sequence[str], scenarios: Sequence[str], path: Path,
                  title: str, observe_s: float = 60.0, row_col: str = "mitigation") -> Path:
    """Recovery time of every individual run; runs that never recovered are
    drawn as hollow markers past the observation limit (censored)."""
    fig, axes = plt.subplots(1, len(scenarios), figsize=(2.55 * len(scenarios) + 1.8, 0.42 * len(rows) + 1.3),
                             sharey=True, squeeze=False)
    y = np.arange(len(rows))[::-1]
    cap = observe_s + 8
    for c, sc in enumerate(scenarios):
        ax = axes[0][c]
        sub = df[df["scenario"] == sc]
        for yi, key in zip(y, rows):
            runs = sub[sub[row_col] == key]
            if runs.empty:
                continue
            k = len(runs)
            offs = np.linspace(-0.14, 0.14, k) if k > 1 else [0.0]
            color = INK2 if key == "none" else BLUE
            for off, (_, r) in zip(offs, runs.iterrows()):
                if r["recovered"]:
                    ax.plot([r["recovery_s"]], [yi + off], "o", ms=6, color=color, mec=SURFACE, mew=1.5)
                else:
                    ax.plot([cap], [yi + off], "o", ms=6, mfc=SURFACE, mec=RED, mew=1.5)
        ax.axvline(observe_s, color=BASELINE, lw=0.8)
        ax.set_xlim(-2, cap + 4)
        ax.set_xticks([0, 20, 40, 60, cap])
        ax.set_xticklabels(["0", "20", "40", "60", "never"])
        ax.set_title(label(sc))
        ax.grid(True, axis="x")
        ax.grid(False, axis="y")
        ax.set_xlabel("seconds after trigger ends", fontsize=8.5)
    axes[0][0].set_yticks(y)
    axes[0][0].set_yticklabels([label(r) for r in rows])
    fig.suptitle(title, x=0.01, ha="left", fontsize=11, fontweight="semibold", color=INK)
    fig.text(0.99, 0.003, "one dot per run (seed); hollow red = did not recover within the run (censored)",
             ha="right", va="bottom", color=MUTED, fontsize=7.5)
    fig.tight_layout(rect=(0, 0.03, 1, 0.94))
    return save(fig, path)


# ----------------------------------------------------------------------------
# Capacity, model and heatmaps
# ----------------------------------------------------------------------------

def plot_capacity(curves: dict[str, pd.DataFrame], capacity: float | None, usable: float | None,
                  model_cap: float, path: Path) -> Path:
    """Goodput and p99 vs offered load, with retries off (server capacity)
    and with naive retries (usable capacity). Colour = retry policy; the
    real system has markers, the simulator a thin line without."""
    fig, (a1, a2) = plt.subplots(1, 2, figsize=(10.5, 4.1))
    policy_color = {"no_retries": BLUE, "baseline": ORANGE}
    policy_name = {"no_retries": "retries off", "baseline": "naive retries"}
    top = max(float(c["offered_rps"].max()) for c in curves.values()) * 1.04
    a1.plot([0, top], [0, top], color=BASELINE, lw=1.0, label="goodput = offered")
    for source, c in curves.items():
        for policy, g in c.groupby("policy", sort=False):
            g = g.sort_values("offered_rps")
            kw = dict(color=policy_color.get(policy, INK2))
            if source == "real":
                kw.update(marker="o", ms=5, mec=SURFACE, mew=1.5, lw=2.0)
            else:
                kw.update(lw=1.1, alpha=0.9)
            name = f"{'real' if source == 'real' else 'sim'}, {policy_name.get(policy, policy)}"
            a1.plot(g["offered_rps"], g["goodput_rps"], label=name, **kw)
            if source == "real":
                a2.plot(g["offered_rps"], g["p99_ms"], label=name, **kw)
    marks = [(capacity, "server capacity", INK2), (usable, "usable with naive retries", ORANGE)]
    for ax in (a1, a2):
        for x, text, color in marks:
            if x:
                ax.axvline(x, color=color, lw=1.0)
        ax.set_xlabel("offered load (new requests / s)")
        ax.set_xlim(0, top)
    for i, (x, text, color) in enumerate(marks):
        if x:
            a1.annotate(f"{text}: {x:.0f}/s", xy=(x, 0.02 + 0.08 * i), xycoords=("data", "axes fraction"),
                        xytext=(-4, 0), textcoords="offset points", ha="right", va="bottom", color=INK2,
                        fontsize=8)
    a1.annotate(f"model estimate {model_cap:.0f}/s", xy=(0.02, 0.98), xycoords="axes fraction", ha="left",
                va="top", color=MUTED, fontsize=8)
    a1.set_ylabel("goodput (requests / s)")
    a1.set_title("Goodput vs offered load")
    a1.legend(loc="upper left", bbox_to_anchor=(0.0, 0.93))
    a2.set_yscale("log")
    a2.set_ylabel("p99 latency of successes (ms)")
    a2.set_title("Tail latency vs offered load (real system)")
    a2.legend(loc="upper left")
    fig.tight_layout()
    return save(fig, path)


def plot_model(model_rows: pd.DataFrame, drift: pd.DataFrame, path: Path,
               tipping: dict[float, float] | None = None, xmax: float | None = None) -> Path:
    """(a) dq/dt vs q at three loads (bistability); (b) tipping queue vs load."""
    fig, (a1, a2) = plt.subplots(1, 2, figsize=(10.5, 4.0))
    for (load, g), color in zip(drift.groupby("load"), (AQUA, BLUE, VIOLET)):
        a1.plot(g["queue"], g["drift"], color=color, label=f"load {load:.0%} of capacity")
        if tipping and np.isfinite(tipping.get(load, np.inf)):
            a1.plot([tipping[load]], [0], "o", ms=7, color=color, mec=SURFACE, mew=2, zorder=5)
    a1.axhline(0, color=INK2, lw=0.9)
    if xmax:
        a1.set_xlim(0, xmax)
    a1.annotate("drains back to healthy", xy=(0.03, 0.30), xycoords="axes fraction", color=MUTED, fontsize=8)
    a1.annotate("grows to the collapsed state", xy=(0.97, 0.92), xycoords="axes fraction", ha="right",
                va="top", color=MUTED, fontsize=8)
    a1.set_xlabel("queued attempts at the app tier, q")
    a1.set_ylabel("dq/dt (attempts / s)")
    a1.set_title("Queue drift; dots mark the tipping backlog q*")
    a1.legend(loc="center right")
    for (name, g), color in zip(model_rows.groupby("policy", sort=False), (INK2, BLUE, AQUA)):
        finite = g[np.isfinite(g["q_star"])]
        if finite.empty:
            continue
        a2.plot(finite["load"], finite["q_star"], color=color, label=label(name))
        x0, y0 = float(finite["load"].iloc[0]), float(finite["q_star"].iloc[0])
        a2.plot([x0], [y0], "o", ms=6, color=color, mec=SURFACE, mew=1.5)
        a2.annotate(f"starts at {x0:.0%}", xy=(x0, y0), xytext=(4, 6), textcoords="offset points",
                    color=INK2, fontsize=8)
    a2.set_xlabel("offered load (fraction of capacity)")
    a2.set_ylabel("tipping backlog q* (attempts)")
    a2.set_title("No collapsed state exists left of each curve's start")
    a2.xaxis.set_major_formatter(matplotlib.ticker.PercentFormatter(1.0, decimals=0))
    a2.set_xlim(0, 1.0)
    a2.legend(loc="lower left")
    fig.tight_layout()
    return save(fig, path)


def plot_heatmaps(grids: dict[str, pd.DataFrame], path: Path, boundaries: dict[str, pd.DataFrame] | None = None,
                  real_points: dict[str, pd.DataFrame] | None = None, suptitle: str = "") -> Path:
    """Post-trigger goodput over (spike magnitude x duration), one panel per policy.

    grids[name] has columns multiplier, duration_s, post_goodput_frac (mean).
    """
    names = list(grids)
    fig, axes = plt.subplots(1, len(names), figsize=(5.0 * len(names) + 0.8, 4.3), squeeze=False)
    im = None
    for ax, name in zip(axes[0], names):
        g = grids[name].pivot_table(index="duration_s", columns="multiplier", values="post_goodput_frac")
        mults, durs = list(g.columns), list(g.index)
        im = ax.imshow(g.values, origin="lower", aspect="auto", cmap=SEQ_CMAP, vmin=0, vmax=1,
                       extent=(-0.5, len(mults) - 0.5, -0.5, len(durs) - 0.5), interpolation="nearest")
        # thin surface-coloured lines between cells (the "surface gap")
        for i in range(1, len(mults)):
            ax.axvline(i - 0.5, color=SURFACE, lw=1.5)
        for j in range(1, len(durs)):
            ax.axhline(j - 0.5, color=SURFACE, lw=1.5)
        meta = grids[name]
        if "metastable_runs" in meta:
            flag = meta.pivot_table(index="duration_s", columns="multiplier", values="metastable_runs")
            n = meta.pivot_table(index="duration_s", columns="multiplier", values="n")
            for i, m in enumerate(mults):
                for j, d in enumerate(durs):
                    k, total = flag.loc[d, m], n.loc[d, m]
                    if total and k > 0:
                        ink = SURFACE if g.loc[d, m] > 0.55 else INK
                        ax.text(i, j, f"{int(k)}/{int(total)}", ha="center", va="center", fontsize=7, color=ink)
        if boundaries and name in boundaries:
            b = boundaries[name]
            xs = [mults.index(m) for m in b["multiplier"] if m in mults]
            ys = [np.interp(d, durs, range(len(durs))) for d, m in zip(b["duration_s"], b["multiplier"])
                  if m in mults]
            ax.plot(xs, ys, color=ORANGE, lw=2, ls=(0, (5, 3)), label="fluid model boundary")
        if real_points and name in real_points and len(real_points[name]):
            rp = real_points[name]
            for _, r in rp.iterrows():
                if r["multiplier"] in mults and r["duration_s"] in durs:
                    x, yv = mults.index(r["multiplier"]), durs.index(r["duration_s"])
                    marker = "X" if r["metastable_frac"] >= 0.5 else "o"
                    ax.plot([x], [yv], marker, ms=9, color=ORANGE, mec=SURFACE, mew=1.8)
            ax.plot([], [], "o", color=ORANGE, mec=SURFACE, label="real system: recovered")
            ax.plot([], [], "X", color=ORANGE, mec=SURFACE, label="real system: metastable")
        ax.set_xticks(range(len(mults)))
        ax.set_xticklabels([f"{m:g}x" for m in mults])
        ax.set_yticks(range(len(durs)))
        ax.set_yticklabels([f"{d:g}" for d in durs])
        ax.set_xlabel("spike magnitude (x base load)")
        ax.set_ylabel("spike duration (s)")
        ax.set_title(label(name))
        ax.grid(False)
        if (boundaries and name in boundaries) or (real_points and name in real_points):
            ax.legend(loc="upper left", fontsize=7.5, facecolor=SURFACE, framealpha=0.9, frameon=True,
                      edgecolor=GRID)
    cb = fig.colorbar(im, ax=axes[0].tolist(), fraction=0.025, pad=0.02)
    cb.set_label("goodput after the trigger (share of offered)", color=INK2)
    cb.outline.set_visible(False)
    cb.ax.yaxis.set_major_formatter(matplotlib.ticker.PercentFormatter(1.0, decimals=0))
    if suptitle:
        fig.suptitle(suptitle, x=0.01, ha="left", fontsize=11, fontweight="semibold", color=INK)
    fig.text(0.01, 0.005, "cell colour = mean goodput share in [end+5 s, end+35 s]; "
             "k/n = runs (seeds) that met the metastable definition", ha="left", va="bottom",
             color=MUTED, fontsize=7.5)
    return save(fig, path)


def plot_real_vs_sim(pairs: pd.DataFrame, path: Path) -> Path:
    """Scatter of per-cell post-trigger goodput: simulator (x) vs real (y)."""
    fig, ax = plt.subplots(figsize=(5.2, 4.8))
    ax.plot([0, 1], [0, 1], color=BASELINE, lw=1.0)
    markers = {"spike": "o", "cache_flush": "s", "replica_crash": "D", "slow_db": "^"}
    for sc, g in pairs.groupby("scenario", sort=False):
        ax.errorbar(g["sim_mean"], g["real_mean"], xerr=g["sim_ci95"], yerr=g["real_ci95"], fmt=markers.get(sc, "o"),
                    ms=6.5, color=BLUE, mec=SURFACE, mew=1.2, ecolor=BLUE, elinewidth=0.8, alpha=0.9,
                    label=label(sc))
    ax.set_xlim(-0.05, 1.05)
    ax.set_ylim(-0.05, 1.05)
    ax.set_xlabel("simulator: goodput after trigger")
    ax.set_ylabel("real system: goodput after trigger")
    ax.xaxis.set_major_formatter(matplotlib.ticker.PercentFormatter(1.0, decimals=0))
    ax.yaxis.set_major_formatter(matplotlib.ticker.PercentFormatter(1.0, decimals=0))
    ax.set_title("Simulator vs real system, every scenario x mitigation")
    ax.legend(loc="lower right", title="scenario (shape)", title_fontsize=8)
    fig.tight_layout()
    return save(fig, path)


def plot_overlay(real: Sequence[pd.DataFrame], sim: Sequence[pd.DataFrame], window: tuple[float, float] | None,
                 title: str, path: Path) -> Path:
    """Real vs simulated timelines (mean + min-max band) for one scenario."""
    fig, axes = plt.subplots(3, 1, figsize=(8.6, 6.6), sharex=True,
                             gridspec_kw={"height_ratios": [1.6, 1.3, 1.1], "hspace": 0.3})
    specs = (("goodput", "goodput (requests / s)", False), ("attempts", "attempts sent / s", False),
             ("app_queue", "app queues (sum)", False))
    for ax, (col, ylab, _log) in zip(axes, specs):
        for runs, color, name in ((real, BLUE, "real system"), (sim, ORANGE, "simulator")):
            if not runs:
                continue
            mean, lo, hi = mean_band(runs, col)
            ax.plot(mean.index, mean, color=color, label=f"{name} (n={len(runs)})")
            if len(runs) > 1:
                ax.fill_between(mean.index, lo, hi, color=color, alpha=0.10, lw=0)
        shade_trigger(ax, window, text=(ax is axes[0]))
        ax.set_ylabel(ylab)
    axes[0].set_title(title)
    axes[0].legend(loc="upper right")
    axes[-1].set_xlabel("time since start of run (s)")
    return save(fig, path)


def plot_scaleout(tls: dict[str, list[pd.DataFrame]], windows: dict[str, tuple[float, float]],
                  scale_at: dict[str, float | None], title: str, path: Path) -> Path:
    """Goodput and replicas over time for each scale-out variant."""
    variants = list(tls)
    fig, axes = plt.subplots(2, len(variants), figsize=(3.2 * len(variants) + 1, 4.8), sharex=True,
                             sharey="row", squeeze=False, gridspec_kw={"height_ratios": [1.8, 1.0]})
    for c, v in enumerate(variants):
        runs = tls[v]
        if not runs:
            continue
        a1, a2 = axes[0][c], axes[1][c]
        for col, color, name in (("offered", INK2, "offered"), ("goodput", BLUE, "goodput")):
            mean, lo, hi = mean_band(runs, col)
            a1.plot(mean.index, mean, color=color, lw=1.4 if col == "offered" else 2.0, label=name)
            if col == "goodput" and len(runs) > 1:
                a1.fill_between(mean.index, lo, hi, color=color, alpha=0.1, lw=0)
        act, _, _ = mean_band(runs, "active_replicas")
        hl, _, _ = mean_band(runs, "healthy_replicas")
        a2.step(act.index, act, where="post", color=INK2, lw=1.2, label="in pool")
        a2.step(hl.index, hl, where="post", color=ORANGE, label="passing health checks")
        for a in (a1, a2):
            shade_trigger(a, windows.get(v))
            if scale_at.get(v) is not None:
                a.axvline(scale_at[v], color=VIOLET, lw=1.2)
        a1.set_title(label(v) if v in LABELS else v, fontsize=9.5)
        a2.set_xlabel("time (s)")
    axes[0][0].set_ylabel("requests / s")
    axes[1][0].set_ylabel("replicas")
    axes[0][0].legend(loc="upper left", fontsize=7.5)
    axes[1][0].legend(loc="lower left", fontsize=7.5)
    fig.suptitle(title, x=0.01, ha="left", fontsize=11, fontweight="semibold", color=INK)
    fig.text(0.99, 0.003, "violet line = extra replicas added; grey band = trigger", ha="right", va="bottom",
             color=MUTED, fontsize=7.5)
    fig.tight_layout(rect=(0, 0.02, 1, 0.95))
    return save(fig, path)


def ordered(values: Iterable[str], order: Sequence[str]) -> list[str]:
    vals = list(dict.fromkeys(values))
    return sorted(vals, key=lambda v: order.index(v) if v in order else len(order))


__all__ = ["plot_timeline", "plot_goodput_grid", "dot_plot", "recovery_plot", "plot_capacity", "plot_model",
           "plot_heatmaps", "plot_real_vs_sim", "plot_overlay", "plot_scaleout", "ordered",
           "MITIGATION_ORDER", "SCENARIO_ORDER"]
