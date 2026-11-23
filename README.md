# Metastable Failure Lab

A small, real, multi-service system that **reproduces metastable failures**:
failures that keep going after their trigger is gone. The lab **explains**
them with a seeded simulator and a fluid model, and **measures** which
mitigations actually work and what each one costs.

> A metastable failure: a system at 70% of capacity takes a 10-second
> traffic spike, and when the spike ends, **goodput stays at zero**, even
> though demand is back to 70%. Nothing is broken, but the system is stuck
> in a second stable state that its own retries keep alive.

![Goodput per scenario and mitigation (simulator, 3 seeds)](results/figures/fig4_grid_sim.png)

*Goodput as a share of offered load, per trigger (columns) and mitigation (rows), from the simulator. The top row is the
failure: goodput collapses during the trigger (grey band) and never returns, though demand is back to 70% of capacity.*

<!-- RESULTS:START -->
## Results

**Provenance first:** every trigger-and-recovery result below is from the **simulator** (3 seeds per cell). The
real multi-process system was run for the **capacity ramp only**; the real-system campaigns have not been run
(see [docs/findings.md](docs/findings.md) section 0, including one claim in `guarantees.md` this leaves unverified).

| finding | result |
|---|---|
| Metastable failure reproduces under all 4 triggers | goodput **0%** after the trigger, **3/3 seeds**, every scenario |
| Retry amplification sustains 3 of the 4 failures | removing retries restores 97-100% goodput for spike, replica crash and slow DB, **but not for cache flush** (0%, a different loop) |
| Backoff + jitter alone, and single-flight alone | **no effect** (0% after, 3/3 metastable) |
| Only load shedding and the combination handle all 4 triggers | combination: 100 / 85 / 100 / 100% goodput after; 0/3 metastable |
| Cost of the combination | 0% rejected in normal operation, no measurable latency change; 2-8% rejected over a whole run vs 57-65% unmitigated |
| Scaling out after the collapse | does not help at the real system's 5 replicas; needs >= 8 and plateaus at 67%; never helps the cache flush |
| Simulator vs real system (capacity) | matches below 80% load; the simulator's cliff is **3-6 points of load too late** (real 85-88%, sim 91%) |
| Fluid model vs simulator | agree on the boundary's shape; **disagree on deadline propagation** (the model does not represent it) |

Full tables, caveats and the negative results: [docs/findings.md](docs/findings.md).
<!-- RESULTS:END -->

## Architecture

```mermaid
flowchart LR
    LG["loadgen<br/>open-loop clients"] --> GW["gateway<br/>LB + health checks + retries"]
    GW --> FP["faultproxy<br/>fault injection"]
    FP --> A["app x3 (+2 spare)<br/>4 workers each"]
    A --> C["cache (LRU)"]
    A --> FP2["faultproxy"] --> DB["db<br/>4 slots x 25 ms"]
```

Six Go services talking HTTP/2, each in its own container with CPU and
memory limits: `loadgen`, `gateway`, `app` (×5, 3 active), `cache`, `db`,
`faultproxy`. They are driven by Python tooling for experiments, the
simulator, the model, analysis and the dashboard. Details and design
decisions: [docs/design.md](docs/design.md).

## Quick start

Prerequisites: Docker (with Compose v2) and Python 3.11+. Go 1.24+ is only
needed for the local-process fallback.

```bash
pip install -r requirements.txt

# 1. start the system (10 containers)
python -m experiments.cluster up --rebuild

# 2. reproduce a metastable failure (about 2 minutes per seed)
python -m experiments.run_scenario --scenario spike --seeds 1

# 3. watch it live, trigger faults, and flip mitigations
streamlit run dashboard/streamlit_app.py

# 4. stop
python -m experiments.cluster down
```

No Docker? Build and run the same services as local processes (needs Go):

```bash
python -m experiments.cluster up --backend local --rebuild
python -m experiments.run_scenario --scenario spike --seeds 1 --backend local
python -m experiments.cluster down --backend local
```

## Running the experiments

Every experiment is a YAML file, and every run is saved under `results/runs/`
with its resolved config. Campaigns resume where they stopped.

| Phase | What | Command |
|---|---|---|
| 1 | Capacity ramp (real system) | `python -m experiments.find_capacity` |
| 1 | Steady state at 70% | `python -m experiments.campaign configs/experiments/phase1_steady.yaml` |
| 2 | Four triggers + ablations | `python -m experiments.campaign configs/experiments/phase2_baseline.yaml` |
| 3 | Simulator validation (real grid) | `python -m experiments.campaign configs/experiments/phase3_validation.yaml` |
| 3 | Recovery heatmap (simulator) | `python -m experiments.sweep --mitigation none` |
| 4 | Each mitigation × each scenario | `python -m experiments.campaign configs/experiments/phase4_mitigations.yaml` |
| 5 | Recommended combination + scale-out | `python -m experiments.campaign configs/experiments/phase5_combined.yaml` |
| 5 | Heatmap with the recommended combination | `python -m experiments.sweep --mitigation recommended` |
| — | Any campaign in the simulator | add `--source sim --workers 8` |
| — | Everything, in order | `python -m experiments.run_all` (about 7 h real, or `--sim-only` for about 15 min) |
| — | Figures and tables | `python -m analysis.make_figures` |

Single simulator run: `python -m sim.run --scenario cache_flush --mitigation retry_budget --seed 1`.

## Tests

```bash
python -m pytest                      # Python: metrics, detection, policies, simulator, model, configs
cd services && go test ./...          # Go: work queue limits, breaker, retry budget, single-flight, LRU
```

## Repository layout

```text
configs/        system.yaml (baseline), mitigations/, scenarios/, experiments/, capacity.yaml
services/       Go services: loadgen gateway app cache db faultproxy + internal/ packages
sim/            seeded discrete-event simulator (mirrors the services)
model/          fluid model of retry amplification
experiments/    cluster control, scenario runner, campaigns, capacity ramp, sweeps
analysis/       per-second metrics, metastability detection, statistics, figures
dashboard/      Streamlit live dashboard
tests/          pytest suite (Go tests live next to the Go code)
results/        figures/, summary/ (tables); runs/ and sim/ hold raw data (CSV not versioned)
docs/           design.md, guarantees.md, findings.md
```

## Limitations

Single machine; synthetic capacities; results depend on the parameters in
`configs/system.yaml`; the fluid model is deliberately simple. See
[docs/guarantees.md](docs/guarantees.md) for exactly what the lab does and
does not demonstrate.
