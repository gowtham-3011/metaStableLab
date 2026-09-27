# Metastable Failure Lab

A small, real, multi-service system that **reproduces metastable failures**:
failures that keep going after their trigger is gone. The lab **explains**
them with a seeded simulator and a fluid model, and **measures** which
mitigations actually work and what each one costs.

> A metastable failure: a system at 70% of capacity takes a 10-second
> traffic spike, and when the spike ends, **goodput stays at zero**, even
> though demand is back to 70%. Nothing is broken, but the system is stuck
> in a second stable state that its own retries keep alive.

![Traffic spike on the unmitigated system](results/figures/fig2_timeline_spike.png)

<!-- RESULTS:START -->
*(Results are filled in by the experiments; see [docs/findings.md](docs/findings.md).)*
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
