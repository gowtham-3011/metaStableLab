# Design

This document explains how the lab is built and why: the architecture, the
request path, how capacity is made predictable, how failures are injected
and measured, and the reasoning behind the non-obvious choices. For what the
lab does and does not show, see [guarantees.md](guarantees.md). For the
results, see [findings.md](findings.md).

## 1. Architecture

```mermaid
flowchart LR
    LG["loadgen<br/>open-loop Poisson clients<br/>(retries, budget, breaker)"]
    GW["gateway<br/>round-robin, health checks,<br/>panic mode, retries"]
    FP["faultproxy<br/>latency / drops / down<br/>+ fault control API"]
    A1["app-1"]
    A2["app-2"]
    A3["app-3"]
    A45["app-4, app-5<br/>(spares for scale-out)"]
    C["cache<br/>LRU + flush"]
    DB["db<br/>4 slots, 25 ms,<br/>bounded queue"]
    LG --> GW
    GW -->|":18001-18005"| FP
    FP --> A1 & A2 & A3 & A45
    A1 & A2 & A3 --> C
    A1 & A2 & A3 -->|":18100"| FP
    FP --> DB
```

ASCII version, for terminals:

```text
 loadgen ──> gateway ──> faultproxy ──> app-1..3 ──> cache
 (open        (LB,         (fault          (worker  ──> faultproxy ──> db
  loop)        health,      injection)      pools)                    (4 slots)
               retries)
```

Every arrow is HTTP/2 cleartext (h2c) between separate processes, one
container each under Docker Compose or one OS process each in local mode.
The Python side (experiment runner, simulator, analysis, dashboard) talks to
the services only through their control endpoints: `/admin/config`,
`/admin/reset`, `/metrics`, and the fault proxy's `/fault*` API.

| Service | Role | Key behaviour for this study |
|---|---|---|
| `loadgen` | the user population | Open-loop Poisson arrivals, per-attempt timeout, up to 3 attempts; optional backoff, retry budget, client-side breaker, deadline propagation |
| `gateway` | load balancer | Round-robin over healthy replicas, per-try timeout 300 ms, up to 2 tries; health checks with ejection; Envoy-style panic mode |
| `faultproxy` | fault injection | Proxies every replica and the DB; injects latency, drops, "down"; flushes the cache; slows the DB |
| `app` ×5 | stateless replicas | 4 workers per replica, held for the whole request, including the DB call; FIFO queue of 200 |
| `cache` | LRU | 25k entries; flush and pre-warm endpoints |
| `db` | the bottleneck of last resort | 4 concurrent query slots, 25 ms mean service time, queue of 500 |

## 2. The request path

1. **loadgen** schedules request *i* at time *t_i* (Poisson). At *t_i* it
   sends attempt 1 to the gateway with a 400 ms timeout. It times latency
   from *t_i*, not from when the goroutine happened to run (see §4).
2. **gateway** picks the next healthy replica round-robin and forwards with a
   300 ms per-try timeout. On failure it retries once on a different
   replica. If the client disconnects, the gateway stops (it uses the
   request's context), like Envoy.
3. **faultproxy** forwards to the replica, unless a fault is active.
4. **app** enqueues the request. A worker picks it up and does 35 ms (mean) of
   local work. It then looks the key up in the **cache**; on a miss it
   queries the **db** (through the fault proxy) with a 500 ms timeout,
   writes the value back to the cache, and responds.
5. The worker is released only when the whole request is done.

The baseline is deliberately naive in ways that are common in production:

* **Retries at two layers** (client 3 × gateway 2 = up to 6 app attempts per
  user request).
* **No deadline awareness.** App and DB queues run every job they admitted,
  even when the caller left long ago. The app's DB call has its own fixed
  timeout, detached from the caller.
* **Deep FIFO queues** (200 per replica, 500 at the DB).
* **Health checks share the request queue** (`health_in_queue: true`), so an
  overloaded replica looks dead.

Each of these is a single switch, so the mitigations can be measured one at
a time.

## 3. Making capacity a known number

Capacities are **synthetic**. A server is a pool of *k* workers in front of
a queue, and a job holds a worker for a sampled service time (a sleep):

* DB capacity = slots / service time = 4 / 25 ms = **160 queries/s**.
* App replica capacity = 4 workers / mean hold time. The hold time is
  35 ms of work, plus about 0.6 ms of cache round trip, plus 10% (the miss
  rate) × about 27 ms of DB call, which gives about 38 ms per request, or
  about 105 req/s per replica. Three replicas give **about 314 req/s**
  (the analytical estimate).
* The measured capacity (Phase 1, `configs/capacity.yaml`) is the rate at
  which the saturated app tier actually executes requests. It includes
  overheads the model ignores (proxy hops, HTTP/2 framing).

Why sleep-based work? It makes capacity independent of the host CPU, so a
result on one laptop means the same on another. (Rejected alternative: real
CPU work per request, which is more realistic but ties capacity to the
machine and to whatever else is running.) Docker Compose gives each
container a CPU and memory limit. The limit's job is to keep the synthetic
capacity the binding constraint, not to create one: each limit is
generous, because a tight CPU quota adds CFS-throttling pauses, a
different failure mode.

Service times are exponential (capped at 20× the mean). This matches the
M/M/c assumptions of the fluid model and gives honest tails.

## 4. Load generation: open loop, and why it matters

A **closed-loop** generator (N virtual users, each waiting for its response
before sending the next request) quietly reduces its sending rate when the
system slows down. That relieves the very overload you want to study. It
also under-reports latency, because the requests that would have been sent
during a stall are never sent, so their latency is never measured
(*coordinated omission*). Real users do not coordinate with your servers.

`loadgen` is therefore **open loop**: arrivals are a Poisson process that
never looks at responses. Piecewise-constant rate changes (spikes) are
handled exactly, using memorylessness: when a gap would cross a rate
change, the generator jumps to the change and draws a fresh gap at the new
rate. Latency is measured from each request's **scheduled** time. Arrival
times and keys come from a seeded RNG, so the arrival stream is identical
for a given seed whatever the system does (a test asserts this for the
simulator).

## 5. Fault injection

All faults go through `faultproxy`, which needs no privileges:

| Scenario | Mechanism |
|---|---|
| Traffic spike | The load schedule multiplies the arrival rate (×2 for 10 s) |
| Cache flush | `POST /fault/cache_flush`, which empties the LRU |
| Replica crash | `POST /fault {target: app-1, kind: down, duration_s: 15}`. The proxy refuses the replica's traffic (502), aborts its in-flight requests, and tells the replica to drop its queue (a crash loses in-memory work). When the window ends, traffic flows again and health checks re-admit it (a restart). |
| Slow DB | `POST /fault/db_slowdown {factor: 10, duration_s: 10}`, which multiplies DB service time (compaction, lock contention, noisy neighbour) |

Rejected alternative: `docker kill` plus a restart policy. It needs the
Docker socket (root-equivalent), its timing isn't controllable, and it would
not work in local-process mode.

## 6. Measurement

* The load generator writes one row per **request** and one per **attempt**
  (raw CSVs). Everything headline-level is recomputed offline from those
  rows by tested functions (`analysis/metrics.py`).
* The runner polls every service's `/metrics` once per second. Counters
  become rates and gauges (queue lengths, healthy replicas) are sampled.
* **Goodput** = requests that succeeded **within the 1 s client deadline**.
  A late success counts as throughput but not goodput, so a busy but
  useless system scores zero.
* Latency percentiles are nearest-rank over *successful* requests. Failures
  are reported separately, so a fast rejection can never make latency look
  good.
* Warm-up (the first 15 s) is discarded from every metric.

### Operational definition of "metastable"

Let *B* be the goodput fraction (goodput ÷ offered) averaged over the steady
window after warm-up and before the trigger. A run is **metastable** if,
averaged over the window from 5 s to 35 s after the trigger ends, the
goodput fraction stays below **50% of B**, while offered load in that window
is back at its pre-trigger level. **Recovery time** is the time from the end
of the trigger to the start of the first 5 s window at 90% of *B*. Runs that
never get there are censored ("never") and are never averaged in as if they
had recovered. The constants live in `analysis/detect.py`, with unit tests.

## 7. The mitigations and where they act

| Flag | Where | What it does |
|---|---|---|
| `deadline_propagation` | client → gateway → app → DB | Each hop forwards its remaining budget (`X-Deadline-Budget-Ms`, relative, like gRPC's `grpc-timeout`). Queues drop work whose budget is gone at dequeue, work is checked again before the DB call, and the app's DB call inherits the caller's cancellation. Clients stop retrying after their deadline. |
| `backoff_jitter` | client, gateway | Retry *n* waits `uniform(0, min(1 s, 50 ms × 2^(n-1)))` |
| `retry_budget` | client, gateway | Token bucket: every request deposits 0.1 tokens and every retry costs 1, so retries ≤ 10% of requests + 20 burst |
| `load_shedding` | app, DB | Queue limit 20. CoDel-style sojourn bound: if the queue has not been empty for 200 ms, anything that waited more than 50 ms is dropped. Adaptive LIFO serves the newest request first while congested. |
| `circuit_breaker` | client (whole service), app → DB | Trips at ≥ 50% failures over a 2 s window (≥ 20 samples), fails fast for 2 s, then allows 5 probes |
| `single_flight` | app | Concurrent DB fetches of the same key share one query |

Two design decisions worth calling out:

* **Health checks are exempt from shedding** (`Job.Exempt`). They wait in
  line, so they still measure queueing delay, but they are never
  admission-rejected or CoDel-dropped. Otherwise load shedding would make a
  busy-but-healthy replica look dead and eject it.
* **Panic mode** (`gateway.panic_threshold: 0.5`). With fewer than half the
  replicas passing health checks, the gateway ignores health and uses all
  of them. This is Envoy's default behaviour, and AWS ALB also "fails open".
  Failing closed instead (a Kubernetes Service with no ready endpoints) sheds
  load as a side effect, and the lab measures that as an ablation.

## 8. The simulator

`sim/` is a seeded discrete-event simulator that mirrors the services class
by class (`sim/system.py`). Most importantly, it mirrors the *cancellation
semantics*:

* A caller that gives up aborts its call and every call linked to it.
* The gateway always links its upstream attempts to the client's call.
* The app and DB only look at cancellation and deadlines when deadline
  propagation is on. In the baseline they do the work anyway.

Determinism: events at equal times run in scheduling order (a sequence
number, never object identity). Every random draw comes from a named stream
seeded from `(seed, name)`. A test checks that two runs with the same seed
produce identical DataFrames. The simulator writes the same CSV schema as
the real system, so one analysis code path serves both.

Deliberate differences from the real system: network hops are a constant
0.4 ms each way; there is no Go runtime scheduling, GC or HTTP/2 flow
control; the fault proxy's latency is only modelled on the DB path. The
validation in [findings.md](findings.md) shows where these matter.

## 9. The fluid model

`model/fluid.py` treats the app tier as one queue with capacity μ and limit
*L*. With queue *q*, an attempt waits *q/μ* and succeeds only if it finishes
within the 300 ms per-try timeout. Failed attempts are retried, so the
attempt rate is *a(q) = λ·m(p(q))*, and *m* grows from 1 to *A* (6 in the
baseline) as the success probability *p* falls. With *dq/dt = a(q) − μ*:

* the healthy state (*q ≈ 0*) and the collapsed state (*q = L*) are both
  stable when *λ·A > μ* and *L/μ > τ*;
* the unstable equilibrium *q\** between them is the **tipping backlog**;
* the **critical load** is *λ_c = μ/A*. Below it no trigger can cause a
  metastable failure (17% of capacity in the baseline);
* a spike of magnitude *M* tips the system roughly once it has pushed the
  backlog past *q\**, that is after about *q\*/(Mλ − μ)* seconds. That curve
  is the model's predicted boundary on the heatmap.

Mitigations enter as parameter changes: a retry budget caps *A* at
(1.1)² ≈ 1.21; short queues make *L/μ < τ*, so the collapsed state cannot
exist; deadline propagation makes stale work free, so only full-budget
attempts cost capacity (*A* = 2). Backoff does not change *A* at all, which
the model correctly predicts to be useless on its own.

## 10. Reproducibility

* Every parameter is in YAML: `configs/system.yaml` (baseline),
  `configs/mitigations/*.yaml` (single-flag overlays),
  `configs/scenarios/*.yaml` (triggers), `configs/experiments/*.yaml`
  (campaigns), `configs/capacity.yaml` (measured capacity).
  `experiments/lab.py` deep-merges them and **rejects unknown keys**, so a
  typo cannot silently run the baseline. The Go services decode YAML with
  `KnownFields(true)` and JSON with `DisallowUnknownFields`.
* Each run directory stores its fully resolved `config.yaml` and
  `scenario.yaml` next to the raw data.
* Run IDs are deterministic (`<campaign>.<scenario>.<config>.s<seed>`), so an
  interrupted campaign resumes where it stopped.
* The real system is reproducible *in distribution*, not bit for bit: the
  arrival stream is seeded, but goroutine scheduling and network timing are
  not. That is why every headline number is a mean over seeds with a
  confidence interval. The simulator *is* bit-for-bit reproducible.

## 11. Figures

Charts follow a few fixed rules. There is one y-scale per panel; different
units get separate panels that share the time axis, never a dual axis. The
categorical palette was checked for colour-vision deficiencies (worst
adjacent CVD ΔE 9.1). Offered load is always the neutral grey reference.
Gridlines are hairline and solid, and the trigger window is a neutral band.
Every multi-series panel has a legend, so colour never carries identity
alone.
