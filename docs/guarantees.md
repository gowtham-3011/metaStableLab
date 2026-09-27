# What this lab demonstrates, and what it does not

A lab result is only useful if you know what it can support. This page is
the fine print.

## What it demonstrates

1. **Metastable failures are real and reproducible in a small system.** With
   a common, naive configuration (two layers of retries, deep FIFO queues,
   no deadline awareness, health checks that queue behind requests), each
   of four ordinary triggers leaves the system with near-zero goodput after
   the trigger is gone and demand is back below capacity. This happens on
   the real multi-process system, on every seed.

2. **Which feedback loop sustains each failure.** Removing one mechanism at
   a time (ablation) shows which loop keeps the system down, rather than
   inferring it from a timeline.

3. **The failure has a predictable boundary.** A simple fluid model predicts
   the critical load below which no metastable state exists, and the size of
   trigger needed to tip the system. A seeded discrete-event simulator
   reproduces the real system's timelines and maps the boundary densely.
   Both are checked against the real system. Where they disagree, the
   disagreement is reported.

4. **What each mitigation buys and costs**, measured the same way on every
   scenario: goodput during the trigger, recovery time, requests rejected
   in normal operation, and added latency. The measurements use open-loop
   load, fixed seeds, confidence intervals over repeated runs, and no
   single-run conclusions.

5. **Methodology you can reuse**: open-loop load generation with
   coordinated-omission-safe latency, goodput rather than throughput,
   warm-up removal, an operational definition of "metastable" with tests,
   and censoring-aware recovery statistics.

## What it does NOT demonstrate

* **Absolute numbers for any real system.** Capacities are synthetic
  (worker slots and sleep-based service times). A result like "recovers in
  4 s" describes this configuration, not your service. The *shape* of the
  results (which mitigations remove the collapsed state and why) is what
  transfers, and even that depends on parameters.

* **Generality across parameters.** The headline results use one set of
  timeouts, pool sizes and queue lengths (`configs/system.yaml`). The
  simulator sweeps (spike magnitude × duration, load level) explore part of
  the space, not all of it. Different timeout ratios, for example a client
  timeout shorter than the gateway's, change the amplification factor and
  therefore the boundary.

* **Distributed-systems effects beyond one machine.** Everything runs on one
  host: there is no real network loss, no cross-machine clock skew, no
  NIC or kernel queueing, no multi-tenant noisy neighbours. The fault proxy
  *simulates* crashes, latency and drops; it does not kill processes or drop
  packets.

* **Production-grade mitigations.** Each mitigation is a minimal, readable
  implementation of the idea (for example, the CoDel variant from Facebook's
  "Fail at Scale", not network CoDel; a fixed-ratio retry budget, not an
  adaptive one). Tuned production libraries (Envoy, gRPC, Finagle,
  resilience4j) have more knobs and more edge cases handled.

* **Bit-for-bit reproducibility of the real system.** The arrival process
  and service-time streams are seeded, but goroutine scheduling, network
  timing and Docker's CPU scheduling are not. Real-system results are
  reproducible *in distribution*, which is why they are reported as means
  with confidence intervals over seeds. The simulator is bit-for-bit
  deterministic.

* **Statistical power for small effects.** Most real-system cells use 3
  seeds, so the 95% t-intervals are wide (t = 4.3 at n = 3). The lab
  distinguishes "collapses" from "recovers" reliably, because those
  outcomes are far apart. It does not reliably distinguish two mitigations
  whose recovery times differ by a few seconds.

* **Safety of the recommended combination in general.** It is recommended
  *for this system and these triggers*, with its costs measured. Other
  workloads, especially closed-loop or batch clients, or requests whose
  cost varies a lot, need their own measurements.

## Known simplifications (and where they matter)

| Simplification | Effect | Where discussed |
|---|---|---|
| Sleep-based service times | Capacity is independent of CPU; overload never slows *other* containers | design.md §3 |
| Exponential service times | Heavier tail than many real services, so tail latency near capacity is pessimistic | design.md §3 |
| App workers block on DB calls (no bulkheads) | Couples DB slowness to app capacity by design; systems with async I/O behave differently | design.md §2 |
| One LRU cache, no TTL | Warm-up after a flush depends only on DB throughput and key skew | findings.md |
| Constant hop latency in the simulator | The simulator's latencies near 0 load are slightly optimistic | findings.md, validation |
| Fluid model with one bottleneck tier and instantaneous retries | Good for the baseline and the retry budget; conservative for deadline propagation | findings.md, model |
