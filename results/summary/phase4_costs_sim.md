| Scenario | Mitigation | Rejected before trigger | p50 before trigger (ms) | p99 before trigger (ms) | Rejected overall |
|---|---|---|---|---|---|
| Traffic spike | No mitigation | 0.00% ± 0.00 | 36 ± 2 | 184 ± 9 | 64.5% ± 0.9 |
| Traffic spike | Deadline propagation | 0.00% ± 0.00 | 36 ± 2 | 184 ± 9 | 1.1% ± 1.2 |
| Traffic spike | Backoff + jitter | 0.00% ± 0.00 | 36 ± 3 | 185 ± 5 | 61.9% ± 1.0 |
| Traffic spike | Retry budget | 0.00% ± 0.00 | 36 ± 2 | 184 ± 9 | 26.5% ± 8.5 |
| Traffic spike | Load shedding | 0.00% ± 0.00 | 35 ± 2 | 185 ± 13 | 5.5% ± 0.8 |
| Traffic spike | Circuit breaker | 0.00% ± 0.00 | 36 ± 2 | 184 ± 9 | 16.5% ± 3.8 |
| Traffic spike | Single-flight | 0.00% ± 0.00 | 36 ± 2 | 184 ± 9 | 64.5% ± 0.9 |
| Traffic spike | Recommended combo | 0.00% ± 0.00 | 35 ± 3 | 191 ± 15 | 5.4% ± 0.7 |
| Cache flush | No mitigation | 0.00% ± 0.00 | 36 ± 2 | 186 ± 14 | 65.4% ± 0.7 |
| Cache flush | Deadline propagation | 0.00% ± 0.00 | 36 ± 2 | 187 ± 15 | 0.0% ± 0.0 |
| Cache flush | Backoff + jitter | 0.00% ± 0.00 | 36 ± 3 | 188 ± 7 | 63.0% ± 0.9 |
| Cache flush | Retry budget | 0.00% ± 0.00 | 36 ± 2 | 186 ± 14 | 77.7% ± 0.5 |
| Cache flush | Load shedding | 0.00% ± 0.00 | 35 ± 2 | 185 ± 13 | 6.1% ± 2.1 |
| Cache flush | Circuit breaker | 0.00% ± 0.00 | 36 ± 2 | 186 ± 14 | 52.6% ± 4.3 |
| Cache flush | Single-flight | 0.00% ± 0.00 | 36 ± 2 | 186 ± 14 | 65.4% ± 0.9 |
| Cache flush | Recommended combo | 0.00% ± 0.00 | 35 ± 3 | 192 ± 14 | 8.1% ± 1.9 |
| Replica crash | No mitigation | 0.00% ± 0.00 | 36 ± 2 | 184 ± 11 | 56.6% ± 1.2 |
| Replica crash | Deadline propagation | 0.00% ± 0.00 | 36 ± 2 | 184 ± 11 | 1.3% ± 0.3 |
| Replica crash | Backoff + jitter | 0.00% ± 0.00 | 36 ± 3 | 185 ± 5 | 54.3% ± 0.7 |
| Replica crash | Retry budget | 0.00% ± 0.00 | 36 ± 2 | 184 ± 11 | 15.9% ± 17.3 |
| Replica crash | Load shedding | 0.00% ± 0.00 | 35 ± 2 | 185 ± 13 | 1.0% ± 0.2 |
| Replica crash | Circuit breaker | 0.00% ± 0.00 | 36 ± 2 | 184 ± 11 | 12.4% ± 2.7 |
| Replica crash | Single-flight | 0.00% ± 0.00 | 36 ± 2 | 184 ± 11 | 56.6% ± 1.2 |
| Replica crash | Recommended combo | 0.00% ± 0.00 | 35 ± 3 | 192 ± 15 | 2.0% ± 0.5 |
| Slow DB | No mitigation | 0.00% ± 0.00 | 36 ± 2 | 186 ± 12 | 62.7% ± 1.0 |
| Slow DB | Deadline propagation | 0.00% ± 0.00 | 36 ± 2 | 186 ± 14 | 0.0% ± 0.0 |
| Slow DB | Backoff + jitter | 0.00% ± 0.00 | 36 ± 3 | 186 ± 11 | 59.8% ± 1.0 |
| Slow DB | Retry budget | 0.00% ± 0.00 | 36 ± 2 | 186 ± 12 | 19.9% ± 6.9 |
| Slow DB | Load shedding | 0.00% ± 0.00 | 35 ± 2 | 185 ± 11 | 2.3% ± 0.8 |
| Slow DB | Circuit breaker | 0.00% ± 0.00 | 36 ± 2 | 186 ± 12 | 11.3% ± 0.1 |
| Slow DB | Single-flight | 0.00% ± 0.00 | 36 ± 2 | 186 ± 12 | 62.7% ± 2.1 |
| Slow DB | Recommended combo | 0.00% ± 0.00 | 35 ± 3 | 191 ± 15 | 2.4% ± 0.1 |