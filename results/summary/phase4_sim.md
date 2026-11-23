| Scenario | Configuration | n | Goodput before | Goodput during trigger | Goodput after (end+5..35 s) | Metastable runs | Recovery (median) | Attempts/request after |
|---|---|---|---|---|---|---|---|---|
| Traffic spike | No mitigation | 3 | 100% ± 0 | 7% ± 3 | 0% ± 0 | 3/3 | never (0/3) | 3.0 ± 0.0 |
| Traffic spike | Deadline propagation | 3 | 100% ± 0 | 17% ± 4 | 100% ± 0 | 0/3 | 0 s (3/3) | 1.0 ± 0.0 |
| Traffic spike | Backoff + jitter | 3 | 100% ± 0 | 8% ± 2 | 0% ± 0 | 3/3 | never (0/3) | 3.0 ± 0.0 |
| Traffic spike | Retry budget | 3 | 100% ± 0 | 7% ± 3 | 84% ± 28 | 0/3 | 9 s (3/3) | 1.0 ± 0.1 |
| Traffic spike | Load shedding | 3 | 100% ± 0 | 70% ± 4 | 100% ± 0 | 0/3 | 0 s (3/3) | 1.0 ± 0.0 |
| Traffic spike | Circuit breaker | 3 | 100% ± 0 | 21% ± 15 | 99% ± 3 | 0/3 | 2 s (3/3) | 1.0 ± 0.0 |
| Traffic spike | Single-flight | 3 | 100% ± 0 | 7% ± 3 | 0% ± 0 | 3/3 | never (0/3) | 3.0 ± 0.0 |
| Traffic spike | Recommended combo | 3 | 100% ± 0 | 71% ± 4 | 100% ± 0 | 0/3 | 0 s (3/3) | 1.0 ± 0.0 |
| Cache flush | No mitigation | 3 | 100% ± 0 | 58% ± 11 | 0% ± 0 | 3/3 | never (0/3) | 3.0 ± 0.0 |
| Cache flush | Deadline propagation | 3 | 100% ± 0 | 66% ± 13 | 21% ± 5 | 3/3 | never (0/3) | 2.7 ± 0.1 |
| Cache flush | Backoff + jitter | 3 | 100% ± 0 | 60% ± 15 | 0% ± 0 | 3/3 | never (0/3) | 3.0 ± 0.0 |
| Cache flush | Retry budget | 3 | 100% ± 0 | 58% ± 11 | 0% ± 0 | 3/3 | never (0/3) | 1.1 ± 0.0 |
| Cache flush | Load shedding | 3 | 100% ± 0 | 70% ± 7 | 86% ± 6 | 0/3 | 26 s (3/3) | 1.7 ± 0.2 |
| Cache flush | Circuit breaker | 3 | 100% ± 0 | 58% ± 11 | 22% ± 17 | 3/3 | never (0/3) | 0.6 ± 0.2 |
| Cache flush | Single-flight | 3 | 100% ± 0 | 58% ± 11 | 0% ± 0 | 3/3 | never (0/3) | 3.0 ± 0.0 |
| Cache flush | Recommended combo | 3 | 100% ± 0 | 69% ± 7 | 85% ± 4 | 0/3 | 26 s (3/3) | 1.1 ± 0.0 |
| Replica crash | No mitigation | 3 | 100% ± 0 | 10% ± 6 | 0% ± 0 | 3/3 | never (0/3) | 3.0 ± 0.0 |
| Replica crash | Deadline propagation | 3 | 100% ± 0 | 22% ± 5 | 100% ± 1 | 0/3 | 0 s (3/3) | 1.0 ± 0.0 |
| Replica crash | Backoff + jitter | 3 | 100% ± 0 | 9% ± 5 | 0% ± 0 | 3/3 | never (0/3) | 3.0 ± 0.0 |
| Replica crash | Retry budget | 3 | 100% ± 0 | 50% ± 10 | 79% ± 47 | 0/3 | 32 s (3/3) | 1.1 ± 0.1 |
| Replica crash | Load shedding | 3 | 100% ± 0 | 93% ± 1 | 100% ± 0 | 0/3 | 0 s (3/3) | 1.0 ± 0.0 |
| Replica crash | Circuit breaker | 3 | 100% ± 0 | 29% ± 20 | 100% ± 1 | 0/3 | 2 s (3/3) | 1.0 ± 0.0 |
| Replica crash | Single-flight | 3 | 100% ± 0 | 10% ± 6 | 0% ± 0 | 3/3 | never (0/3) | 3.0 ± 0.0 |
| Replica crash | Recommended combo | 3 | 100% ± 0 | 87% ± 3 | 100% ± 0 | 0/3 | 0 s (3/3) | 1.0 ± 0.0 |
| Slow DB | No mitigation | 3 | 100% ± 0 | 6% ± 2 | 0% ± 0 | 3/3 | never (0/3) | 3.0 ± 0.0 |
| Slow DB | Deadline propagation | 3 | 100% ± 0 | 77% ± 11 | 100% ± 0 | 0/3 | 0 s (3/3) | 1.0 ± 0.0 |
| Slow DB | Backoff + jitter | 3 | 100% ± 0 | 8% ± 7 | 0% ± 0 | 3/3 | never (0/3) | 3.0 ± 0.0 |
| Slow DB | Retry budget | 3 | 100% ± 0 | 6% ± 2 | 85% ± 22 | 0/3 | 8 s (3/3) | 1.0 ± 0.1 |
| Slow DB | Load shedding | 3 | 100% ± 0 | 75% ± 6 | 100% ± 0 | 0/3 | 0 s (3/3) | 1.0 ± 0.0 |
| Slow DB | Circuit breaker | 3 | 100% ± 0 | 12% ± 8 | 100% ± 0 | 0/3 | 2 s (3/3) | 1.0 ± 0.0 |
| Slow DB | Single-flight | 3 | 100% ± 0 | 6% ± 3 | 0% ± 0 | 3/3 | never (0/3) | 3.0 ± 0.0 |
| Slow DB | Recommended combo | 3 | 100% ± 0 | 76% ± 1 | 100% ± 0 | 0/3 | 0 s (3/3) | 1.0 ± 0.0 |