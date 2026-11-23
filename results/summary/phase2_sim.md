| Scenario | Configuration | n | Goodput before | Goodput during trigger | Goodput after (end+5..35 s) | Metastable runs | Recovery (median) | Attempts/request after |
|---|---|---|---|---|---|---|---|---|
| Traffic spike | No mitigation | 3 | 100% ± 0 | 7% ± 3 | 0% ± 0 | 3/3 | never (0/3) | 3.0 ± 0.0 |
| Traffic spike | Fail-closed LB (ablation) | 3 | 100% ± 0 | 14% ± 4 | 72% ± 119 | 1/3 | 2 s (2/3) | 1.5 ± 2.4 |
| Traffic spike | No retries (ablation) | 3 | 100% ± 0 | 8% ± 2 | 99% ± 2 | 0/3 | 5 s (3/3) | 1.0 ± 0.0 |
| Traffic spike | Shallow health checks (ablation) | 3 | 100% ± 0 | 7% ± 3 | 0% ± 0 | 3/3 | never (0/3) | 3.0 ± 0.0 |
| Cache flush | No mitigation | 3 | 100% ± 0 | 58% ± 11 | 0% ± 0 | 3/3 | never (0/3) | 3.0 ± 0.0 |
| Cache flush | Fail-closed LB (ablation) | 3 | 100% ± 0 | 58% ± 11 | 8% ± 3 | 3/3 | never (0/3) | 2.8 ± 0.1 |
| Cache flush | No retries (ablation) | 3 | 100% ± 0 | 60% ± 19 | 0% ± 0 | 3/3 | never (0/3) | 1.0 ± 0.0 |
| Cache flush | Shallow health checks (ablation) | 3 | 100% ± 0 | 58% ± 11 | 0% ± 0 | 3/3 | never (0/3) | 3.0 ± 0.0 |
| Replica crash | No mitigation | 3 | 100% ± 0 | 10% ± 6 | 0% ± 0 | 3/3 | never (0/3) | 3.0 ± 0.0 |
| Replica crash | Fail-closed LB (ablation) | 3 | 100% ± 0 | 19% ± 11 | 43% ± 123 | 2/3 | ∞ (1/3) | 2.2 ± 2.5 |
| Replica crash | No retries (ablation) | 3 | 100% ± 0 | 53% ± 8 | 100% ± 0 | 0/3 | 1 s (3/3) | 1.0 ± 0.0 |
| Replica crash | Shallow health checks (ablation) | 3 | 100% ± 0 | 8% ± 2 | 0% ± 0 | 3/3 | never (0/3) | 3.0 ± 0.0 |
| Slow DB | No mitigation | 3 | 100% ± 0 | 6% ± 2 | 0% ± 0 | 3/3 | never (0/3) | 3.0 ± 0.0 |
| Slow DB | Fail-closed LB (ablation) | 3 | 100% ± 0 | 12% ± 4 | 72% ± 123 | 1/3 | 3 s (2/3) | 1.6 ± 2.5 |
| Slow DB | No retries (ablation) | 3 | 100% ± 0 | 13% ± 14 | 97% ± 3 | 0/3 | 7 s (3/3) | 1.0 ± 0.0 |
| Slow DB | Shallow health checks (ablation) | 3 | 100% ± 0 | 6% ± 2 | 0% ± 0 | 3/3 | never (0/3) | 3.0 ± 0.0 |