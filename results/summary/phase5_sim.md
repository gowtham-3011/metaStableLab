| Scenario | Configuration | n | Goodput before | Goodput during trigger | Goodput after (end+5..35 s) | Metastable runs | Recovery (median) | Attempts/request after |
|---|---|---|---|---|---|---|---|---|
| Traffic spike | No scale-out | 3 | 100% ± 0 | 7% ± 3 | 0% ± 0 | 3/3 | never (0/3) | 3.0 ± 0.0 |
| Traffic spike | Recommended combo | 3 | 100% ± 0 | 71% ± 4 | 100% ± 0 | 0/3 | 0 s (3/3) | 1.0 ± 0.0 |
| Traffic spike | Scale 3->5 at t=40 s (early) | 3 | 100% ± 0 | 10% ± 2 | 0% ± 0 | 3/3 | never (0/3) | 3.0 ± 0.0 |
| Traffic spike | Scale 3->5 at t=60 s (late) | 3 | 100% ± 0 | 7% ± 3 | 3% ± 1 | 3/3 | never (0/3) | 3.0 ± 0.0 |
| Cache flush | No scale-out | 3 | 100% ± 0 | 58% ± 11 | 0% ± 0 | 3/3 | never (0/3) | 3.0 ± 0.0 |
| Cache flush | Recommended combo | 3 | 100% ± 0 | 69% ± 7 | 85% ± 4 | 0/3 | 26 s (3/3) | 1.1 ± 0.0 |
| Cache flush | Scale 3->5 at t=40 s (early) | 3 | 100% ± 0 | 58% ± 11 | 1% ± 0 | 3/3 | never (0/3) | 3.0 ± 0.0 |
| Replica crash | No scale-out | 3 | 100% ± 0 | 10% ± 6 | 0% ± 0 | 3/3 | never (0/3) | 3.0 ± 0.0 |
| Replica crash | Recommended combo | 3 | 100% ± 0 | 87% ± 3 | 100% ± 0 | 0/3 | 0 s (3/3) | 1.0 ± 0.0 |
| Replica crash | Scale 3->5 at t=40 s (early) | 3 | 100% ± 0 | 18% ± 7 | 0% ± 0 | 3/3 | never (0/3) | 3.0 ± 0.0 |
| Slow DB | No scale-out | 3 | 100% ± 0 | 6% ± 2 | 0% ± 0 | 3/3 | never (0/3) | 3.0 ± 0.0 |
| Slow DB | Recommended combo | 3 | 100% ± 0 | 76% ± 1 | 100% ± 0 | 0/3 | 0 s (3/3) | 1.0 ± 0.0 |