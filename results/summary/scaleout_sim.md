| Scenario | Configuration | n | Goodput before | Goodput during trigger | Goodput after (end+5..35 s) | Metastable runs | Recovery (median) | Attempts/request after |
|---|---|---|---|---|---|---|---|---|
| Traffic spike | No scale-out | 5 | 100% ± 0 | 7% ± 1 | 0% ± 0 | 5/5 | never (0/5) | 3.0 ± 0.0 |
| Traffic spike | to13 | 5 | 100% ± 0 | 7% ± 1 | 67% ± 1 | 0/5 | 15 s (5/5) | 1.7 ± 0.0 |
| Traffic spike | to16 | 5 | 100% ± 0 | 7% ± 1 | 67% ± 1 | 0/5 | 15 s (5/5) | 1.7 ± 0.0 |
| Traffic spike | to5 | 5 | 100% ± 0 | 7% ± 1 | 3% ± 1 | 5/5 | never (0/5) | 2.9 ± 0.0 |
| Traffic spike | to8 | 5 | 100% ± 0 | 7% ± 1 | 67% ± 1 | 0/5 | 15 s (5/5) | 1.7 ± 0.0 |
| Cache flush | cf_none | 5 | 100% ± 0 | 58% ± 16 | 0% ± 0 | 5/5 | never (0/5) | 3.0 ± 0.0 |
| Cache flush | cf_to8 | 5 | 100% ± 0 | 58% ± 16 | 1% ± 0 | 5/5 | never (0/5) | 3.0 ± 0.0 |