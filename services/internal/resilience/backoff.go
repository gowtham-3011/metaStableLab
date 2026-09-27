// Package resilience contains the client-side mitigations: backoff with
// jitter, retry budgets, circuit breakers and request coalescing.
package resilience

import "time"

// FullJitter returns the delay before retry number `retry` (1 = first retry)
// using exponential backoff with "full jitter":
//
//	delay = uniform(0, min(cap, base * 2^(retry-1)))
//
// Jitter matters as much as the exponent: without it, clients that failed
// together retry together, and the retries arrive as synchronized waves.
// (Rejected alternatives: "equal jitter", which keeps a fixed minimum delay,
// and "decorrelated jitter". AWS's comparison found full jitter does the
// least total work under contention, and it is the easiest to reason about.)
//
// rnd must return a uniform float in [0,1); it is injected so that tests
// and seeded runs are deterministic.
func FullJitter(retry int, base, maxDelay time.Duration, rnd func() float64) time.Duration {
	if retry < 1 || base <= 0 {
		return 0
	}
	ceiling := base
	for i := 1; i < retry && ceiling < maxDelay; i++ {
		ceiling *= 2
	}
	if maxDelay > 0 && ceiling > maxDelay {
		ceiling = maxDelay
	}
	return time.Duration(rnd() * float64(ceiling))
}
