package resilience

import "sync"

// RetryBudget is a token bucket that caps retries at a fraction of normal
// traffic. Every first attempt deposits `ratio` tokens (capped at `burst`),
// and every retry must withdraw one whole token. In the long run:
//
//	retries <= ratio * requests + burst
//
// This is what breaks the retry-amplification loop. In a healthy system
// almost nothing fails, so the bucket stays full and the rare retry goes
// through. In an overloaded system everything fails, the bucket drains, and
// the extra load from retries is bounded at `ratio` (e.g. +10%) instead of
// multiplying the load by max_attempts.
//
// (Rejected alternative: gRPC's retry throttling, which also withdraws on
// failures and deposits on successes. It adapts to the observed failure
// rate, but it is harder to state a bound for. The fixed ratio gives a
// guarantee you can put in a design doc.)
type RetryBudget struct {
	mu     sync.Mutex
	ratio  float64
	burst  float64
	tokens float64
	denied int64
}

// NewRetryBudget returns a budget that starts full.
func NewRetryBudget(ratio, burst float64) *RetryBudget {
	return &RetryBudget{ratio: ratio, burst: burst, tokens: burst}
}

// OnRequest deposits tokens for one original (non-retry) attempt.
func (b *RetryBudget) OnRequest() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.tokens += b.ratio
	if b.tokens > b.burst {
		b.tokens = b.burst
	}
}

// TryRetry withdraws a token if one is available and reports whether the
// retry may proceed.
func (b *RetryBudget) TryRetry() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.tokens >= 1 {
		b.tokens--
		return true
	}
	b.denied++
	return false
}

// Configure changes the parameters, keeping the current balance (clamped).
func (b *RetryBudget) Configure(ratio, burst float64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.ratio, b.burst = ratio, burst
	if b.tokens > burst {
		b.tokens = burst
	}
}

// Reset refills the bucket.
func (b *RetryBudget) Reset() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.tokens = b.burst
}

// Tokens returns the current balance.
func (b *RetryBudget) Tokens() float64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.tokens
}

// Denied returns how many retries were refused so far.
func (b *RetryBudget) Denied() int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.denied
}
