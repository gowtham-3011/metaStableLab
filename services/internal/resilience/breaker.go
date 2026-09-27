package resilience

import (
	"sync"
	"time"
)

// State is a circuit breaker state.
type State int

// Breaker states.
const (
	Closed   State = iota // normal: requests flow, outcomes are counted
	Open                  // tripped: fail fast without calling downstream
	HalfOpen              // probing: a few trial requests decide what's next
)

func (s State) String() string {
	return [...]string{"closed", "open", "half_open"}[s]
}

// BreakerConfig parameterises the state machine.
type BreakerConfig struct {
	Window         time.Duration // rolling window for the failure ratio
	MinRequests    int           // minimum samples in window before tripping
	FailureRatio   float64       // trip when failures/total >= this
	OpenFor        time.Duration // time in Open before probing
	HalfOpenProbes int           // probes allowed; all must succeed to close
}

const numBuckets = 10

type bucket struct {
	start     time.Time
	ok, fails int
}

// Breaker is a classic three-state circuit breaker:
//
//	Closed --(failure ratio >= threshold over window)--> Open
//	Open   --(OpenFor elapsed)--------------------------> HalfOpen
//	HalfOpen --(a probe fails)--------------------------> Open
//	HalfOpen --(HalfOpenProbes probes succeed)----------> Closed
//
// Why it helps with metastability: while Open, callers fail in microseconds
// instead of adding load to an overloaded dependency, which gives the
// dependency's queue a chance to drain. Its known failure mode is flapping:
// if the dependency is still marginal when the probes succeed, the breaker
// closes, the full load (and the retry backlog) hits it again, and it trips
// again.
//
// Outcomes are tagged with a generation number that changes on every state
// transition, so a slow response from before a transition cannot sway the
// next state. (Rejected alternative: counting every outcome, which lets
// stale responses close a breaker that should stay open.)
type Breaker struct {
	mu       sync.Mutex
	cfg      BreakerConfig
	now      func() time.Time
	state    State
	gen      uint64
	openedAt time.Time
	issued   int // probes issued in HalfOpen
	passed   int // probes succeeded in HalfOpen
	buckets  [numBuckets]bucket
	trips    int64
	rejected int64
}

// NewBreaker returns a closed breaker. now may be nil (uses time.Now).
func NewBreaker(cfg BreakerConfig, now func() time.Time) *Breaker {
	if now == nil {
		now = time.Now
	}
	return &Breaker{cfg: cfg, now: now}
}

// Allow reports whether a request may proceed, and returns the generation
// to pass back to Record.
func (b *Breaker) Allow() (bool, uint64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := b.now()
	if b.state == Open && now.Sub(b.openedAt) >= b.cfg.OpenFor {
		b.transition(HalfOpen, now)
	}
	switch b.state {
	case Closed:
		return true, b.gen
	case HalfOpen:
		if b.issued < b.cfg.HalfOpenProbes {
			b.issued++
			return true, b.gen
		}
	}
	b.rejected++
	return false, b.gen
}

// Record reports the outcome of a request that Allow let through.
func (b *Breaker) Record(gen uint64, success bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if gen != b.gen {
		return // outcome belongs to an earlier state; ignore it
	}
	now := b.now()
	switch b.state {
	case Closed:
		bk := b.bucketFor(now)
		if success {
			bk.ok++
			return
		}
		bk.fails++
		ok, fails := b.totals(now)
		total := ok + fails
		if total >= b.cfg.MinRequests && float64(fails)/float64(total) >= b.cfg.FailureRatio {
			b.transition(Open, now)
		}
	case HalfOpen:
		if !success {
			b.transition(Open, now)
			return
		}
		b.passed++
		if b.passed >= b.cfg.HalfOpenProbes {
			b.transition(Closed, now)
		}
	}
}

// State returns the current state (advancing Open -> HalfOpen if due).
func (b *Breaker) State() State {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.state == Open && b.now().Sub(b.openedAt) >= b.cfg.OpenFor {
		b.transition(HalfOpen, b.now())
	}
	return b.state
}

// Configure replaces the parameters without changing the state.
func (b *Breaker) Configure(cfg BreakerConfig) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.cfg = cfg
}

// Reset forces the breaker closed with an empty window.
func (b *Breaker) Reset() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.transition(Closed, b.now())
}

// Trips is the number of Closed/HalfOpen -> Open transitions so far.
func (b *Breaker) Trips() int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.trips
}

// Rejected is the number of requests refused by Allow so far.
func (b *Breaker) Rejected() int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.rejected
}

func (b *Breaker) transition(to State, now time.Time) {
	if to == Open {
		b.trips++
		b.openedAt = now
	}
	b.state = to
	b.gen++
	b.issued, b.passed = 0, 0
	b.buckets = [numBuckets]bucket{}
}

func (b *Breaker) bucketWidth() time.Duration {
	w := b.cfg.Window / numBuckets
	if w <= 0 {
		w = time.Millisecond
	}
	return w
}

func (b *Breaker) bucketFor(now time.Time) *bucket {
	w := b.bucketWidth()
	start := now.Truncate(w)
	bk := &b.buckets[(start.UnixNano()/int64(w))%numBuckets]
	if !bk.start.Equal(start) {
		*bk = bucket{start: start}
	}
	return bk
}

func (b *Breaker) totals(now time.Time) (ok, fails int) {
	oldest := now.Add(-b.cfg.Window)
	for _, bk := range b.buckets {
		if bk.start.After(oldest) {
			ok += bk.ok
			fails += bk.fails
		}
	}
	return ok, fails
}
