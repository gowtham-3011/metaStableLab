package resilience

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fakeClock is a manually advanced clock for deterministic breaker tests.
type fakeClock struct{ t time.Time }

func (c *fakeClock) Now() time.Time          { return c.t }
func (c *fakeClock) Advance(d time.Duration) { c.t = c.t.Add(d) }

func testBreaker() (*Breaker, *fakeClock) {
	clk := &fakeClock{t: time.Unix(1_000_000, 0)}
	b := NewBreaker(BreakerConfig{
		Window:         time.Second,
		MinRequests:    10,
		FailureRatio:   0.5,
		OpenFor:        2 * time.Second,
		HalfOpenProbes: 3,
	}, clk.Now)
	return b, clk
}

func record(b *Breaker, success bool) {
	ok, gen := b.Allow()
	if ok {
		b.Record(gen, success)
	}
}

func TestBreakerStaysClosedBelowMinRequests(t *testing.T) {
	b, _ := testBreaker()
	for i := 0; i < 9; i++ { // 9 failures < MinRequests
		record(b, false)
	}
	if got := b.State(); got != Closed {
		t.Fatalf("state = %v, want closed (too few samples to judge)", got)
	}
}

func TestBreakerTripsOnFailureRatio(t *testing.T) {
	b, _ := testBreaker()
	for i := 0; i < 5; i++ {
		record(b, true)
	}
	for i := 0; i < 4; i++ {
		record(b, false)
	}
	if b.State() != Closed {
		t.Fatal("tripped at 4/9 failures; want closed")
	}
	record(b, false) // 5/10 = 0.5 >= threshold
	if b.State() != Open {
		t.Fatalf("state = %v, want open", b.State())
	}
	if ok, _ := b.Allow(); ok {
		t.Fatal("open breaker allowed a request")
	}
	if b.Trips() != 1 {
		t.Fatalf("trips = %d, want 1", b.Trips())
	}
}

func TestBreakerOldFailuresAgeOut(t *testing.T) {
	b, clk := testBreaker()
	for i := 0; i < 9; i++ {
		record(b, false)
	}
	clk.Advance(1500 * time.Millisecond) // older than the 1s window
	record(b, false)
	if b.State() != Closed {
		t.Fatal("failures outside the window should not count")
	}
}

func tripOpen(b *Breaker) {
	for i := 0; i < 10; i++ {
		record(b, false)
	}
}

func TestBreakerHalfOpenClosesAfterProbesSucceed(t *testing.T) {
	b, clk := testBreaker()
	tripOpen(b)
	clk.Advance(2 * time.Second)
	if b.State() != HalfOpen {
		t.Fatalf("state = %v, want half_open after OpenFor", b.State())
	}
	var gens []uint64
	for i := 0; i < 3; i++ {
		ok, gen := b.Allow()
		if !ok {
			t.Fatalf("probe %d refused", i)
		}
		gens = append(gens, gen)
	}
	if ok, _ := b.Allow(); ok {
		t.Fatal("allowed more probes than HalfOpenProbes")
	}
	for _, g := range gens {
		b.Record(g, true)
	}
	if b.State() != Closed {
		t.Fatalf("state = %v, want closed after successful probes", b.State())
	}
}

func TestBreakerHalfOpenReopensOnProbeFailure(t *testing.T) {
	b, clk := testBreaker()
	tripOpen(b)
	clk.Advance(2 * time.Second)
	ok, gen := b.Allow()
	if !ok {
		t.Fatal("probe refused")
	}
	b.Record(gen, false)
	if b.State() != Open {
		t.Fatalf("state = %v, want open after failed probe", b.State())
	}
	if b.Trips() != 2 {
		t.Fatalf("trips = %d, want 2", b.Trips())
	}
}

func TestBreakerIgnoresStaleOutcomes(t *testing.T) {
	b, clk := testBreaker()
	_, staleGen := b.Allow() // request started while closed ...
	tripOpen(b)
	clk.Advance(2 * time.Second)
	b.State()                 // ... breaker is now half-open
	b.Record(staleGen, false) // late failure from the old generation
	if b.State() != HalfOpen {
		t.Fatalf("stale outcome changed state to %v", b.State())
	}
}

func TestRetryBudgetLimitsRetriesToRatio(t *testing.T) {
	const ratio, burst = 0.1, 5.0
	b := NewRetryBudget(ratio, burst)
	retries := 0
	const requests = 1000
	for i := 0; i < requests; i++ {
		b.OnRequest()
		// Every request fails and wants max retries: the storm case.
		for r := 0; r < 5; r++ {
			if b.TryRetry() {
				retries++
			}
		}
	}
	maxAllowed := int(ratio*requests + burst)
	if retries > maxAllowed {
		t.Fatalf("retries = %d, want <= %d", retries, maxAllowed)
	}
	if retries < int(ratio*requests)-1 {
		t.Fatalf("retries = %d, budget too strict (want about %d)", retries, int(ratio*requests))
	}
}

func TestRetryBudgetStartsFullAndCaps(t *testing.T) {
	b := NewRetryBudget(0.5, 3)
	for i := 0; i < 100; i++ {
		b.OnRequest()
	}
	if got := b.Tokens(); got != 3 {
		t.Fatalf("tokens = %v, want capped at burst 3", got)
	}
	for i := 0; i < 3; i++ {
		if !b.TryRetry() {
			t.Fatalf("retry %d denied with tokens available", i)
		}
	}
	if b.TryRetry() {
		t.Fatal("retry allowed with empty bucket")
	}
	if b.Denied() != 1 {
		t.Fatalf("denied = %d, want 1", b.Denied())
	}
}

func TestFullJitterBounds(t *testing.T) {
	base, maxDelay := 50*time.Millisecond, 400*time.Millisecond
	one := func() float64 { return 0.999999 }
	cases := map[int]time.Duration{1: 50, 2: 100, 3: 200, 4: 400, 8: 400}
	for retry, ceilMs := range cases {
		got := FullJitter(retry, base, maxDelay, one)
		if got > ceilMs*time.Millisecond || got < (ceilMs-1)*time.Millisecond {
			t.Errorf("retry %d: delay %v, want just under %dms", retry, got, ceilMs)
		}
	}
	if d := FullJitter(3, base, maxDelay, func() float64 { return 0 }); d != 0 {
		t.Errorf("zero jitter draw gave %v, want 0", d)
	}
}

func TestSingleFlightCoalesces(t *testing.T) {
	var g Group
	var calls atomic.Int32
	release := make(chan struct{})
	var wg sync.WaitGroup
	shared := atomic.Int32{}
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			v, err, sh := g.Do(context.Background(), "k", func() (string, error) {
				calls.Add(1)
				<-release
				return "v", nil
			})
			if err != nil || v != "v" {
				t.Errorf("got %q, %v", v, err)
			}
			if sh {
				shared.Add(1)
			}
		}()
	}
	time.Sleep(50 * time.Millisecond) // let followers join the flight
	close(release)
	wg.Wait()
	if calls.Load() != 1 {
		t.Fatalf("fn called %d times, want 1", calls.Load())
	}
	if shared.Load() != 9 {
		t.Fatalf("shared = %d, want 9", shared.Load())
	}
}

func TestSingleFlightFollowerRespectsContext(t *testing.T) {
	var g Group
	release := make(chan struct{})
	go g.Do(context.Background(), "k", func() (string, error) { <-release; return "v", nil })
	time.Sleep(20 * time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	_, err, _ := g.Do(ctx, "k", func() (string, error) { return "", nil })
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want deadline exceeded", err)
	}
	close(release)
}
