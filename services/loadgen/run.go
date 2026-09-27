package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"metastablelab/internal/config"
	"metastablelab/internal/deadline"
	"metastablelab/internal/resilience"
)

// segment is a constant-rate period of a load schedule.
type segment struct {
	StartS float64 `json:"start_s"`
	EndS   float64 `json:"end_s"`
	Rate   float64 `json:"rate"` // new user requests per second (retries not included)
}

// runSpec describes one load-generation run.
type runSpec struct {
	RunID     string    `json:"run_id"`
	Seed      int64     `json:"seed"`
	DurationS float64   `json:"duration_s"` // 0 = live mode: run until stopped
	BaseRate  float64   `json:"base_rate"`  // rate outside any segment
	Segments  []segment `json:"segments"`
	DrainS    float64   `json:"drain_s"` // max wait for in-flight requests at the end
	Record    bool      `json:"record"`  // write raw CSVs under results/runs/<run_id>/
}

type run struct {
	spec    runSpec
	start   time.Time
	budget  *resilience.RetryBudget
	breaker *resilience.Breaker
	reqs    *csvSink
	atts    *csvSink
	wg      sync.WaitGroup
	stopped atomic.Bool
	state   atomic.Value // "running" | "draining" | "done"

	sent, inflight atomic.Int64

	mu         sync.Mutex
	baseRate   float64
	spikeMult  float64
	spikeUntil time.Time
}

// rateAt returns the arrival rate at t (seconds since start) and the time
// until which that rate is guaranteed constant.
func (r *run) rateAt(t float64) (rate, until float64) {
	if r.spec.DurationS == 0 { // live mode: re-read the dial every 100 ms
		r.mu.Lock()
		defer r.mu.Unlock()
		rate = r.baseRate
		if time.Now().Before(r.spikeUntil) {
			rate *= r.spikeMult
		}
		return rate, t + 0.1
	}
	until = r.spec.DurationS
	for _, s := range r.spec.Segments {
		if t >= s.StartS && t < s.EndS {
			return s.Rate, s.EndS
		}
		if s.StartS > t && s.StartS < until {
			until = s.StartS
		}
	}
	return r.spec.BaseRate, until
}

// generate is the open-loop arrival process.
//
// OPEN vs CLOSED LOOP (why this matters): a closed-loop generator has N
// virtual users, and each waits for its response before sending the next
// request. When the system slows down, a closed-loop generator automatically
// sends LESS, which quietly relieves the overload and hides the collapse.
// It also under-reports latency, because the requests that would have been
// sent during a stall are never sent, so their terrible latency is never
// measured. This is "coordinated omission" (Gil Tene). Real users do not
// coordinate with your server: they keep arriving whether or not earlier
// requests finished. So arrivals here follow a Poisson process that never
// looks at responses, and latency is measured from each request's
// SCHEDULED send time, not from when a goroutine got around to sending it.
//
// Piecewise-constant rates are handled exactly: exponential gaps are
// memoryless, so when a gap would cross a rate change we jump to the change
// and draw a fresh gap at the new rate.
func (lg *loadgen) generate(r *run) {
	rng := rand.New(rand.NewPCG(uint64(r.spec.Seed), 0x10ad))
	keys := newKeyGen(lg.cfg.Get().Keys)
	t := 0.0
	var id int64
	for !r.stopped.Load() {
		if r.spec.DurationS > 0 && t >= r.spec.DurationS {
			break
		}
		rate, until := r.rateAt(t)
		if rate <= 0 {
			t = until
			sleepUntil(r.start.Add(secs(t)))
			continue
		}
		gap := rng.ExpFloat64() / rate
		if t+gap >= until {
			t = until
			continue
		}
		t += gap
		sched := r.start.Add(secs(t))
		sleepUntil(sched)
		id++
		key, cold := keys.next(rng, id)
		r.sent.Add(1)
		r.inflight.Add(1)
		r.wg.Add(1)
		go lg.request(r, id, sched, key, cold)
	}
	r.state.Store("draining")
	waitTimeout(&r.wg, secs(r.spec.DrainS))
	if r.reqs != nil {
		if err := r.reqs.close(); err != nil {
			lg.log.Error("closing requests.csv", "err", err)
		}
		if err := r.atts.close(); err != nil {
			lg.log.Error("closing attempts.csv", "err", err)
		}
	}
	r.state.Store("done")
	lg.log.Info("run finished", "run_id", r.spec.RunID, "requests", r.sent.Load())
}

// request executes one user request: up to max_attempts attempts, with the
// configured retry policy. The config is re-read per request so that the
// dashboard can flip mitigations while load is running.
func (lg *loadgen) request(r *run, id int64, sched time.Time, key string, cold bool) {
	defer r.wg.Done()
	defer r.inflight.Add(-1)
	cfg := lg.cfg.Get()
	c, m := cfg.Client, cfg.Mitigations
	lg.live.offered(sched)

	// Per-request RNG: jitter is reproducible for a given (seed, request id)
	// regardless of goroutine scheduling.
	rng := rand.New(rand.NewPCG(uint64(r.spec.Seed), uint64(id)))
	userDeadline := sched.Add(config.Ms(c.DeadlineMs))
	if m.RetryBudget {
		r.budget.OnRequest()
	}

	ok, attempts, reason := false, 0, ""
	for attempt := 1; attempt <= c.MaxAttempts; attempt++ {
		if attempt > 1 {
			if m.DeadlinePropagation && !time.Now().Before(userDeadline) {
				reason = "deadline" // the user has gone; a retry would be wasted work
				break
			}
			if m.RetryBudget && !r.budget.TryRetry() {
				reason = "budget_exhausted"
				break
			}
			if m.BackoffJitter {
				p := cfg.Policies.Backoff
				time.Sleep(resilience.FullJitter(attempt-1, config.Ms(p.BaseMs), config.Ms(p.CapMs), rng.Float64))
			}
		}
		var gen uint64
		if m.CircuitBreaker {
			var allowed bool
			if allowed, gen = r.breaker.Allow(); !allowed {
				now := time.Now()
				lg.recordAttempt(r, id, attempt, now, now, 0, "breaker_open")
				reason = "breaker_open"
				break // fail fast; do not retry against an open breaker
			}
		}
		timeout := config.Ms(c.AttemptTimeoutMs)
		if m.DeadlinePropagation {
			if left := time.Until(userDeadline); left < timeout {
				timeout = left
			}
			if timeout <= 0 {
				reason = "deadline"
				break
			}
		}
		attempts++
		start := time.Now()
		lg.live.attempt(start, attempt > 1)
		status, why := lg.send(timeout, key, m.DeadlinePropagation)
		lg.recordAttempt(r, id, attempt, start, time.Now(), status, why)
		if m.CircuitBreaker {
			r.breaker.Record(gen, status == http.StatusOK)
		}
		if status == http.StatusOK {
			ok, reason = true, ""
			break
		}
		reason = why
	}
	end := time.Now()
	latency := ms(end.Sub(sched))
	good := ok && !end.After(userDeadline)
	lg.live.completed(end, ok, good, latency)
	if r.reqs != nil {
		r.reqs.write(fmt.Sprintf("%d,%.3f,%.3f,%.3f,%d,%d,%d,%s,%d\n",
			id, ms(sched.Sub(r.start)), ms(end.Sub(r.start)), latency, attempts,
			b2i(ok), b2i(good), reason, b2i(cold)))
	}
}

func (lg *loadgen) recordAttempt(r *run, id int64, attempt int, start, end time.Time, status int, reason string) {
	if r.atts == nil {
		return
	}
	r.atts.write(fmt.Sprintf("%d,%d,%.3f,%.3f,%d,%s\n",
		id, attempt, ms(start.Sub(r.start)), ms(end.Sub(r.start)), status, reason))
}

// send performs one attempt and classifies the outcome.
func (lg *loadgen) send(timeout time.Duration, key string, propagate bool) (int, string) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, lg.target+"/req?key="+url.QueryEscape(key), nil)
	if err != nil {
		return 0, "bad_request"
	}
	if propagate {
		d, _ := ctx.Deadline()
		deadline.Set(req, d, time.Now())
	}
	resp, err := lg.client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return 0, "timeout"
		}
		return 0, "conn_error"
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, "timeout"
	}
	if resp.StatusCode == http.StatusOK {
		return http.StatusOK, ""
	}
	var e struct {
		Error string `json:"error"`
	}
	if json.Unmarshal(body, &e) != nil || e.Error == "" {
		e.Error = "http_" + strconv.Itoa(resp.StatusCode)
	}
	return resp.StatusCode, e.Error
}

func openSinks(resultsDir, runID string) (*csvSink, *csvSink, error) {
	dir := filepath.Join(resultsDir, "runs", runID)
	reqs, err := newCSVSink(filepath.Join(dir, "requests.csv"),
		"id,t_sched_ms,t_end_ms,latency_ms,attempts,ok,goodput,reason,cold")
	if err != nil {
		return nil, nil, err
	}
	atts, err := newCSVSink(filepath.Join(dir, "attempts.csv"),
		"id,attempt,t_start_ms,t_end_ms,status,reason")
	if err != nil {
		_ = reqs.close()
		return nil, nil, err
	}
	return reqs, atts, nil
}

func writeMeta(resultsDir string, r *run) error {
	raw, err := json.MarshalIndent(map[string]any{
		"run_id": r.spec.RunID, "start_unix": float64(r.start.UnixNano()) / 1e9, "spec": r.spec,
	}, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(resultsDir, "runs", r.spec.RunID, "loadgen_meta.json"), raw, 0o644)
}

func sleepUntil(t time.Time) {
	if d := time.Until(t); d > 0 {
		time.Sleep(d)
	}
}

func waitTimeout(wg *sync.WaitGroup, d time.Duration) {
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(d):
	}
}

func secs(s float64) time.Duration { return time.Duration(s * float64(time.Second)) }

func ms(d time.Duration) float64 { return math.Round(float64(d)/1e3) / 1e3 }

func b2i(b bool) int {
	if b {
		return 1
	}
	return 0
}
