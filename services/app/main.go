// Command app is one stateless application replica.
//
// Request path: queue -> worker -> local work -> cache lookup -> (on miss)
// DB query -> cache fill -> response.
//
// A worker is held for the WHOLE request, including the DB call, the way a
// thread-per-request server works. This coupling is intentional: when the DB
// slows down, app workers pile up waiting on it, and even cache hits (which
// never touch the DB) start queueing. (Rejected alternative: fully async
// DB calls with a separate DB connection pool, i.e. bulkheads. That is a
// mitigation in its own right and would hide the coupling we want to show.)
package main

import (
	"context"
	"errors"
	"flag"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"metastablelab/internal/config"
	"metastablelab/internal/deadline"
	"metastablelab/internal/httpx"
	"metastablelab/internal/logx"
	"metastablelab/internal/metrics"
	"metastablelab/internal/resilience"
	"metastablelab/internal/workqueue"
)

type app struct {
	name     string
	cfg      *config.Holder
	queue    *workqueue.Queue
	work     *workqueue.ServiceTime
	client   *http.Client
	cacheURL string
	dbURL    string
	log      *slog.Logger
	reg      *metrics.Registry

	flight    resilience.Group
	dbBreaker *resilience.Breaker

	// Simulated crash: while now < downUntil the replica refuses everything,
	// like a dead process (connection refused). crashCh is closed when a crash
	// starts, so requests already waiting fail at once, like reset connections.
	downUntil atomic.Int64
	crashMu   sync.Mutex
	crashCh   chan struct{}

	requests, ok, failed               *atomic.Int64
	cacheHits, cacheMisses, cacheErrs  *atomic.Int64
	dbCalls, dbErrors, dbTimeouts      *atomic.Int64
	coalesced, breakerRejected, expiry *atomic.Int64

	// Where a worker's time goes (microseconds, cumulative). Used to check
	// that the synthetic service time, not the runtime, sets capacity.
	workUs, workOvershootUs, cacheUs, dbUs *atomic.Int64
}

// result is what a worker hands back to the waiting HTTP handler.
type result struct {
	status int
	body   string
}

func main() {
	name := flag.String("name", "app", "replica name (for logs/metrics)")
	addr := flag.String("addr", ":18081", "listen address")
	cfgPath := flag.String("config", "configs/system.yaml", "path to system.yaml")
	cacheAddr := flag.String("cache", "http://127.0.0.1:18060", "cache base URL")
	dbAddr := flag.String("db", "http://127.0.0.1:18100", "database base URL (normally via the fault proxy)")
	flag.Parse()

	log := logx.New(*name)
	cfg, err := config.LoadFile(*cfgPath)
	if err != nil {
		log.Error("config", "err", err)
		return
	}
	a := newApp(*name, cfg, *cacheAddr, *dbAddr, log)

	mux := http.NewServeMux()
	mux.HandleFunc("GET /req", a.handleReq)
	mux.HandleFunc("GET /health", a.handleHealth)
	mux.HandleFunc("GET /metrics", a.reg.Handler())
	mux.HandleFunc("POST /admin/config", config.AdminHandler(a.cfg, log, a.apply))
	mux.HandleFunc("POST /admin/reset", a.handleReset)
	mux.HandleFunc("POST /admin/crash", a.handleCrash)
	httpx.Serve(httpx.NewServer(*addr, mux), log)
}

func newApp(name string, cfg *config.Config, cacheURL, dbURL string, log *slog.Logger) *app {
	reg := metrics.NewRegistry(name)
	a := &app{
		name:     name,
		cfg:      config.NewHolder(cfg),
		work:     workqueue.NewServiceTime(cfg.Seed, hashName(name)),
		client:   httpx.NewClient(),
		cacheURL: strings.TrimRight(cacheURL, "/"),
		dbURL:    strings.TrimRight(dbURL, "/"),
		log:      log,
		reg:      reg,

		requests: reg.Counter("requests"), ok: reg.Counter("ok"), failed: reg.Counter("failed"),
		cacheHits: reg.Counter("cache_hits"), cacheMisses: reg.Counter("cache_misses"),
		cacheErrs: reg.Counter("cache_errors"),
		dbCalls:   reg.Counter("db_calls"), dbErrors: reg.Counter("db_errors"),
		dbTimeouts: reg.Counter("db_timeouts"), coalesced: reg.Counter("coalesced"),
		breakerRejected: reg.Counter("db_breaker_rejected"), expiry: reg.Counter("expired_before_db"),
		workUs: reg.Counter("work_us_total"), workOvershootUs: reg.Counter("work_overshoot_us_total"),
		cacheUs: reg.Counter("cache_us_total"), dbUs: reg.Counter("db_us_total"),
	}
	a.dbBreaker = resilience.NewBreaker(breakerConfig(cfg), nil)
	a.crashCh = make(chan struct{})
	a.queue = workqueue.New(queueOptions(cfg))
	a.queue.Register(reg, "queue.")
	reg.Gauge("db_breaker_state", func() float64 { return float64(a.dbBreaker.State()) })
	reg.Gauge("db_breaker_trips", func() float64 { return float64(a.dbBreaker.Trips()) })
	reg.Gauge("down", func() float64 {
		if a.down() {
			return 1
		}
		return 0
	})
	return a
}

func (a *app) apply(c *config.Config) {
	a.queue.SetOptions(queueOptions(c))
	a.dbBreaker.Configure(breakerConfig(c))
}

func queueOptions(c *config.Config) workqueue.Options {
	o := workqueue.Options{Workers: c.App.Workers, Limit: c.App.QueueLimit}
	if c.Mitigations.DeadlinePropagation {
		o.DropExpired = true
		o.MinBudget = config.Ms(c.Policies.Deadline.MinBudgetMs)
	}
	if c.Mitigations.LoadShedding {
		ls := c.Policies.LoadShedding
		o.Limit = ls.AppQueueLimit
		o.CoDel = true
		o.CoDelTarget = config.Ms(ls.CoDelTargetMs)
		o.CoDelInterval = config.Ms(ls.CoDelIntervalMs)
		o.AdaptiveLIFO = ls.AdaptiveLIFO
	}
	return o
}

func breakerConfig(c *config.Config) resilience.BreakerConfig {
	p := c.Policies.CircuitBreaker
	return resilience.BreakerConfig{
		Window: config.Ms(p.WindowMs), MinRequests: p.MinRequests, FailureRatio: p.FailureRatio,
		OpenFor: config.Ms(p.OpenMs), HalfOpenProbes: p.HalfOpenProbes,
	}
}

func (a *app) handleReq(w http.ResponseWriter, r *http.Request) {
	key := r.URL.Query().Get("key")
	if key == "" {
		httpx.WriteError(w, http.StatusBadRequest, "missing key")
		return
	}
	a.requests.Add(1)
	if a.down() {
		httpx.WriteError(w, http.StatusBadGateway, "replica_down")
		return
	}
	crashed := a.crashSignal()
	cfg := a.cfg.Get()

	var dl time.Time
	job := &workqueue.Job{}
	if cfg.Mitigations.DeadlinePropagation {
		dl = deadline.FromRequest(r, time.Now())
		job.Deadline, job.Ctx = dl, r.Context()
	}
	done := make(chan result, 1)
	job.Run = func() { done <- a.process(r.Context(), key, dl) }
	job.Reject = func(reason workqueue.Reason) { done <- result{http.StatusServiceUnavailable, string(reason)} }
	if err := a.queue.Submit(job); err != nil {
		a.failed.Add(1)
		httpx.WriteError(w, http.StatusServiceUnavailable, string(workqueue.ReasonQueueFull))
		return
	}
	select {
	case res := <-done:
		if res.status == http.StatusOK {
			a.ok.Add(1)
			_, _ = w.Write([]byte(res.body))
			return
		}
		a.failed.Add(1)
		httpx.WriteError(w, res.status, res.body)
	case <-crashed:
		httpx.WriteError(w, http.StatusBadGateway, "replica_down")
	case <-r.Context().Done():
		// The caller gave up. Unless deadline propagation is on, the job
		// stays queued and will still be executed: work nobody will use.
	}
}

// process is the work a replica does for one request, on a worker.
func (a *app) process(callerCtx context.Context, key string, dl time.Time) result {
	cfg := a.cfg.Get()
	prop := cfg.Mitigations.DeadlinePropagation
	minBudget := config.Ms(cfg.Policies.Deadline.MinBudgetMs)

	d, err := a.work.Sample(cfg.App.WorkMs, cfg.App.WorkDist)
	if err != nil {
		return result{http.StatusInternalServerError, err.Error()}
	}
	start := time.Now()
	time.Sleep(d) // simulated CPU work: once started, it cannot be interrupted
	slept := time.Since(start)
	a.workUs.Add(slept.Microseconds())
	a.workOvershootUs.Add((slept - d).Microseconds())

	// Check the deadline before each expensive step, not only on arrival.
	if prop && (callerCtx.Err() != nil || deadline.Expired(dl, time.Now(), minBudget)) {
		a.expiry.Add(1)
		return result{http.StatusGatewayTimeout, "expired"}
	}

	cacheStart := time.Now()
	v, hit := a.cacheGet(key, config.Ms(cfg.App.CacheTimeoutMs))
	a.cacheUs.Add(time.Since(cacheStart).Microseconds())
	if hit {
		a.cacheHits.Add(1)
		return result{http.StatusOK, v}
	}
	a.cacheMisses.Add(1)

	// The DB call's lifetime. Baseline: a fixed timeout detached from the
	// caller, so the call keeps going after the caller has left. With
	// propagation: the caller's context and the tighter of the two deadlines.
	parent := context.Background()
	dbDeadline := time.Now().Add(config.Ms(cfg.App.DBTimeoutMs))
	if prop {
		parent = callerCtx
		dbDeadline = deadline.Earliest(dl, dbDeadline)
	}
	ctx, cancel := context.WithDeadline(parent, dbDeadline)
	defer cancel()

	dbStart := time.Now()
	v, status, reason := a.fetch(ctx, cfg, key)
	a.dbUs.Add(time.Since(dbStart).Microseconds())
	if status != http.StatusOK {
		return result{status, reason}
	}
	a.cacheSet(key, v, config.Ms(cfg.App.CacheTimeoutMs))
	return result{http.StatusOK, v}
}

// fetch reads key from the DB, optionally through the circuit breaker and
// the single-flight group.
func (a *app) fetch(ctx context.Context, cfg *config.Config, key string) (string, int, string) {
	var gen uint64
	if cfg.Mitigations.CircuitBreaker {
		var allowed bool
		if allowed, gen = a.dbBreaker.Allow(); !allowed {
			a.breakerRejected.Add(1)
			return "", http.StatusServiceUnavailable, "db_breaker_open"
		}
	}
	query := func() (string, error) { return a.queryDB(ctx, cfg, key) }
	var (
		v      string
		err    error
		shared bool
	)
	if cfg.Mitigations.SingleFlight {
		v, err, shared = a.flight.Do(ctx, key, query)
		if shared {
			a.coalesced.Add(1)
		}
	} else {
		v, err = query()
	}
	if cfg.Mitigations.CircuitBreaker && !shared {
		a.dbBreaker.Record(gen, err == nil)
	}
	switch {
	case err == nil:
		return v, http.StatusOK, ""
	case errors.Is(err, context.DeadlineExceeded):
		a.dbTimeouts.Add(1)
		return "", http.StatusGatewayTimeout, "db_timeout"
	default:
		a.dbErrors.Add(1)
		return "", http.StatusBadGateway, "db_error"
	}
}

var errDBStatus = errors.New("db returned non-200")

func (a *app) queryDB(ctx context.Context, cfg *config.Config, key string) (string, error) {
	a.dbCalls.Add(1)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, a.dbURL+"/query?key="+url.QueryEscape(key), nil)
	if err != nil {
		return "", err
	}
	if cfg.Mitigations.DeadlinePropagation {
		if d, ok := ctx.Deadline(); ok {
			deadline.Set(req, d, time.Now())
		}
	}
	resp, err := a.client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		return "", err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", err
	}
	if resp.StatusCode != http.StatusOK {
		return "", errDBStatus
	}
	return string(body), nil
}

// cacheGet treats any cache error as a miss ("fail open"): a broken cache
// degrades to DB load instead of failing requests outright.
func (a *app) cacheGet(key string, timeout time.Duration) (string, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, a.cacheURL+"/get?key="+url.QueryEscape(key), nil)
	resp, err := a.client.Do(req)
	if err != nil {
		a.cacheErrs.Add(1)
		return "", false
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	return string(body), resp.StatusCode == http.StatusOK
}

func (a *app) cacheSet(key, val string, timeout time.Duration) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, a.cacheURL+"/set?key="+url.QueryEscape(key), strings.NewReader(val))
	resp, err := a.client.Do(req)
	if err != nil {
		a.cacheErrs.Add(1)
		return
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
}

// handleHealth answers the gateway's health checks. With health_in_queue the
// check waits in the same queue as real requests, so it measures what a
// request would experience. That is realistic (most health endpoints share
// the server's threads), and it is also why an overloaded replica gets
// ejected as "dead", which pushes its load onto the others.
func (a *app) handleHealth(w http.ResponseWriter, r *http.Request) {
	if a.down() {
		w.WriteHeader(http.StatusBadGateway)
		return
	}
	if !a.cfg.Get().App.HealthInQueue {
		w.WriteHeader(http.StatusOK)
		return
	}
	done := make(chan bool, 1)
	job := &workqueue.Job{
		Exempt: true,
		Run:    func() { done <- true },
		Reject: func(workqueue.Reason) { done <- false },
	}
	if err := a.queue.Submit(job); err != nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	select {
	case ok := <-done:
		if ok {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusServiceUnavailable)
	case <-r.Context().Done():
	}
}

func (a *app) handleReset(w http.ResponseWriter, _ *http.Request) {
	a.downUntil.Store(0)
	n := a.queue.Flush()
	a.dbBreaker.Reset()
	a.log.Info("queue flushed", "jobs", n)
	httpx.WriteJSON(w, http.StatusOK, map[string]int{"flushed": n})
}

// handleCrash simulates a crash followed by a restart duration_s later.
// While down, the replica refuses requests and health checks (connection
// refused), requests already waiting fail immediately (connections reset),
// and the in-memory queue is lost. Workers that are mid-request finish, but
// nobody receives their result. The fault proxy calls this endpoint: it is
// the lab's single fault-injection control point.
func (a *app) handleCrash(w http.ResponseWriter, r *http.Request) {
	var req struct {
		DurationS float64 `json:"duration_s"`
	}
	if err := httpx.ReadJSON(r, &req); err != nil || req.DurationS <= 0 {
		httpx.WriteError(w, http.StatusBadRequest, "want {duration_s > 0}")
		return
	}
	a.downUntil.Store(time.Now().Add(time.Duration(req.DurationS * float64(time.Second))).UnixNano())
	a.crashMu.Lock()
	close(a.crashCh)
	a.crashCh = make(chan struct{})
	a.crashMu.Unlock()
	n := a.queue.Flush()
	a.dbBreaker.Reset()
	a.log.Warn("crashed", "down_s", req.DurationS, "lost_jobs", n)
	httpx.WriteJSON(w, http.StatusOK, map[string]int{"lost_jobs": n})
}

func (a *app) down() bool { return time.Now().UnixNano() < a.downUntil.Load() }

func (a *app) crashSignal() <-chan struct{} {
	a.crashMu.Lock()
	defer a.crashMu.Unlock()
	return a.crashCh
}

// hashName derives a per-replica RNG stream so replicas do not share
// service-time sequences.
func hashName(s string) uint64 {
	var h uint64 = 1469598103934665603 // FNV-1a
	for i := 0; i < len(s); i++ {
		h ^= uint64(s[i])
		h *= 1099511628211
	}
	return h
}
