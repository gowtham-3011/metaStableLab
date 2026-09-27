// Command gateway is the load balancer in front of the app replicas.
//
// It does four things that matter for metastability:
//  1. Round-robin over replicas that pass health checks.
//  2. Ejects replicas that fail consecutive health checks. Under overload
//     this is a feedback loop: a busy replica fails its check, gets ejected,
//     its load moves to the survivors, and they fail their checks too.
//  3. Retries failed attempts on another replica. The gateway's retries
//     multiply with the client's (3 x 2 = up to 6 app attempts per user
//     request): the retry-amplification loop.
//  4. Optionally propagates deadlines and enforces a retry budget.
//
// The gateway always stops working on a request when its client
// disconnects (r.Context() is cancelled), as real proxies such as Envoy do.
// What it does not do in the baseline is tell the app how much time is
// left, so the app cannot know that queued work is already useless.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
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
)

type upstream struct {
	idx     int
	name    string
	url     string
	healthy atomic.Bool
	flight  atomic.Int64 // in-flight attempts to this replica
}

type gateway struct {
	cfg    *config.Holder
	ups    []*upstream
	client *http.Client
	budget *resilience.RetryBudget
	rr     atomic.Uint64
	log    *slog.Logger
	reg    *metrics.Registry

	rngMu sync.Mutex
	rng   *rand.Rand

	requests, attempts, retries, ok, failed *atomic.Int64
	noUpstream, budgetDenied, panicked      *atomic.Int64
	ejections, restorations                 *atomic.Int64
}

func main() {
	addr := flag.String("addr", ":18080", "listen address")
	cfgPath := flag.String("config", "configs/system.yaml", "path to system.yaml")
	upstreams := flag.String("upstreams",
		"app-1=http://127.0.0.1:18081,app-2=http://127.0.0.1:18082,app-3=http://127.0.0.1:18083,"+
			"app-4=http://127.0.0.1:18084,app-5=http://127.0.0.1:18085",
		"comma-separated name=url list of ALL provisioned replicas, in order")
	flag.Parse()

	log := logx.New("gateway")
	cfg, err := config.LoadFile(*cfgPath)
	if err != nil {
		log.Error("config", "err", err)
		return
	}
	ups, err := parseUpstreams(*upstreams)
	if err != nil {
		log.Error("upstreams", "err", err)
		return
	}
	if len(ups) < cfg.Gateway.ReplicasProvisioned {
		log.Error("fewer upstreams than gateway.replicas_provisioned",
			"upstreams", len(ups), "provisioned", cfg.Gateway.ReplicasProvisioned)
		return
	}
	g := newGateway(cfg, ups, log)
	for _, u := range g.ups {
		go g.healthLoop(u)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /req", g.handleReq)
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("GET /metrics", g.reg.Handler())
	mux.HandleFunc("POST /admin/config", config.AdminHandler(g.cfg, log, func(c *config.Config) {
		p := c.Policies.RetryBudget
		g.budget.Configure(p.Ratio, p.Burst)
	}))
	mux.HandleFunc("POST /admin/reset", g.handleReset)
	httpx.RegisterPprof(mux)
	httpx.Serve(httpx.NewServer(*addr, mux), log)
}

func parseUpstreams(s string) ([]*upstream, error) {
	var ups []*upstream
	for i, part := range strings.Split(s, ",") {
		name, u, ok := strings.Cut(strings.TrimSpace(part), "=")
		if !ok || name == "" || u == "" {
			return nil, fmt.Errorf("bad upstream %q, want name=url", part)
		}
		up := &upstream{idx: i, name: name, url: strings.TrimRight(u, "/")}
		up.healthy.Store(true)
		ups = append(ups, up)
	}
	return ups, nil
}

func newGateway(cfg *config.Config, ups []*upstream, log *slog.Logger) *gateway {
	reg := metrics.NewRegistry("gateway")
	g := &gateway{
		cfg: config.NewHolder(cfg), ups: ups, client: httpx.NewClient(), log: log, reg: reg,
		budget: resilience.NewRetryBudget(cfg.Policies.RetryBudget.Ratio, cfg.Policies.RetryBudget.Burst),
		rng:    rand.New(rand.NewPCG(uint64(cfg.Seed), 0x9a7e)),

		requests: reg.Counter("requests"), attempts: reg.Counter("attempts"),
		retries: reg.Counter("retries"), ok: reg.Counter("ok"), failed: reg.Counter("failed"),
		noUpstream: reg.Counter("no_healthy_upstream"), budgetDenied: reg.Counter("budget_denied"),
		panicked:  reg.Counter("panic_routed"),
		ejections: reg.Counter("health_ejections"), restorations: reg.Counter("health_restorations"),
	}
	reg.Gauge("replicas_active", func() float64 { return float64(g.cfg.Get().Gateway.ReplicasActive) })
	reg.Gauge("healthy_active", func() float64 {
		n := 0
		for _, u := range g.active() {
			if u.healthy.Load() {
				n++
			}
		}
		return float64(n)
	})
	reg.Gauge("budget_tokens", func() float64 { return g.budget.Tokens() })
	for _, u := range ups {
		u := u
		reg.Gauge("healthy."+u.name, func() float64 { return b2f(u.healthy.Load()) })
		reg.Gauge("inflight."+u.name, func() float64 { return float64(u.flight.Load()) })
	}
	return g
}

func (g *gateway) active() []*upstream {
	n := g.cfg.Get().Gateway.ReplicasActive
	if n > len(g.ups) {
		n = len(g.ups)
	}
	return g.ups[:n]
}

// pick chooses the next active replica round-robin, preferring healthy ones
// this request has not tried yet.
//
// Panic mode (Envoy's term): if fewer than panic_threshold of the active
// replicas are healthy, health is ignored and traffic is spread over all of
// them. Production load balancers do this (Envoy defaults to 50%, AWS ALB
// "fails open") because trusting health checks when most of the fleet
// looks dead usually means concentrating ALL traffic on the last survivor.
// With panic_threshold = 0 the gateway fails closed instead ("no healthy
// upstream", like a Kubernetes Service with no ready endpoints), which
// sheds load as a side effect; the lab compares both behaviours.
func (g *gateway) pick(cfg *config.Config, tried []bool) *upstream {
	act := g.active()
	healthy := 0
	for _, u := range act {
		if u.healthy.Load() {
			healthy++
		}
	}
	panic := float64(healthy) < cfg.Gateway.PanicThreshold*float64(len(act))
	if panic {
		g.panicked.Add(1)
	}
	start := int(g.rr.Add(1))
	var fallback *upstream
	for i := 0; i < len(act); i++ {
		u := act[(start+i)%len(act)]
		if !panic && !u.healthy.Load() {
			continue
		}
		if !tried[u.idx] {
			return u
		}
		if fallback == nil {
			fallback = u
		}
	}
	return fallback
}

func (g *gateway) handleReq(w http.ResponseWriter, r *http.Request) {
	g.requests.Add(1)
	cfg := g.cfg.Get()
	key := r.URL.Query().Get("key")

	ctx := r.Context()
	var dl time.Time
	if cfg.Mitigations.DeadlinePropagation {
		if dl = deadline.FromRequest(r, time.Now()); !dl.IsZero() {
			var cancel context.CancelFunc
			ctx, cancel = context.WithDeadline(ctx, dl)
			defer cancel()
		}
	}
	useBudget := cfg.Mitigations.RetryBudget
	if useBudget {
		g.budget.OnRequest()
	}

	tried := make([]bool, len(g.ups))
	status, reason := http.StatusServiceUnavailable, "no_attempt"
	for attempt := 1; attempt <= cfg.Gateway.MaxAttempts; attempt++ {
		if attempt > 1 {
			if useBudget && !g.budget.TryRetry() {
				g.budgetDenied.Add(1)
				break
			}
			if cfg.Mitigations.BackoffJitter && !g.sleep(ctx, g.backoff(cfg, attempt-1)) {
				g.abandon(w)
				return
			}
			g.retries.Add(1)
		}
		up := g.pick(cfg, tried)
		if up == nil {
			g.noUpstream.Add(1)
			status, reason = http.StatusServiceUnavailable, "no_healthy_upstream"
			break // fail fast: retrying cannot help if nothing is healthy
		}
		tried[up.idx] = true
		g.attempts.Add(1)
		var body string
		status, body = g.forward(ctx, cfg, up, key)
		if status == http.StatusOK {
			g.ok.Add(1)
			_, _ = w.Write([]byte(body))
			return
		}
		reason = body
		if ctx.Err() != nil {
			g.abandon(w)
			return
		}
	}
	g.failed.Add(1)
	httpx.WriteError(w, status, reason)
}

// abandon ends a request whose client left or whose deadline passed. It
// must still write a status: if a handler returns without writing, net/http
// sends an empty 200 OK, and a client that is still waiting would count a
// request that was never served as a success.
func (g *gateway) abandon(w http.ResponseWriter) {
	g.failed.Add(1)
	httpx.WriteError(w, http.StatusGatewayTimeout, "deadline")
}

// forward makes one attempt against one replica with the per-try timeout.
func (g *gateway) forward(ctx context.Context, cfg *config.Config, up *upstream, key string) (int, string) {
	tctx, cancel := context.WithTimeout(ctx, config.Ms(cfg.Gateway.AttemptTimeoutMs))
	defer cancel()
	up.flight.Add(1)
	defer up.flight.Add(-1)

	req, err := http.NewRequestWithContext(tctx, http.MethodGet, up.url+"/req?key="+url.QueryEscape(key), nil)
	if err != nil {
		return http.StatusInternalServerError, err.Error()
	}
	if cfg.Mitigations.DeadlinePropagation {
		d, _ := tctx.Deadline()
		deadline.Set(req, d, time.Now())
	}
	resp, err := g.client.Do(req)
	if err != nil {
		if tctx.Err() != nil {
			return http.StatusGatewayTimeout, "upstream_timeout"
		}
		return http.StatusBadGateway, "upstream_error"
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return http.StatusGatewayTimeout, "upstream_timeout"
	}
	if resp.StatusCode != http.StatusOK {
		return resp.StatusCode, errorReason(body, resp.StatusCode)
	}
	return resp.StatusCode, string(body)
}

// errorReason extracts {"error": "..."} from an upstream error body so the
// client sees the root cause (e.g. "queue_full") rather than raw JSON.
func errorReason(body []byte, status int) string {
	var e struct {
		Error string `json:"error"`
	}
	if json.Unmarshal(body, &e) == nil && e.Error != "" {
		return e.Error
	}
	return fmt.Sprintf("http_%d", status)
}

func (g *gateway) backoff(cfg *config.Config, retry int) time.Duration {
	g.rngMu.Lock()
	defer g.rngMu.Unlock()
	p := cfg.Policies.Backoff
	return resilience.FullJitter(retry, config.Ms(p.BaseMs), config.Ms(p.CapMs), g.rng.Float64)
}

// sleep waits for d unless ctx ends first; it reports whether d elapsed.
func (g *gateway) sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// healthLoop actively checks one replica. Thresholds add hysteresis so one
// slow check does not eject a replica, but they also mean an ejected
// replica stays out for at least healthy_threshold * interval.
func (g *gateway) healthLoop(u *upstream) {
	okStreak, failStreak := 0, 0
	for {
		hc := g.cfg.Get().Gateway.HealthCheck
		time.Sleep(config.Ms(hc.IntervalMs))
		if g.check(u, config.Ms(hc.TimeoutMs)) {
			okStreak, failStreak = okStreak+1, 0
			if !u.healthy.Load() && okStreak >= hc.HealthyThreshold {
				u.healthy.Store(true)
				g.restorations.Add(1)
				g.log.Info("replica restored", "replica", u.name)
			}
		} else {
			okStreak, failStreak = 0, failStreak+1
			if u.healthy.Load() && failStreak >= hc.UnhealthyThreshold {
				u.healthy.Store(false)
				g.ejections.Add(1)
				g.log.Warn("replica ejected", "replica", u.name)
			}
		}
	}
}

func (g *gateway) check(u *upstream, timeout time.Duration) bool {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, u.url+"/health", nil)
	resp, err := g.client.Do(req)
	if err != nil {
		return false
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	return resp.StatusCode == http.StatusOK
}

func (g *gateway) handleReset(w http.ResponseWriter, _ *http.Request) {
	for _, u := range g.ups {
		u.healthy.Store(true)
	}
	g.budget.Reset()
	g.log.Info("reset")
	httpx.WriteJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func b2f(b bool) float64 {
	if b {
		return 1
	}
	return 0
}
