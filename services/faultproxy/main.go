// Command faultproxy is the lab's single fault-injection point.
//
// Data plane: it sits in front of the database (app -> faultproxy -> db) and
// can add latency, drop requests, or refuse everything ("down").
// Control plane: a small HTTP API that starts and stops every fault in the
// lab: DB faults, cache flushes, DB slowdowns, and replica crashes.
//
// "Killing" a replica: the proxy tells the replica to crash for N seconds
// (POST /admin/crash). The replica refuses requests and health checks, fails
// the requests it was holding, and loses its queue. When the window ends it
// serves again, and the gateway's health checks bring it back: a restart.
//
// Why the replicas are not behind the proxy's data plane: a retry storm
// pushes about 2,000 attempts/s through the gateway -> app hop, and proxying
// them cost 3 full CPUs (profiled: mostly HTTP/2 frame-flush syscalls). The
// proxy then became a second, unintended bottleneck, so it now proxies only
// the much smaller DB path.
// (Rejected alternative: `docker kill` + restart policy. It needs the Docker
// socket, which is root-equivalent, its timing is not controllable, and it
// would not work with plain local processes.)
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"net/http/httputil"
	"net/url"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"metastablelab/internal/httpx"
	"metastablelab/internal/logx"
	"metastablelab/internal/metrics"
)

// fault is the active fault state of one target. Each kind has its own
// expiry so faults can overlap (e.g. latency on the DB while a replica is down).
type fault struct {
	Latency    time.Duration
	Jitter     time.Duration
	LatencyEnd time.Time
	DropProb   float64
	DropEnd    time.Time
	DownEnd    time.Time
}

type route struct {
	name   string
	listen string
	target *url.URL
	proxy  *httputil.ReverseProxy
	log    *slog.Logger

	mu       sync.Mutex
	f        fault
	inflight map[uint64]context.CancelFunc
	nextID   uint64
	rng      *rand.Rand

	forwarded, refused, dropped, delayed *atomic.Int64
}

func main() {
	control := flag.String("control", ":18000", "control API listen address")
	routes := flag.String("routes", "db=:18100=http://127.0.0.1:18070",
		"comma-separated name=listen=target list of proxied targets")
	replicas := flag.String("replicas",
		"app-1=http://127.0.0.1:18081,app-2=http://127.0.0.1:18082,app-3=http://127.0.0.1:18083,"+
			"app-4=http://127.0.0.1:18084,app-5=http://127.0.0.1:18085",
		"comma-separated name=url list of app replicas that can be crashed")
	cacheURL := flag.String("cache", "http://127.0.0.1:18060", "cache base URL (for flush)")
	seed := flag.Int64("seed", 1, "RNG seed for drop/jitter decisions")
	flag.Parse()

	log := logx.New("faultproxy")
	reg := metrics.NewRegistry("faultproxy")
	rs, err := parseRoutes(*routes, *seed, reg, log)
	if err != nil {
		log.Error("routes", "err", err)
		return
	}
	for _, rt := range rs {
		srv := httpx.NewServer(rt.listen, rt)
		go func(rt *route) {
			log.Info("proxying", "target", rt.name, "listen", rt.listen, "to", rt.target.String())
			if err := srv.ListenAndServe(); err != nil {
				log.Error("route listener failed", "target", rt.name, "err", err)
			}
		}(rt)
	}
	reps, err := parseReplicas(*replicas)
	if err != nil {
		log.Error("replicas", "err", err)
		return
	}
	c := &controller{routes: rs, replicas: reps, cacheURL: strings.TrimRight(*cacheURL, "/"),
		admin: httpx.NewHTTP1Client(2 * time.Second), log: log, crashes: map[string]time.Time{}}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /fault", c.handleFault)
	mux.HandleFunc("POST /fault/cache_flush", c.handleCacheFlush)
	mux.HandleFunc("POST /fault/db_slowdown", c.handleDBSlowdown)
	mux.HandleFunc("POST /fault/clear", c.handleClear)
	mux.HandleFunc("POST /admin/reset", c.handleClear)
	mux.HandleFunc("GET /faults", c.handleList)
	httpx.RegisterPprof(mux)
	mux.HandleFunc("GET /metrics", reg.Handler())
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	httpx.Serve(httpx.NewServer(*control, mux), log)
}

func parseRoutes(spec string, seed int64, reg *metrics.Registry, log *slog.Logger) (map[string]*route, error) {
	out := map[string]*route{}
	transport := httpx.NewClient().Transport
	for i, part := range strings.Split(spec, ",") {
		fields := strings.SplitN(strings.TrimSpace(part), "=", 3)
		if len(fields) != 3 {
			return nil, fmt.Errorf("bad route %q, want name=listen=target", part)
		}
		target, err := url.Parse(fields[2])
		if err != nil {
			return nil, fmt.Errorf("route %q: %w", fields[0], err)
		}
		rt := &route{
			name: fields[0], listen: fields[1], target: target, log: log,
			inflight:  map[uint64]context.CancelFunc{},
			rng:       rand.New(rand.NewPCG(uint64(seed), uint64(i))),
			forwarded: reg.Counter(fields[0] + ".forwarded"), refused: reg.Counter(fields[0] + ".refused_down"),
			dropped: reg.Counter(fields[0] + ".dropped"), delayed: reg.Counter(fields[0] + ".delayed"),
		}
		rt.proxy = &httputil.ReverseProxy{
			Rewrite:   func(pr *httputil.ProxyRequest) { pr.SetURL(target) },
			Transport: transport,
			// Always answer: if a handler returned without writing, net/http
			// would send an empty 200, and an aborted request would look
			// like a success.
			ErrorHandler: func(w http.ResponseWriter, _ *http.Request, _ error) {
				reason := "proxy_error"
				if rt.isDown(time.Now()) {
					reason = "replica_down"
				}
				httpx.WriteError(w, http.StatusBadGateway, reason)
			},
		}
		reg.Gauge(rt.name+".inflight", func() float64 { rt.mu.Lock(); defer rt.mu.Unlock(); return float64(len(rt.inflight)) })
		reg.Gauge(rt.name+".down", func() float64 { return b2f(rt.isDown(time.Now())) })
		reg.Gauge(rt.name+".latency_ms", func() float64 {
			f := rt.snapshot()
			if time.Now().Before(f.LatencyEnd) {
				return float64(f.Latency.Milliseconds())
			}
			return 0
		})
		out[rt.name] = rt
	}
	return out, nil
}

func (rt *route) snapshot() fault {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	return rt.f
}

func (rt *route) isDown(now time.Time) bool { return now.Before(rt.snapshot().DownEnd) }

func (rt *route) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	now := time.Now()
	f := rt.snapshot()
	if now.Before(f.DownEnd) {
		rt.refused.Add(1)
		httpx.WriteError(w, http.StatusBadGateway, "replica_down")
		return
	}
	if now.Before(f.DropEnd) && rt.float() < f.DropProb {
		rt.dropped.Add(1)
		httpx.WriteError(w, http.StatusBadGateway, "dropped")
		return
	}
	if now.Before(f.LatencyEnd) {
		d := f.Latency
		if f.Jitter > 0 {
			d += time.Duration(rt.float() * float64(f.Jitter))
		}
		rt.delayed.Add(1)
		t := time.NewTimer(d)
		select {
		case <-t.C:
		case <-r.Context().Done():
			t.Stop()
			return // caller gave up during the injected delay
		}
	}
	ctx, cancel := context.WithCancel(r.Context())
	id := rt.track(cancel)
	defer rt.untrack(id)
	defer cancel()
	rt.forwarded.Add(1)
	rt.proxy.ServeHTTP(w, r.WithContext(ctx))
}

func (rt *route) float() float64 {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	return rt.rng.Float64()
}

func (rt *route) track(cancel context.CancelFunc) uint64 {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	rt.nextID++
	rt.inflight[rt.nextID] = cancel
	return rt.nextID
}

func (rt *route) untrack(id uint64) {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	delete(rt.inflight, id)
}

// abortInflight cancels every request currently proxied to this target,
// like connections being reset when a process dies.
func (rt *route) abortInflight() int {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	for _, cancel := range rt.inflight {
		cancel()
	}
	return len(rt.inflight)
}

type controller struct {
	routes   map[string]*route
	replicas map[string]string // name -> base URL, for crash/restart
	cacheURL string
	admin    *http.Client
	log      *slog.Logger

	mu      sync.Mutex
	crashes map[string]time.Time // replica -> restart time (for GET /faults)
}

type faultRequest struct {
	Target    string  `json:"target"`
	Kind      string  `json:"kind"` // latency | drop | down
	LatencyMs float64 `json:"latency_ms"`
	JitterMs  float64 `json:"jitter_ms"`
	Prob      float64 `json:"prob"`
	DurationS float64 `json:"duration_s"`
}

func (c *controller) handleFault(w http.ResponseWriter, r *http.Request) {
	var req faultRequest
	if err := httpx.ReadJSON(r, &req); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	if req.DurationS <= 0 {
		httpx.WriteError(w, http.StatusBadRequest, "duration_s must be > 0")
		return
	}
	if base, ok := c.replicas[req.Target]; ok {
		c.crashReplica(w, r, req, base)
		return
	}
	rt, ok := c.routes[req.Target]
	if !ok {
		httpx.WriteError(w, http.StatusNotFound, "unknown target "+req.Target)
		return
	}
	end := time.Now().Add(time.Duration(req.DurationS * float64(time.Second)))
	rt.mu.Lock()
	switch req.Kind {
	case "latency":
		rt.f.Latency = time.Duration(req.LatencyMs * float64(time.Millisecond))
		rt.f.Jitter = time.Duration(req.JitterMs * float64(time.Millisecond))
		rt.f.LatencyEnd = end
	case "drop":
		rt.f.DropProb, rt.f.DropEnd = req.Prob, end
	case "down":
		rt.f.DownEnd = end
	default:
		rt.mu.Unlock()
		httpx.WriteError(w, http.StatusBadRequest, "kind must be latency|drop|down")
		return
	}
	rt.mu.Unlock()
	if req.Kind == "down" {
		aborted := rt.abortInflight()
		c.log.Warn("target down", "target", rt.name, "duration_s", req.DurationS, "aborted_inflight", aborted)
	} else {
		c.log.Warn("fault injected", "target", rt.name, "kind", req.Kind, "latency_ms", req.LatencyMs,
			"prob", req.Prob, "duration_s", req.DurationS)
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// crashReplica makes an app replica crash and restart after duration_s.
// Latency and drop faults need the data plane, which replicas are not on.
func (c *controller) crashReplica(w http.ResponseWriter, r *http.Request, req faultRequest, base string) {
	if req.Kind != "down" {
		httpx.WriteError(w, http.StatusBadRequest, "replicas support kind=down only (crash + restart)")
		return
	}
	body := map[string]float64{"duration_s": req.DurationS}
	if err := httpx.PostJSON(r.Context(), c.admin, base+"/admin/crash", body); err != nil {
		httpx.WriteError(w, http.StatusBadGateway, err.Error())
		return
	}
	c.mu.Lock()
	c.crashes[req.Target] = time.Now().Add(time.Duration(req.DurationS * float64(time.Second)))
	c.mu.Unlock()
	c.log.Warn("replica crashed", "target", req.Target, "restart_after_s", req.DurationS)
	httpx.WriteJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func parseReplicas(spec string) (map[string]string, error) {
	out := map[string]string{}
	if strings.TrimSpace(spec) == "" {
		return out, nil
	}
	for _, part := range strings.Split(spec, ",") {
		name, u, ok := strings.Cut(strings.TrimSpace(part), "=")
		if !ok || name == "" || u == "" {
			return nil, fmt.Errorf("bad replica %q, want name=url", part)
		}
		out[name] = strings.TrimRight(u, "/")
	}
	return out, nil
}

func (c *controller) handleCacheFlush(w http.ResponseWriter, r *http.Request) {
	if err := httpx.PostJSON(r.Context(), c.admin, c.cacheURL+"/admin/flush", nil); err != nil {
		httpx.WriteError(w, http.StatusBadGateway, err.Error())
		return
	}
	c.log.Warn("cache flushed")
	httpx.WriteJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (c *controller) handleDBSlowdown(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Factor    float64 `json:"factor"`
		DurationS float64 `json:"duration_s"`
	}
	if err := httpx.ReadJSON(r, &req); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	db, ok := c.routes["db"]
	if !ok {
		httpx.WriteError(w, http.StatusNotFound, "no db route configured")
		return
	}
	if err := httpx.PostJSON(r.Context(), c.admin, db.target.String()+"/admin/slowdown", req); err != nil {
		httpx.WriteError(w, http.StatusBadGateway, err.Error())
		return
	}
	c.log.Warn("db slowdown", "factor", req.Factor, "duration_s", req.DurationS)
	httpx.WriteJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (c *controller) handleClear(w http.ResponseWriter, _ *http.Request) {
	for _, rt := range c.routes {
		rt.mu.Lock()
		rt.f = fault{}
		rt.mu.Unlock()
	}
	c.mu.Lock()
	c.crashes = map[string]time.Time{}
	c.mu.Unlock()
	c.log.Info("faults cleared")
	httpx.WriteJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (c *controller) handleList(w http.ResponseWriter, _ *http.Request) {
	now := time.Now()
	type active struct {
		Target string  `json:"target"`
		Kind   string  `json:"kind"`
		LeftS  float64 `json:"remaining_s"`
	}
	var out []active
	for name, rt := range c.routes {
		f := rt.snapshot()
		add := func(kind string, end time.Time) {
			if now.Before(end) {
				out = append(out, active{name, kind, end.Sub(now).Seconds()})
			}
		}
		add("latency", f.LatencyEnd)
		add("drop", f.DropEnd)
		add("down", f.DownEnd)
	}
	c.mu.Lock()
	for name, end := range c.crashes {
		if now.Before(end) {
			out = append(out, active{name, "down", end.Sub(now).Seconds()})
		}
	}
	c.mu.Unlock()
	sort.Slice(out, func(i, j int) bool { return out[i].Target < out[j].Target })
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"active": out})
}

func b2f(b bool) float64 {
	if b {
		return 1
	}
	return 0
}
