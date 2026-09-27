// Command loadgen is the lab's client population: an open-loop Poisson load
// generator with a configurable retry policy (see run.go for why open-loop).
//
// Control API:
//
//	POST /run    {run_id, seed, duration_s, base_rate, segments, drain_s, record}
//	POST /live   {rate}                    start or retune continuous load
//	POST /spike  {multiplier, duration_s}  live mode only
//	POST /stop
//	GET  /status
//	GET  /stats?since=<unix>               per-second client metrics (dashboard)
//	GET  /metrics                          counters, same format as other services
package main

import (
	"flag"
	"log/slog"
	"net/http"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"metastablelab/internal/config"
	"metastablelab/internal/httpx"
	"metastablelab/internal/logx"
	"metastablelab/internal/metrics"
	"metastablelab/internal/resilience"
)

type loadgen struct {
	cfg        *config.Holder
	target     string
	resultsDir string
	client     *http.Client
	live       *liveStats
	reg        *metrics.Registry
	log        *slog.Logger

	mu  sync.Mutex
	cur *run
}

func main() {
	addr := flag.String("addr", ":18090", "control API listen address")
	cfgPath := flag.String("config", "configs/system.yaml", "path to system.yaml")
	target := flag.String("target", "http://127.0.0.1:18080", "gateway base URL")
	resultsDir := flag.String("results", "results", "directory for raw run output")
	flag.Parse()

	log := logx.New("loadgen")
	cfg, err := config.LoadFile(*cfgPath)
	if err != nil {
		log.Error("config", "err", err)
		return
	}
	lg := &loadgen{
		cfg: config.NewHolder(cfg), target: strings.TrimRight(*target, "/"),
		resultsDir: *resultsDir, client: httpx.NewClient(), live: newLiveStats(),
		reg: metrics.NewRegistry("loadgen"), log: log,
	}
	lg.reg.Gauge("inflight", func() float64 {
		if r := lg.current(); r != nil {
			return float64(r.inflight.Load())
		}
		return 0
	})
	lg.reg.Gauge("sent", func() float64 {
		if r := lg.current(); r != nil {
			return float64(r.sent.Load())
		}
		return 0
	})

	mux := http.NewServeMux()
	mux.HandleFunc("POST /run", lg.handleRun)
	mux.HandleFunc("POST /live", lg.handleLive)
	mux.HandleFunc("POST /spike", lg.handleSpike)
	mux.HandleFunc("POST /stop", lg.handleStop)
	mux.HandleFunc("GET /status", lg.handleStatus)
	mux.HandleFunc("GET /stats", lg.handleStats)
	mux.HandleFunc("GET /metrics", lg.reg.Handler())
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("POST /admin/config", config.AdminHandler(lg.cfg, log, nil))
	httpx.Serve(httpx.NewServer(*addr, mux), log)
}

func (lg *loadgen) current() *run {
	lg.mu.Lock()
	defer lg.mu.Unlock()
	return lg.cur
}

var runIDPattern = regexp.MustCompile(`^[A-Za-z0-9._-]{1,128}$`)

// start launches a run unless one is already active.
func (lg *loadgen) start(spec runSpec) (*run, int, string) {
	lg.mu.Lock()
	defer lg.mu.Unlock()
	if lg.cur != nil && lg.cur.state.Load() != "done" {
		return nil, http.StatusConflict, "a run is already active; POST /stop first"
	}
	cfg := lg.cfg.Get()
	p, b := cfg.Policies.RetryBudget, cfg.Policies.CircuitBreaker
	r := &run{
		spec:   spec,
		budget: resilience.NewRetryBudget(p.Ratio, p.Burst),
		breaker: resilience.NewBreaker(resilience.BreakerConfig{
			Window: config.Ms(b.WindowMs), MinRequests: b.MinRequests, FailureRatio: b.FailureRatio,
			OpenFor: config.Ms(b.OpenMs), HalfOpenProbes: b.HalfOpenProbes,
		}, nil),
		baseRate: spec.BaseRate,
	}
	if spec.Record {
		reqs, atts, err := openSinks(lg.resultsDir, spec.RunID)
		if err != nil {
			return nil, http.StatusInternalServerError, err.Error()
		}
		r.reqs, r.atts = reqs, atts
	}
	// Start slightly in the future so the first arrivals are not "late".
	r.start = time.Now().Add(50 * time.Millisecond)
	if spec.Record {
		if err := writeMeta(lg.resultsDir, r); err != nil {
			lg.log.Warn("writing loadgen_meta.json", "err", err)
		}
	}
	r.state.Store("running")
	lg.cur = r
	go lg.generate(r)
	lg.log.Info("run started", "run_id", spec.RunID, "duration_s", spec.DurationS,
		"base_rate", spec.BaseRate, "segments", len(spec.Segments), "record", spec.Record,
		"dir", filepath.Join(lg.resultsDir, "runs", spec.RunID))
	return r, http.StatusOK, ""
}

func (lg *loadgen) handleRun(w http.ResponseWriter, r *http.Request) {
	var spec runSpec
	if err := httpx.ReadJSON(r, &spec); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	if !runIDPattern.MatchString(spec.RunID) {
		httpx.WriteError(w, http.StatusBadRequest, "run_id must match "+runIDPattern.String())
		return
	}
	if spec.DurationS <= 0 {
		httpx.WriteError(w, http.StatusBadRequest, "duration_s must be > 0 (use /live for continuous load)")
		return
	}
	if spec.DrainS <= 0 {
		spec.DrainS = 5
	}
	run, status, msg := lg.start(spec)
	if run == nil {
		httpx.WriteError(w, status, msg)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"run_id": spec.RunID, "start_unix": unix(run.start)})
}

func (lg *loadgen) handleLive(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Rate float64 `json:"rate"`
	}
	if err := httpx.ReadJSON(r, &req); err != nil || req.Rate < 0 {
		httpx.WriteError(w, http.StatusBadRequest, "want {rate >= 0}")
		return
	}
	if cur := lg.current(); cur != nil && cur.spec.DurationS == 0 && cur.state.Load() == "running" {
		cur.mu.Lock()
		cur.baseRate = req.Rate
		cur.mu.Unlock()
		httpx.WriteJSON(w, http.StatusOK, map[string]any{"status": "retuned", "rate": req.Rate})
		return
	}
	spec := runSpec{RunID: "live", Seed: lg.cfg.Get().Seed, BaseRate: req.Rate, DrainS: 2}
	if _, status, msg := lg.start(spec); status != http.StatusOK {
		httpx.WriteError(w, status, msg)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"status": "started", "rate": req.Rate})
}

func (lg *loadgen) handleSpike(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Multiplier float64 `json:"multiplier"`
		DurationS  float64 `json:"duration_s"`
	}
	if err := httpx.ReadJSON(r, &req); err != nil || req.Multiplier <= 0 || req.DurationS <= 0 {
		httpx.WriteError(w, http.StatusBadRequest, "want {multiplier > 0, duration_s > 0}")
		return
	}
	cur := lg.current()
	if cur == nil || cur.spec.DurationS != 0 || cur.state.Load() != "running" {
		httpx.WriteError(w, http.StatusConflict, "spikes need live mode (POST /live first); scheduled runs encode spikes as segments")
		return
	}
	cur.mu.Lock()
	cur.spikeMult = req.Multiplier
	cur.spikeUntil = time.Now().Add(secs(req.DurationS))
	cur.mu.Unlock()
	lg.log.Warn("spike", "multiplier", req.Multiplier, "duration_s", req.DurationS)
	httpx.WriteJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (lg *loadgen) handleStop(w http.ResponseWriter, _ *http.Request) {
	if cur := lg.current(); cur != nil {
		cur.stopped.Store(true)
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]string{"status": "stopping"})
}

func (lg *loadgen) handleStatus(w http.ResponseWriter, _ *http.Request) {
	cur := lg.current()
	if cur == nil {
		httpx.WriteJSON(w, http.StatusOK, map[string]any{"state": "idle"})
		return
	}
	cur.mu.Lock()
	rate := cur.baseRate
	cur.mu.Unlock()
	httpx.WriteJSON(w, http.StatusOK, map[string]any{
		"state": cur.state.Load(), "run_id": cur.spec.RunID, "start_unix": unix(cur.start),
		"elapsed_s": time.Since(cur.start).Seconds(), "sent": cur.sent.Load(),
		"inflight": cur.inflight.Load(), "live": cur.spec.DurationS == 0, "base_rate": rate,
	})
}

func (lg *loadgen) handleStats(w http.ResponseWriter, r *http.Request) {
	since, _ := strconv.ParseInt(r.URL.Query().Get("since"), 10, 64)
	httpx.WriteJSON(w, http.StatusOK, map[string]any{
		"deadline_ms": lg.cfg.Get().Client.DeadlineMs,
		"seconds":     lg.live.view(since),
	})
}

func unix(t time.Time) float64 { return float64(t.UnixNano()) / 1e9 }
