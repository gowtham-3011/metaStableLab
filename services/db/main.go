// Command db is a capacity-limited "database": a bounded number of
// concurrent query slots, a configurable service time and a bounded queue.
//
//	capacity (queries/s) = slots / mean service time
//
// That makes the bottleneck a known, configurable number, which is what an
// experiment needs. A real database has many more ways to be slow, but for
// overload they all come down to the same thing: a fixed amount of
// concurrent work it can do well, and a queue in front of it.
package main

import (
	"flag"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"metastablelab/internal/config"
	"metastablelab/internal/deadline"
	"metastablelab/internal/httpx"
	"metastablelab/internal/logx"
	"metastablelab/internal/metrics"
	"metastablelab/internal/workqueue"
)

type server struct {
	cfg   *config.Holder
	queue *workqueue.Queue
	svc   *workqueue.ServiceTime
	reg   *metrics.Registry
	log   *slog.Logger

	mu         sync.Mutex
	slowFactor float64   // service-time multiplier during a "slow DB" episode
	slowUntil  time.Time // when the episode ends
}

func main() {
	addr := flag.String("addr", ":18070", "listen address")
	cfgPath := flag.String("config", "configs/system.yaml", "path to system.yaml")
	flag.Parse()

	log := logx.New("db")
	cfg, err := config.LoadFile(*cfgPath)
	if err != nil {
		log.Error("config", "err", err)
		return
	}
	s := &server{
		cfg: config.NewHolder(cfg),
		svc: workqueue.NewServiceTime(cfg.Seed, 0xdb),
		reg: metrics.NewRegistry("db"),
		log: log,
	}
	s.queue = workqueue.New(queueOptions(cfg))
	s.queue.Register(s.reg, "queue.")
	s.reg.Gauge("slowdown_factor", func() float64 { return s.factor(time.Now()) })
	s.reg.Gauge("capacity_qps", func() float64 {
		c := s.cfg.Get()
		return float64(c.DB.Slots) / (c.DB.ServiceMs * s.factor(time.Now()) / 1000)
	})

	mux := http.NewServeMux()
	mux.HandleFunc("GET /query", s.handleQuery)
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("GET /metrics", s.reg.Handler())
	mux.HandleFunc("POST /admin/config", config.AdminHandler(s.cfg, log, func(c *config.Config) {
		s.queue.SetOptions(queueOptions(c))
	}))
	mux.HandleFunc("POST /admin/reset", s.handleReset)
	mux.HandleFunc("POST /admin/crash", s.handleReset) // a crash loses queued queries
	mux.HandleFunc("POST /admin/slowdown", s.handleSlowdown)
	httpx.Serve(httpx.NewServer(*addr, mux), log)
}

// queueOptions maps the config onto the work queue. With load shedding on,
// the queue is short and time-bounded; with deadline propagation on, work
// whose caller has given up is skipped.
func queueOptions(c *config.Config) workqueue.Options {
	o := workqueue.Options{Workers: c.DB.Slots, Limit: c.DB.QueueLimit}
	if c.Mitigations.DeadlinePropagation {
		o.DropExpired = true
		o.MinBudget = config.Ms(c.Policies.Deadline.MinBudgetMs)
	}
	if c.Mitigations.LoadShedding {
		ls := c.Policies.LoadShedding
		o.Limit = ls.DBQueueLimit
		o.CoDel = true
		o.CoDelTarget = config.Ms(ls.CoDelTargetMs)
		o.CoDelInterval = config.Ms(ls.CoDelIntervalMs)
		o.AdaptiveLIFO = ls.AdaptiveLIFO
	}
	return o
}

func (s *server) factor(now time.Time) float64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	if now.Before(s.slowUntil) {
		return s.slowFactor
	}
	return 1
}

func (s *server) handleQuery(w http.ResponseWriter, r *http.Request) {
	key := r.URL.Query().Get("key")
	if key == "" {
		httpx.WriteError(w, http.StatusBadRequest, "missing key")
		return
	}
	cfg := s.cfg.Get()
	job := &workqueue.Job{}
	if cfg.Mitigations.DeadlinePropagation {
		// Only a deadline-aware DB looks at the caller at all. The baseline
		// DB behaves like most real ones: once a query is accepted it runs
		// to completion, even if the client disconnected long ago.
		job.Deadline = deadline.FromRequest(r, time.Now())
		job.Ctx = r.Context()
	}

	type result struct {
		status int
		body   string
	}
	done := make(chan result, 1) // buffered: the worker never blocks on a gone caller
	job.Run = func() {
		c := s.cfg.Get()
		d, err := s.svc.Sample(c.DB.ServiceMs*s.factor(time.Now()), c.DB.ServiceDist)
		if err != nil {
			done <- result{http.StatusInternalServerError, err.Error()}
			return
		}
		time.Sleep(d) // the "query": holds one of the slots for d
		done <- result{http.StatusOK, "v:" + key}
	}
	job.Reject = func(reason workqueue.Reason) {
		done <- result{http.StatusServiceUnavailable, string(reason)}
	}
	if err := s.queue.Submit(job); err != nil {
		httpx.WriteError(w, http.StatusServiceUnavailable, string(workqueue.ReasonQueueFull))
		return
	}
	select {
	case res := <-done:
		if res.status != http.StatusOK {
			httpx.WriteError(w, res.status, res.body)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(res.body))
	case <-r.Context().Done():
		// Caller left. In the baseline the job still runs: wasted work.
	}
}

func (s *server) handleReset(w http.ResponseWriter, _ *http.Request) {
	n := s.queue.Flush()
	s.mu.Lock()
	s.slowUntil = time.Time{}
	s.mu.Unlock()
	s.log.Info("reset", "flushed", n)
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"flushed": n})
}

// handleSlowdown starts a "slow database" episode: service time is
// multiplied by factor for duration_s (think compaction, a bad query plan,
// or a noisy neighbour). Capacity drops by the same factor.
func (s *server) handleSlowdown(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Factor    float64 `json:"factor"`
		DurationS float64 `json:"duration_s"`
	}
	if err := httpx.ReadJSON(r, &req); err != nil || req.Factor < 1 || req.DurationS <= 0 {
		httpx.WriteError(w, http.StatusBadRequest, "want {factor>=1, duration_s>0}")
		return
	}
	s.mu.Lock()
	s.slowFactor = req.Factor
	s.slowUntil = time.Now().Add(time.Duration(req.DurationS * float64(time.Second)))
	s.mu.Unlock()
	s.log.Info("slowdown started", "factor", req.Factor, "duration_s", req.DurationS)
	httpx.WriteJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}
