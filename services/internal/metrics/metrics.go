// Package metrics is a deliberately tiny metrics registry: monotonic
// counters and sampled gauges, exposed as one flat JSON object on /metrics.
//
// The experiment runner polls /metrics once per second and turns counter
// deltas into rates. (Rejected alternative: Prometheus client + server. It
// is the production answer, but it would add two dependencies and a scrape
// pipeline to a lab whose point is the failure dynamics.)
package metrics

import (
	"net/http"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"metastablelab/internal/httpx"
)

// Registry holds named counters and gauges for one service.
type Registry struct {
	service  string
	mu       sync.Mutex
	counters map[string]*atomic.Int64
	gauges   map[string]func() float64
}

// NewRegistry creates a registry whose snapshot is labelled with service.
func NewRegistry(service string) *Registry {
	return &Registry{
		service:  service,
		counters: map[string]*atomic.Int64{},
		gauges:   map[string]func() float64{},
	}
}

// Counter returns (creating if needed) a monotonic counter.
func (r *Registry) Counter(name string) *atomic.Int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	c, ok := r.counters[name]
	if !ok {
		c = &atomic.Int64{}
		r.counters[name] = c
	}
	return c
}

// Gauge registers a function that is sampled on every snapshot.
func (r *Registry) Gauge(name string, f func() float64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.gauges[name] = f
}

// Snapshot returns all current values keyed by name.
func (r *Registry) Snapshot() map[string]float64 {
	r.mu.Lock()
	names := make([]string, 0, len(r.counters))
	for n := range r.counters {
		names = append(names, n)
	}
	gauges := make(map[string]func() float64, len(r.gauges))
	for n, g := range r.gauges {
		gauges[n] = g
	}
	r.mu.Unlock()

	sort.Strings(names)
	out := make(map[string]float64, len(names)+len(gauges))
	for _, n := range names {
		out[n] = float64(r.Counter(n).Load())
	}
	for n, g := range gauges {
		out[n] = g()
	}
	return out
}

// Handler serves the snapshot as JSON, with a wall-clock timestamp so the
// runner can align samples from different services.
func (r *Registry) Handler() http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		httpx.WriteJSON(w, http.StatusOK, map[string]any{
			"service": r.service,
			"ts":      float64(time.Now().UnixNano()) / 1e9,
			"metrics": r.Snapshot(),
		})
	}
}
