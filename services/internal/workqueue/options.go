package workqueue

import (
	"fmt"
	"math/rand/v2"
	"sync"
	"time"

	"metastablelab/internal/metrics"
)

// Register exposes the queue's state under prefix (e.g. "queue.") so every
// service reports its queue the same way.
func (q *Queue) Register(reg *metrics.Registry, prefix string) {
	reg.Gauge(prefix+"len", func() float64 { return float64(q.Len()) })
	reg.Gauge(prefix+"busy", func() float64 { return float64(q.Stats.Busy.Load()) })
	counters := map[string]func() int64{
		"admitted":          q.Stats.Admitted.Load,
		"rejected_full":     q.Stats.RejectedFull.Load,
		"completed":         q.Stats.Completed.Load,
		"dropped_expired":   q.Stats.DroppedExpired.Load,
		"dropped_cancelled": q.Stats.DroppedCancelled.Load,
		"dropped_codel":     q.Stats.DroppedCoDel.Load,
		"flushed":           q.Stats.Flushed.Load,
		"wait_us_total":     q.Stats.WaitMicrosTotal.Load,
	}
	for name, f := range counters {
		f := f
		reg.Gauge(prefix+name, func() float64 { return float64(f()) })
	}
}

// ServiceTime samples job durations from a distribution. It is safe for
// concurrent use and seeded, so a service's sequence of service times is
// reproducible (the interleaving of requests is not; see docs/guarantees.md).
type ServiceTime struct {
	mu  sync.Mutex
	rng *rand.Rand
}

// NewServiceTime returns a sampler seeded with (seed, stream).
func NewServiceTime(seed int64, stream uint64) *ServiceTime {
	return &ServiceTime{rng: rand.New(rand.NewPCG(uint64(seed), stream))}
}

// Sample draws one duration with the given mean.
//   - "exponential": memoryless. Matches the M/M/c queueing model we use for
//     analysis, and its heavy-ish tail makes percentiles honest.
//   - "constant": no variance. Useful to check that a behaviour is not just a
//     side effect of service-time noise.
func (s *ServiceTime) Sample(meanMs float64, dist string) (time.Duration, error) {
	if meanMs <= 0 {
		return 0, nil
	}
	switch dist {
	case "", "exponential":
		s.mu.Lock()
		x := s.rng.ExpFloat64()
		s.mu.Unlock()
		// Cap at 20x the mean so a single freak sample cannot stall a slot
		// for seconds; the cap moves the mean by less than 0.0001%.
		if x > 20 {
			x = 20
		}
		return time.Duration(x * meanMs * float64(time.Millisecond)), nil
	case "constant":
		return time.Duration(meanMs * float64(time.Millisecond)), nil
	default:
		return 0, fmt.Errorf("unknown service time distribution %q", dist)
	}
}
