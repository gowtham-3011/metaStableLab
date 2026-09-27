// Package workqueue is a bounded work queue drained by a fixed pool of
// workers. It is the capacity model used by both the app replicas and the
// database: capacity = workers / mean job time, and the queue in front of
// the workers is where overload becomes latency.
//
// Baseline behaviour is a plain FIFO that runs every admitted job, even if
// the caller gave up long ago. That is how most thread pools behave, and it
// is the "wasted work" half of a metastable failure. Options switch on the
// load-shedding mitigations:
//
//   - DropExpired: skip jobs whose deadline passed or whose caller left.
//   - CoDel: bound queueing time, adapting the bound to congestion. This is
//     the variant from Facebook's "Fail at Scale" (2015) rather than full
//     CoDel: if the queue has not been empty within Interval, jobs may wait
//     at most Target; otherwise at most Interval. It is simpler than
//     network CoDel and good enough for request queues.
//   - AdaptiveLIFO: while congested, serve the NEWEST job first. Old jobs
//     are the ones most likely to be expired, so under overload LIFO spends
//     capacity on work somebody is still waiting for.
package workqueue

import (
	"container/list"
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

// Reason explains why a job was not run.
type Reason string

// Rejection reasons, reported to callers and counted in metrics.
const (
	ReasonQueueFull Reason = "queue_full"
	ReasonExpired   Reason = "expired"
	ReasonCancelled Reason = "cancelled"
	ReasonCoDel     Reason = "codel"
	ReasonFlushed   Reason = "flushed"
)

// ErrQueueFull is returned by Submit when the queue is at its limit.
var ErrQueueFull = errors.New("queue full")

// Options configures admission and scheduling. Zero values mean "off".
type Options struct {
	Workers       int
	Limit         int           // max waiting jobs; <= 0 means unbounded
	DropExpired   bool          // drop jobs past their deadline or cancelled
	MinBudget     time.Duration // with DropExpired: drop if less remains
	CoDel         bool
	CoDelTarget   time.Duration
	CoDelInterval time.Duration
	AdaptiveLIFO  bool
}

// Job is one unit of work. Exactly one of Run or Reject is called, once.
type Job struct {
	Deadline time.Time       // zero = no deadline
	Ctx      context.Context // caller's context; nil = unknown
	Run      func()
	Reject   func(Reason)
	// Exempt jobs wait in line like any other but bypass the queue limit and
	// are never dropped by the shedding policies. Health checks use this:
	// they should MEASURE the queue, not compete with requests for admission.
	Exempt bool

	enqueued time.Time
}

// Stats are cumulative counters, exported via the metrics registry.
type Stats struct {
	Admitted, RejectedFull, Completed              atomic.Int64
	DroppedExpired, DroppedCancelled, DroppedCoDel atomic.Int64
	Flushed                                        atomic.Int64
	WaitMicrosTotal                                atomic.Int64 // sum of queue waits of started jobs
	Busy                                           atomic.Int64 // workers currently running a job
}

// Queue is safe for concurrent use.
type Queue struct {
	mu        sync.Mutex
	cond      *sync.Cond
	items     *list.List
	opts      Options
	running   int // live worker goroutines
	lastEmpty time.Time
	now       func() time.Time

	Stats Stats
}

// New starts a queue with opts.Workers workers.
func New(opts Options) *Queue {
	q := &Queue{items: list.New(), now: time.Now}
	q.cond = sync.NewCond(&q.mu)
	q.lastEmpty = q.now()
	q.SetOptions(opts)
	return q
}

// SetOptions changes policy at runtime. Growing the pool starts workers;
// shrinking lets surplus workers exit after their current job.
func (q *Queue) SetOptions(o Options) {
	if o.Workers < 1 {
		o.Workers = 1
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	q.opts = o
	for q.running < o.Workers {
		q.running++
		go q.worker()
	}
	q.cond.Broadcast()
}

// Submit admits a job or returns ErrQueueFull immediately. Fast rejection
// is the point: a caller that is told "no" in microseconds can go elsewhere,
// while a caller that waits in a hopeless queue just times out.
func (q *Queue) Submit(j *Job) error {
	q.mu.Lock()
	if !j.Exempt && q.opts.Limit > 0 && q.items.Len() >= q.opts.Limit {
		q.mu.Unlock()
		q.Stats.RejectedFull.Add(1)
		return ErrQueueFull
	}
	now := q.now()
	if q.items.Len() == 0 {
		q.lastEmpty = now
	}
	j.enqueued = now
	q.items.PushBack(j)
	q.cond.Signal()
	q.mu.Unlock()
	q.Stats.Admitted.Add(1)
	return nil
}

// Len is the number of waiting (not yet started) jobs.
func (q *Queue) Len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.items.Len()
}

// Flush rejects every waiting job (used by reset and by simulated crashes).
func (q *Queue) Flush() int {
	q.mu.Lock()
	var jobs []*Job
	for e := q.items.Front(); e != nil; e = e.Next() {
		jobs = append(jobs, e.Value.(*Job))
	}
	q.items.Init()
	q.lastEmpty = q.now()
	q.mu.Unlock()
	for _, j := range jobs {
		q.Stats.Flushed.Add(1)
		j.Reject(ReasonFlushed)
	}
	return len(jobs)
}

func (q *Queue) worker() {
	for {
		j, drop, ok := q.next()
		if !ok {
			return // pool shrank
		}
		if drop != "" {
			q.countDrop(drop)
			j.Reject(drop)
			continue
		}
		q.Stats.WaitMicrosTotal.Add(q.now().Sub(j.enqueued).Microseconds())
		q.Stats.Busy.Add(1)
		j.Run()
		q.Stats.Busy.Add(-1)
		q.Stats.Completed.Add(1)
	}
}

// next blocks until a job is available. It returns the job plus a non-empty
// reason if the job must be dropped instead of run; ok=false means the
// worker should exit.
func (q *Queue) next() (*Job, Reason, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for q.items.Len() == 0 && q.running <= q.opts.Workers {
		q.cond.Wait()
	}
	if q.running > q.opts.Workers {
		q.running--
		return nil, "", false
	}
	now := q.now()
	congested := now.Sub(q.lastEmpty) > q.opts.CoDelInterval
	e := q.items.Front()
	if q.opts.AdaptiveLIFO && congested {
		e = q.items.Back()
	}
	j := q.items.Remove(e).(*Job)
	if q.items.Len() == 0 {
		q.lastEmpty = now
	}
	return j, q.dropReason(j, now, congested), true
}

// dropReason decides, at dequeue time, whether running j would be wasted.
// Checking at dequeue (not only at enqueue) matters: a job can be fine when
// it arrives and hopeless by the time a worker is free.
func (q *Queue) dropReason(j *Job, now time.Time, congested bool) Reason {
	if j.Exempt {
		return ""
	}
	if q.opts.DropExpired {
		if j.Ctx != nil && j.Ctx.Err() != nil {
			return ReasonCancelled
		}
		if !j.Deadline.IsZero() && j.Deadline.Sub(now) < q.opts.MinBudget {
			return ReasonExpired
		}
	}
	if q.opts.CoDel {
		limit := q.opts.CoDelInterval
		if congested {
			limit = q.opts.CoDelTarget
		}
		if now.Sub(j.enqueued) > limit {
			return ReasonCoDel
		}
	}
	return ""
}

func (q *Queue) countDrop(r Reason) {
	switch r {
	case ReasonExpired:
		q.Stats.DroppedExpired.Add(1)
	case ReasonCancelled:
		q.Stats.DroppedCancelled.Add(1)
	case ReasonCoDel:
		q.Stats.DroppedCoDel.Add(1)
	}
}
