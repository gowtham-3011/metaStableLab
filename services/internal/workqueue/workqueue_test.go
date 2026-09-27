package workqueue

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

// blockingJob returns a job that runs until release is closed, and records
// its outcome on the results channel.
func blockingJob(id int, release <-chan struct{}, results chan<- string) *Job {
	return &Job{
		Run: func() {
			<-release
			results <- "ran"
		},
		Reject: func(r Reason) { results <- string(r) },
	}
}

// TestQueueLimitRejectsImmediately is the database's key capacity property:
// with S slots busy and the queue at its limit, the next request is refused
// at once, and nothing beyond the limit is buffered.
func TestQueueLimitRejectsImmediately(t *testing.T) {
	const slots, limit = 2, 3
	q := New(Options{Workers: slots, Limit: limit})
	release := make(chan struct{})
	results := make(chan string, 16)

	for i := 0; i < slots; i++ {
		if err := q.Submit(blockingJob(i, release, results)); err != nil {
			t.Fatalf("submit %d: %v", i, err)
		}
	}
	waitFor(t, func() bool { return q.Stats.Busy.Load() == slots && q.Len() == 0 })

	for i := 0; i < limit; i++ {
		if err := q.Submit(blockingJob(i, release, results)); err != nil {
			t.Fatalf("queued submit %d: %v", i, err)
		}
	}
	start := time.Now()
	err := q.Submit(blockingJob(99, release, results))
	if !errors.Is(err, ErrQueueFull) {
		t.Fatalf("err = %v, want ErrQueueFull", err)
	}
	if time.Since(start) > 10*time.Millisecond {
		t.Fatal("rejection was not immediate")
	}
	if q.Len() != limit {
		t.Fatalf("queue length = %d, want %d", q.Len(), limit)
	}
	if q.Stats.RejectedFull.Load() != 1 {
		t.Fatalf("rejected = %d, want 1", q.Stats.RejectedFull.Load())
	}
	close(release)
	for i := 0; i < slots+limit; i++ {
		if got := <-results; got != "ran" {
			t.Fatalf("admitted job %d got %q, want ran", i, got)
		}
	}
}

func TestUnboundedQueueNeverRejects(t *testing.T) {
	q := New(Options{Workers: 1, Limit: 0})
	release := make(chan struct{})
	results := make(chan string, 1024)
	for i := 0; i < 500; i++ {
		if err := q.Submit(blockingJob(i, release, results)); err != nil {
			t.Fatalf("submit %d: %v", i, err)
		}
	}
	close(release)
}

func TestFIFOOrder(t *testing.T) {
	q := New(Options{Workers: 1})
	var mu sync.Mutex
	var order []int
	release := make(chan struct{})
	done := make(chan struct{}, 10)
	_ = q.Submit(&Job{Run: func() { <-release }, Reject: func(Reason) {}})
	waitFor(t, func() bool { return q.Stats.Busy.Load() == 1 })
	for i := 0; i < 5; i++ {
		i := i
		_ = q.Submit(&Job{
			Run:    func() { mu.Lock(); order = append(order, i); mu.Unlock(); done <- struct{}{} },
			Reject: func(Reason) { done <- struct{}{} },
		})
	}
	close(release)
	for i := 0; i < 5; i++ {
		<-done
	}
	for i, v := range order {
		if v != i {
			t.Fatalf("order = %v, want FIFO", order)
		}
	}
}

func TestDropExpiredSkipsWork(t *testing.T) {
	q := New(Options{Workers: 1, DropExpired: true})
	release := make(chan struct{})
	results := make(chan string, 4)
	_ = q.Submit(blockingJob(0, release, results))
	waitFor(t, func() bool { return q.Stats.Busy.Load() == 1 })

	_ = q.Submit(&Job{
		Deadline: time.Now().Add(10 * time.Millisecond),
		Run:      func() { results <- "ran" },
		Reject:   func(r Reason) { results <- string(r) },
	})
	ctx, cancel := context.WithCancel(context.Background())
	_ = q.Submit(&Job{
		Ctx:    ctx,
		Run:    func() { results <- "ran" },
		Reject: func(r Reason) { results <- string(r) },
	})
	cancel()
	time.Sleep(30 * time.Millisecond) // first queued job expires while waiting
	close(release)

	got := map[string]int{}
	for i := 0; i < 3; i++ {
		got[<-results]++
	}
	if got["expired"] != 1 || got["cancelled"] != 1 || got["ran"] != 1 {
		t.Fatalf("outcomes = %v, want 1 ran (blocker), 1 expired, 1 cancelled", got)
	}
}

func TestBaselineRunsExpiredWork(t *testing.T) {
	// Without DropExpired the queue does the wasted work: this is the
	// baseline behaviour the lab is designed to expose.
	q := New(Options{Workers: 1})
	results := make(chan string, 1)
	_ = q.Submit(&Job{
		Deadline: time.Now().Add(-time.Second),
		Run:      func() { results <- "ran" },
		Reject:   func(r Reason) { results <- string(r) },
	})
	if got := <-results; got != "ran" {
		t.Fatalf("got %q, want ran", got)
	}
}

func TestCoDelDropsStaleWorkUnderCongestion(t *testing.T) {
	q := New(Options{
		Workers: 1, CoDel: true,
		CoDelTarget: 5 * time.Millisecond, CoDelInterval: 20 * time.Millisecond,
	})
	release := make(chan struct{})
	results := make(chan string, 8)
	_ = q.Submit(blockingJob(0, release, results))
	waitFor(t, func() bool { return q.Stats.Busy.Load() == 1 })
	for i := 0; i < 3; i++ {
		_ = q.Submit(blockingJob(i, release, results))
	}
	time.Sleep(40 * time.Millisecond) // standing queue for > interval
	close(release)
	got := map[string]int{}
	for i := 0; i < 4; i++ {
		got[<-results]++
	}
	if got["codel"] != 3 {
		t.Fatalf("outcomes = %v, want 3 codel drops", got)
	}
}

func TestAdaptiveLIFOServesNewestWhenCongested(t *testing.T) {
	q := New(Options{Workers: 1, AdaptiveLIFO: true, CoDelInterval: 10 * time.Millisecond})
	release := make(chan struct{})
	var mu sync.Mutex
	var order []int
	done := make(chan struct{}, 8)
	_ = q.Submit(&Job{Run: func() { <-release }, Reject: func(Reason) {}})
	waitFor(t, func() bool { return q.Stats.Busy.Load() == 1 })
	for i := 0; i < 3; i++ {
		i := i
		_ = q.Submit(&Job{
			Run:    func() { mu.Lock(); order = append(order, i); mu.Unlock(); done <- struct{}{} },
			Reject: func(Reason) { done <- struct{}{} },
		})
	}
	time.Sleep(30 * time.Millisecond)
	close(release)
	for i := 0; i < 3; i++ {
		<-done
	}
	if order[0] != 2 {
		t.Fatalf("order = %v, want newest (2) first while congested", order)
	}
}

func TestFlushRejectsWaitingJobs(t *testing.T) {
	q := New(Options{Workers: 1})
	release := make(chan struct{})
	results := make(chan string, 8)
	_ = q.Submit(blockingJob(0, release, results))
	waitFor(t, func() bool { return q.Stats.Busy.Load() == 1 })
	for i := 0; i < 3; i++ {
		_ = q.Submit(blockingJob(i, release, results))
	}
	if n := q.Flush(); n != 3 {
		t.Fatalf("flushed %d, want 3", n)
	}
	for i := 0; i < 3; i++ {
		if got := <-results; got != "flushed" {
			t.Fatalf("got %q, want flushed", got)
		}
	}
	close(release)
}

func TestResizeWorkers(t *testing.T) {
	q := New(Options{Workers: 1})
	q.SetOptions(Options{Workers: 4})
	release := make(chan struct{})
	results := make(chan string, 8)
	for i := 0; i < 4; i++ {
		_ = q.Submit(blockingJob(i, release, results))
	}
	waitFor(t, func() bool { return q.Stats.Busy.Load() == 4 })
	close(release)
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not reached in time")
		}
		time.Sleep(time.Millisecond)
	}
}
