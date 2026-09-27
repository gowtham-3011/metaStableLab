package main

import (
	"bufio"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

// requestRecord is one logical user request (all its attempts together).
type requestRecord struct {
	ID        int64
	SchedMs   float64 // intended send time, ms since run start
	EndMs     float64
	Attempts  int
	OK        bool
	Reason    string // last failure reason ("" on success)
	Cold      bool
	GoodputOK bool // success within the client deadline
}

// attemptRecord is one attempt of one request.
type attemptRecord struct {
	ID      int64
	Attempt int
	StartMs float64
	EndMs   float64
	Status  int // 0 = no HTTP response (timeout / connection error / local reject)
	Reason  string
}

// csvSink writes rows to a CSV file from a single goroutine, so request
// goroutines never contend on the file. The channel is large enough to
// absorb bursts; if it ever fills, senders block briefly, which is
// preferable to silently dropping measurements.
type csvSink struct {
	ch   chan string
	done chan error
}

func newCSVSink(path, header string) (*csvSink, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, fmt.Errorf("create run dir: %w", err)
	}
	f, err := os.Create(path)
	if err != nil {
		return nil, fmt.Errorf("create %s: %w", path, err)
	}
	s := &csvSink{ch: make(chan string, 1<<16), done: make(chan error, 1)}
	go func() {
		w := bufio.NewWriterSize(f, 1<<20)
		_, _ = w.WriteString(header + "\n")
		for line := range s.ch {
			_, _ = w.WriteString(line)
		}
		err := w.Flush()
		if cerr := f.Close(); err == nil {
			err = cerr
		}
		s.done <- err
	}()
	return s, nil
}

func (s *csvSink) write(line string) { s.ch <- line }

func (s *csvSink) close() error {
	close(s.ch)
	return <-s.done
}

// liveStats keeps per-second client metrics in memory for the dashboard.
// The authoritative numbers come from the raw CSVs (analysis/metrics.py);
// this is only a convenience view, so it keeps a bounded window.
type liveStats struct {
	mu   sync.Mutex
	secs map[int64]*second
}

type second struct {
	Offered, Completed, OK, Goodput, Failed, Attempts, Retries int
	lat                                                        []float64
}

// SecondView is the JSON shape served on /stats.
type SecondView struct {
	T         int64   `json:"t"` // unix second
	Offered   int     `json:"offered"`
	Completed int     `json:"completed"`
	OK        int     `json:"ok"`
	Goodput   int     `json:"goodput"`
	Failed    int     `json:"failed"`
	Attempts  int     `json:"attempts"`
	Retries   int     `json:"retries"`
	P50       float64 `json:"p50_ms"`
	P95       float64 `json:"p95_ms"`
	P99       float64 `json:"p99_ms"`
}

const liveWindow = 300 // seconds kept

func newLiveStats() *liveStats { return &liveStats{secs: map[int64]*second{}} }

func (l *liveStats) bucket(t time.Time) *second {
	k := t.Unix()
	s, ok := l.secs[k]
	if !ok {
		s = &second{}
		l.secs[k] = s
		for old := range l.secs {
			if old < k-liveWindow {
				delete(l.secs, old)
			}
		}
	}
	return s
}

func (l *liveStats) offered(t time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.bucket(t).Offered++
}

func (l *liveStats) attempt(t time.Time, retry bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	b := l.bucket(t)
	b.Attempts++
	if retry {
		b.Retries++
	}
}

func (l *liveStats) completed(end time.Time, ok, good bool, latencyMs float64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	b := l.bucket(end)
	b.Completed++
	if ok {
		b.OK++
		b.lat = append(b.lat, latencyMs)
	} else {
		b.Failed++
	}
	if good {
		b.Goodput++
	}
}

// view returns completed seconds (not the current, still-filling one).
func (l *liveStats) view(since int64) []SecondView {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := time.Now().Unix()
	var out []SecondView
	for t, s := range l.secs {
		if t <= since || t >= now {
			continue
		}
		v := SecondView{T: t, Offered: s.Offered, Completed: s.Completed, OK: s.OK, Goodput: s.Goodput,
			Failed: s.Failed, Attempts: s.Attempts, Retries: s.Retries}
		if len(s.lat) > 0 {
			lat := append([]float64(nil), s.lat...)
			sort.Float64s(lat)
			v.P50, v.P95, v.P99 = pct(lat, 50), pct(lat, 95), pct(lat, 99)
		}
		out = append(out, v)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].T < out[j].T })
	return out
}

// pct is the nearest-rank percentile of sorted xs (same definition as
// analysis/metrics.py, so live and offline numbers agree).
func pct(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	rank := int(math.Ceil(p / 100 * float64(len(sorted))))
	if rank < 1 {
		rank = 1
	}
	if rank > len(sorted) {
		rank = len(sorted)
	}
	return sorted[rank-1]
}
