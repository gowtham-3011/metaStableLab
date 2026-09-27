package resilience

import (
	"context"
	"sync"
)

// Group coalesces concurrent calls for the same key into one ("single
// flight"). After a cache flush, a popular key may miss in hundreds of
// requests at once. Without coalescing, each miss becomes its own DB query
// for the same row: a thundering herd that turns a cold cache into DB
// overload.
//
// Followers wait for the leader's result but give up when their own context
// ends, so a slow leader cannot hold them past their deadline. If the leader
// fails, every follower sees the same error; that is the standard trade-off
// (golang.org/x/sync/singleflight behaves the same way).
// (Rejected alternative: importing x/sync. The logic is 30 lines, and the
// services depend only on the standard library plus a YAML parser.)
type Group struct {
	mu sync.Mutex
	m  map[string]*call
}

type call struct {
	done chan struct{}
	val  string
	err  error
}

// Do runs fn once per key among concurrent callers. shared reports whether
// this caller got a result computed for someone else.
func (g *Group) Do(ctx context.Context, key string, fn func() (string, error)) (val string, err error, shared bool) {
	g.mu.Lock()
	if g.m == nil {
		g.m = map[string]*call{}
	}
	if c, ok := g.m[key]; ok {
		g.mu.Unlock()
		select {
		case <-c.done:
			return c.val, c.err, true
		case <-ctx.Done():
			return "", ctx.Err(), true
		}
	}
	c := &call{done: make(chan struct{})}
	g.m[key] = c
	g.mu.Unlock()

	c.val, c.err = fn()

	g.mu.Lock()
	delete(g.m, key)
	g.mu.Unlock()
	close(c.done)
	return c.val, c.err, false
}
