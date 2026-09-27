package main

import (
	"container/list"
	"sync"
	"time"
)

// lru is a fixed-capacity least-recently-used cache with optional TTL.
// One mutex is fine here: the cache does microseconds of work per call and
// is never the bottleneck (by design, so that capacity lives in the DB).
type lru struct {
	mu    sync.Mutex
	cap   int
	ttl   time.Duration // 0 = no expiry
	ll    *list.List    // front = most recently used
	items map[string]*list.Element
	now   func() time.Time
}

type entry struct {
	key     string
	val     string
	expires time.Time
}

func newLRU(capacity int, ttl time.Duration) *lru {
	return &lru{cap: capacity, ttl: ttl, ll: list.New(), items: map[string]*list.Element{}, now: time.Now}
}

func (c *lru) Get(key string) (string, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.items[key]
	if !ok {
		return "", false
	}
	ent := e.Value.(*entry)
	if !ent.expires.IsZero() && c.now().After(ent.expires) {
		c.ll.Remove(e)
		delete(c.items, key)
		return "", false
	}
	c.ll.MoveToFront(e)
	return ent.val, true
}

func (c *lru) Set(key, val string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	var exp time.Time
	if c.ttl > 0 {
		exp = c.now().Add(c.ttl)
	}
	if e, ok := c.items[key]; ok {
		ent := e.Value.(*entry)
		ent.val, ent.expires = val, exp
		c.ll.MoveToFront(e)
		return
	}
	c.items[key] = c.ll.PushFront(&entry{key: key, val: val, expires: exp})
	for c.ll.Len() > c.cap {
		oldest := c.ll.Back()
		c.ll.Remove(oldest)
		delete(c.items, oldest.Value.(*entry).key)
	}
}

func (c *lru) Flush() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := c.ll.Len()
	c.ll.Init()
	c.items = map[string]*list.Element{}
	return n
}

func (c *lru) Len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.ll.Len()
}

// Resize changes capacity and TTL, evicting if the cache shrank.
func (c *lru) Resize(capacity int, ttl time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.cap, c.ttl = capacity, ttl
	for c.ll.Len() > c.cap {
		oldest := c.ll.Back()
		c.ll.Remove(oldest)
		delete(c.items, oldest.Value.(*entry).key)
	}
}
