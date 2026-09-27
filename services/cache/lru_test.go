package main

import (
	"testing"
	"time"
)

func TestLRUEvictsLeastRecentlyUsed(t *testing.T) {
	c := newLRU(2, 0)
	c.Set("a", "1")
	c.Set("b", "2")
	c.Get("a") // a is now most recent
	c.Set("c", "3")
	if _, ok := c.Get("b"); ok {
		t.Fatal("b should have been evicted")
	}
	if _, ok := c.Get("a"); !ok {
		t.Fatal("a should still be cached")
	}
}

func TestLRUTTL(t *testing.T) {
	now := time.Unix(0, 0)
	c := newLRU(10, time.Second)
	c.now = func() time.Time { return now }
	c.Set("a", "1")
	now = now.Add(500 * time.Millisecond)
	if _, ok := c.Get("a"); !ok {
		t.Fatal("entry expired too early")
	}
	now = now.Add(time.Second)
	if _, ok := c.Get("a"); ok {
		t.Fatal("entry should have expired")
	}
}

func TestLRUFlush(t *testing.T) {
	c := newLRU(10, 0)
	c.Set("a", "1")
	c.Set("b", "2")
	if n := c.Flush(); n != 2 || c.Len() != 0 {
		t.Fatalf("flush removed %d, len %d", n, c.Len())
	}
}
