package server

import (
	"sync"
	"time"
)

// A fixed-size bucket expressed as time debt. No address table to grow under load.
type bucket struct {
	mu   sync.Mutex
	next time.Time
}

func (b *bucket) allow(interval time.Duration, burst int) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := time.Now()
	if b.next.Before(now) {
		b.next = now
	}
	if b.next.Sub(now) > time.Duration(burst-1)*interval {
		return false
	}
	b.next = b.next.Add(interval)
	return true
}
