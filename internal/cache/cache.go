package cache

import (
	"sync"
	"time"
)

type Entry struct {
	Value     interface{}
	UpdatedAt time.Time
}

type Cache interface {
	Get(view string, name string) (Entry, bool)
	Set(view string, name string, value interface{}, ts time.Time)
	Snapshot(view string, names []string) map[string]Entry
	Stats() Stats
}

type Stats struct {
	Views int
	Keys  int
}

type MemoryCache struct {
	mu    sync.RWMutex
	views map[string]map[string]Entry
}

func NewMemoryCache() *MemoryCache {
	return &MemoryCache{views: map[string]map[string]Entry{}}
}

func (c *MemoryCache) Get(view string, name string) (Entry, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	m, ok := c.views[view]
	if !ok {
		return Entry{}, false
	}
	e, ok := m[name]
	return e, ok
}

func (c *MemoryCache) Set(view string, name string, value interface{}, ts time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	m, ok := c.views[view]
	if !ok {
		m = map[string]Entry{}
		c.views[view] = m
	}
	m[name] = Entry{Value: value, UpdatedAt: ts}
}

func (c *MemoryCache) Snapshot(view string, names []string) map[string]Entry {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make(map[string]Entry, len(names))
	m, ok := c.views[view]
	if !ok {
		return out
	}
	for _, n := range names {
		if e, ok := m[n]; ok {
			out[n] = e
		}
	}
	return out
}

func (c *MemoryCache) Stats() Stats {
	c.mu.RLock()
	defer c.mu.RUnlock()
	views := 0
	keys := 0
	for _, m := range c.views {
		views++
		keys += len(m)
	}
	return Stats{Views: views, Keys: keys}
}
