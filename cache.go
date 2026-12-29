// Package breakwater supplies a small process-local read-through cache.
package breakwater

import (
	"container/list"
	"context"
	"errors"
	"sync"
	"time"
)

var ErrBusy = errors.New("cache: upstream concurrency limit reached")

type Source string

const (
	Hit    Source = "fresh"
	Stale  Source = "stale"
	Load   Source = "load"
	Joined Source = "joined"
)

type Config struct {
	Capacity int
	MaxLoads int
	TTL      time.Duration
	Grace    time.Duration
	Timeout  time.Duration
	// RetryAfter suppresses repeated refreshes after a failed background call.
	RetryAfter time.Duration
}
type Stats struct {
	Hits, StaleHits, Loads, Joins, Rejected, Failures, Evictions uint64
	Entries, Active                                              int
}
type entry[V any] struct {
	key                            string
	value                          V
	freshUntil, discardAt, retryAt time.Time
}
type flight[V any] struct {
	done  chan struct{}
	value V
	err   error
}
type Cache[V any] struct {
	mu      sync.Mutex
	config  Config
	data    map[string]*list.Element
	lru     list.List
	pending map[string]*flight[V]
	stats   Stats
	fetch   func(context.Context, string) (V, error)
	now     func() time.Time
}

func New[V any](config Config, fetch func(context.Context, string) (V, error)) (*Cache[V], error) {
	if config.Capacity < 1 || config.MaxLoads < 1 || config.TTL <= 0 || config.Grace < 0 || config.Timeout <= 0 || config.RetryAfter < 0 || fetch == nil {
		return nil, errors.New("cache: invalid configuration")
	}
	return &Cache[V]{config: config, fetch: fetch, now: time.Now, data: make(map[string]*list.Element), pending: make(map[string]*flight[V])}, nil
}

// Get shares a load across waiters. A cancelled request never cancels another
// caller's work. The loader gets a separate timeout and must honor its context.
func (c *Cache[V]) Get(ctx context.Context, key string) (V, Source, error) {
	var zero V
	if err := ctx.Err(); err != nil {
		return zero, "", err
	}
	c.mu.Lock()
	now := c.now()
	if el := c.data[key]; el != nil {
		e := el.Value.(*entry[V])
		if now.Before(e.discardAt) {
			c.lru.MoveToFront(el)
			val := e.value
			if now.Before(e.freshUntil) {
				c.stats.Hits++
				c.mu.Unlock()
				return val, Hit, nil
			}
			c.stats.StaleHits++
			if !now.Before(e.retryAt) && c.pending[key] == nil && c.stats.Active < c.config.MaxLoads {
				c.start(key)
			}
			c.mu.Unlock()
			return val, Stale, nil
		}
		c.remove(el)
	}
	f := c.pending[key]
	source := Joined
	if f == nil {
		if c.stats.Active >= c.config.MaxLoads {
			c.stats.Rejected++
			c.mu.Unlock()
			return zero, "", ErrBusy
		}
		f = c.start(key)
		source = Load
	} else {
		c.stats.Joins++
	}
	c.mu.Unlock()
	select {
	case <-ctx.Done():
		return zero, source, ctx.Err()
	case <-f.done:
		return f.value, source, f.err
	}
}

// start is called only while holding mu. It reserves capacity before spawning.
func (c *Cache[V]) start(key string) *flight[V] {
	f := &flight[V]{done: make(chan struct{})}
	c.pending[key] = f
	c.stats.Active++
	c.stats.Loads++
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), c.config.Timeout)
		defer cancel()
		v, err := c.fetch(ctx, key)
		if err == nil {
			err = ctx.Err()
		}
		c.mu.Lock()
		defer c.mu.Unlock()
		c.stats.Active--
		if err != nil {
			c.stats.Failures++
		}
		// Invalidate detaches old work. A late response cannot overwrite a new one.
		if c.pending[key] == f {
			delete(c.pending, key)
			now := c.now()
			if err == nil {
				if el := c.data[key]; el != nil {
					c.remove(el)
				}
				fresh := now.Add(c.config.TTL)
				item := &entry[V]{key: key, value: v, freshUntil: fresh, discardAt: fresh.Add(c.config.Grace)}
				c.data[key] = c.lru.PushFront(item)
				if c.lru.Len() > c.config.Capacity {
					c.remove(c.lru.Back())
					c.stats.Evictions++
				}
			} else if el := c.data[key]; el != nil {
				el.Value.(*entry[V]).retryAt = now.Add(c.config.RetryAfter)
			}
		}
		f.value, f.err = v, err
		close(f.done)
	}()
	return f
}
func (c *Cache[V]) remove(el *list.Element) {
	delete(c.data, el.Value.(*entry[V]).key)
	c.lru.Remove(el)
}

// Invalidate makes subsequent callers start again. Existing waiters can finish.
func (c *Cache[V]) Invalidate(key string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if el := c.data[key]; el != nil {
		c.remove(el)
	}
	delete(c.pending, key)
}
func (c *Cache[V]) Stats() Stats {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.stats
	s.Entries = c.lru.Len()
	return s
}
