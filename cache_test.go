package breakwater

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

var bg = context.Background()

func config() Config {
	return Config{2, 2, time.Second, 2 * time.Second, 4 * time.Second, 500 * time.Millisecond}
}
func await(t *testing.T, ready func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !ready() {
		if time.Now().After(deadline) {
			t.Fatal("condition was not reached")
		}
		time.Sleep(time.Millisecond)
	}
}
func TestFanInAndCancel(t *testing.T) {
	gate := make(chan struct{})
	c, _ := New(config(), func(ctx context.Context, key string) (int, error) {
		select {
		case <-gate:
			return 42, nil
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	})
	ctx, cancel := context.WithCancel(bg)
	first := make(chan error, 1)
	go func() { _, _, e := c.Get(ctx, "k"); first <- e }()
	await(t, func() bool { return c.Stats().Active == 1 })
	results := make(chan bool, 64)
	for i := 0; i < 64; i++ {
		go func() { v, s, e := c.Get(bg, "k"); results <- v == 42 && s == Joined && e == nil }()
	}
	await(t, func() bool { return c.Stats().Joins == 64 })
	cancel()
	if !errors.Is(<-first, context.Canceled) {
		t.Fatal("cancel failed")
	}
	close(gate)
	for i := 0; i < 64; i++ {
		if !<-results {
			t.Fatal("joined result")
		}
	}
	if c.Stats().Loads != 1 {
		t.Fatal(c.Stats())
	}
}
func TestInvalidateAndCapacity(t *testing.T) {
	slow, second := make(chan struct{}), make(chan struct{})
	var seq atomic.Int32
	c, _ := New(config(), func(ctx context.Context, k string) (int, error) {
		id := int(seq.Add(1))
		if id == 1 {
			<-slow
		} else {
			<-second
		}
		return id, nil
	})
	results := make(chan int, 2)
	read := func() { v, _, _ := c.Get(bg, "key"); results <- v }
	go read()
	await(t, func() bool { return seq.Load() == 1 })
	c.Invalidate("key")
	go read()
	await(t, func() bool { return seq.Load() == 2 })
	if _, _, e := c.Get(bg, "other"); !errors.Is(e, ErrBusy) {
		t.Fatal(e)
	}
	close(second)
	if <-results != 2 {
		t.Fatal("new generation")
	}
	close(slow)
	if <-results != 1 {
		t.Fatal("old generation")
	}
	if v, s, _ := c.Get(bg, "key"); v != 2 || s != Hit {
		t.Fatal(v, s)
	}
}
func TestGraceAndRetry(t *testing.T) {
	var clock atomic.Int64
	seq := 0
	c, _ := New(config(), func(ctx context.Context, k string) (int, error) {
		seq++
		if seq == 2 {
			return 0, errors.New("offline")
		}
		return seq, nil
	})
	c.now = func() time.Time { return time.UnixMilli(clock.Load()) }
	check := func(ms int64, value int, source Source) {
		t.Helper()
		clock.Store(ms)
		if v, s, e := c.Get(bg, "x"); e != nil || v != value || s != source {
			t.Fatal(ms, v, s, e)
		}
		await(t, func() bool { return c.Stats().Active == 0 })
	}
	check(0, 1, Load)
	check(999, 1, Hit)
	check(1000, 1, Stale)
	check(1499, 1, Stale)
	if c.Stats().Loads != 2 {
		t.Fatal("retry storm")
	}
	check(1500, 1, Stale)
	check(1501, 3, Hit)
	check(4500, 4, Load)
}
func TestLRUAndTimeout(t *testing.T) {
	c, _ := New(config(), func(ctx context.Context, k string) (string, error) { return k, nil })
	for _, k := range []string{"a", "b", "a", "c", "b"} {
		c.Get(bg, k)
	}
	if c.Stats().Evictions != 2 || c.Stats().Entries != 2 {
		t.Fatal(c.Stats())
	}
	cfg := config()
	cfg.Timeout = 5 * time.Millisecond
	d, _ := New(cfg, func(ctx context.Context, k string) (int, error) { <-ctx.Done(); return 0, ctx.Err() })
	if _, _, e := d.Get(bg, "a"); !errors.Is(e, context.DeadlineExceeded) {
		t.Fatal(e)
	}
	if d.Stats().Entries != 0 {
		t.Fatal("failure cached")
	}
}
