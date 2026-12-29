# Breakwater

When a live score expires, a hundred clients can ask for the same update at once. This Go package shares the lookup and lets each client stop waiting independently.

## Run

Use Go 1.24 or newer with a C compiler for the race detector.

    go run ./cmd/demo
    go test -race -count=10 ./...

[The demo](cmd/demo/main.go) holds the upstream response until all callers have arrived. It prints one load and 99 joins across 100 clients. This is a controlled concurrency test, not a throughput measurement.

## Read policy

| State | Return to caller | Work started |
| --- | --- | --- |
| Fresh | Cached value | None |
| Within grace period | Stale value | One refresh if capacity and backoff permit |
| Missing or expired | Wait on the shared result | One load per active key |
| Missing and saturated | ErrBusy | None unless already in flight |

[New](cache.go) accepts a capacity in entries, a global limit on upstream calls, a TTL, a stale grace period, a loader timeout and an optional retry delay. The loader receives a context with its own deadline. Values must be immutable or copied by the caller.

    c, err := breakwater.New(breakwater.Config{
        Capacity: 1000, MaxLoads: 8, TTL: time.Minute,
        Grace: 30*time.Second, Timeout: 2*time.Second, RetryAfter: time.Second,
    }, fetchScore)

Here `fetchScore` has signature `func(context.Context, string) (string, error)`. After handling the constructor error, call `value, source, err := c.Get(ctx, key)`.

## Why invalidation needs a generation check

A slow read can finish after invalidation and overwrite a newer value. Each load owns a unique flight object. Invalidation detaches that object and removes its entry. Only the flight still registered for a key can publish. Old callers still receive their original reply and the work still counts toward the concurrency limit until it exits.

[Tests](cache_test.go) force the older read to finish last. They also check cancellation, expiry, LRU eviction and retry timing with a controlled clock. The map and LRU share a mutex. Fetches run outside it. Loaders must honor cancellation and return normally. Coordination is local to one process.
