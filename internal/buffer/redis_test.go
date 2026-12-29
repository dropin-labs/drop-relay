package buffer

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func TestRedisBuffer_CachedStatsNonBlockingAndCleanClose(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	b := &RedisBuffer{
		stream:   "test_stream",
		group:    "test_group",
		bgCtx:    ctx,
		bgCancel: cancel,
	}
	b.depthCache.Store(42)
	b.depthUpdatedAt.Store(time.Now().UnixNano())

	start := time.Now()
	st, err := b.Stats(context.Background())
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("Stats returned unexpected error: %v", err)
	}
	if st.Total != 42 || st.Ready != 42 || st.Scheduled != 0 {
		t.Fatalf("unexpected cached stats: %+v", st)
	}
	if elapsed > 50*time.Millisecond {
		t.Fatalf("Stats took too long (should be non-blocking cache read): %v", elapsed)
	}

	// Verify StatsProvider contract is satisfied
	var _ StatsProvider = b

	// Stale timestamp with nil client must not panic or leak goroutines on Close
	b.depthUpdatedAt.Store(0)
	if _, err := b.Stats(context.Background()); err != nil {
		t.Fatalf("stale Stats error: %v", err)
	}
	if err := b.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	// Idempotent double Close
	if err := b.Close(); err != nil {
		t.Fatalf("second Close failed: %v", err)
	}
}

func TestRedisBuffer_StatsErrorRespectsCooldown(t *testing.T) {
	// Bind and immediately close a local TCP port to guarantee fast ECONNREFUSED.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	deadAddr := ln.Addr().String()
	_ = ln.Close()

	client := redis.NewClient(&redis.Options{
		Addr:        deadAddr,
		MaxRetries:  0,
		DialTimeout: 200 * time.Millisecond,
	})
	ctx, cancel := context.WithCancel(context.Background())
	b := &RedisBuffer{
		client:   client,
		stream:   "test_stream",
		group:    "test_group",
		bgCtx:    ctx,
		bgCancel: cancel,
	}
	b.depthCache.Store(7)

	// Trigger initial stale refresh against closed Redis port; must update depthAttemptedAt on error.
	st, err := b.Stats(context.Background())
	if err != nil || st.Total != 7 {
		t.Fatalf("unexpected stats: %+v err=%v", st, err)
	}
	firstAttempt := b.depthAttemptedAt.Load()
	if firstAttempt == 0 {
		t.Fatalf("expected depthAttemptedAt to be recorded immediately on refresh trigger")
	}

	// Wait briefly for failed refresh goroutine to complete, then scrape repeatedly within 5s TTL.
	deadline := time.Now().Add(2 * time.Second)
	for b.refreshing.Load() && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	afterErrAttempt := b.depthAttemptedAt.Load()
	for i := 0; i < 5; i++ {
		st, err := b.Stats(context.Background())
		if err != nil || st.Total != 7 {
			t.Fatalf("scrape %d: unexpected stats=%+v err=%v", i, st, err)
		}
	}
	if b.depthAttemptedAt.Load() != afterErrAttempt {
		t.Fatalf("expected failed refresh to obey 5s cooldown without re-attempting on every scrape")
	}

	if err := b.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
}
