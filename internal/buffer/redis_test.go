package buffer

import (
	"context"
	"testing"
	"time"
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
