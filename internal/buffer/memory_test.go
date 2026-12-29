package buffer

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestMemoryBuffer_EnqueueDequeue(t *testing.T) {
	buf := NewMemoryBuffer(5)
	defer buf.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	msg := &Message{
		ID:      "msg-1",
		From:    "sender@example.com",
		To:      []string{"recipient@example.com"},
		Subject: "Test Subject",
		Text:    "Test Body",
	}

	if err := buf.Enqueue(ctx, msg); err != nil {
		t.Fatalf("Enqueue failed: %v", err)
	}

	depth, err := buf.Depth(ctx)
	if err != nil || depth != 1 {
		t.Fatalf("Expected depth 1, got %d (err: %v)", depth, err)
	}

	deq, err := buf.Dequeue(ctx)
	if err != nil {
		t.Fatalf("Dequeue failed: %v", err)
	}

	if deq.ID != "msg-1" {
		t.Fatalf("Expected msg-1, got %s", deq.ID)
	}

	if err := buf.Ack(ctx, deq.ID); err != nil {
		t.Fatalf("Ack failed: %v", err)
	}
}

func TestMemoryBuffer_CapacityExceeded(t *testing.T) {
	buf := NewMemoryBuffer(2)
	defer buf.Close()

	ctx := context.Background()

	_ = buf.Enqueue(ctx, &Message{ID: "msg-1"})
	_ = buf.Enqueue(ctx, &Message{ID: "msg-2"})

	err := buf.Enqueue(ctx, &Message{ID: "msg-3"})
	if err != ErrBufferFull {
		t.Fatalf("Expected ErrBufferFull, got %v", err)
	}
}

func TestMemoryBuffer_ScheduledCapacityAndPermanentNack(t *testing.T) {
	buf := NewMemoryBufferWithOptions(MemoryBufferOptions{
		ReadyCapacity:     2,
		ScheduledCapacity: 1,
		MaxAttempts:       3,
	})
	defer buf.Close()

	ctx := context.Background()
	future := time.Now().UTC().Add(1 * time.Hour)

	if err := buf.Enqueue(ctx, &Message{ID: "sched-1", SendAt: future}); err != nil {
		t.Fatalf("expected first scheduled enqueue to succeed: %v", err)
	}
	if err := buf.Enqueue(ctx, &Message{ID: "sched-2", SendAt: future}); err != ErrBufferFull {
		t.Fatalf("expected ErrBufferFull for scheduled capacity overflow, got %v", err)
	}

	// Permanent failure must drop immediately without retry
	if err := buf.Enqueue(ctx, &Message{ID: "perm-1"}); err != nil {
		t.Fatalf("enqueue perm-1: %v", err)
	}
	deq, err := buf.Dequeue(ctx)
	if err != nil {
		t.Fatalf("dequeue perm-1: %v", err)
	}
	if err := buf.Nack(ctx, deq.ID, MarkPermanent(errors.New("550 invalid"))); err == nil {
		t.Fatalf("expected error on permanent Nack")
	}
}

func TestMemoryBuffer_DepthAndStatsLifecycle(t *testing.T) {
	buf := NewMemoryBufferWithOptions(MemoryBufferOptions{
		ReadyCapacity:     10,
		ScheduledCapacity: 10,
		MaxAttempts:       3,
	})
	defer buf.Close()

	ctx := context.Background()
	assertStats := func(wantTotal, wantReady, wantSched int64, label string) {
		t.Helper()
		st, err := buf.Stats(ctx)
		if err != nil {
			t.Fatalf("%s: Stats error: %v", label, err)
		}
		d, err := buf.Depth(ctx)
		if err != nil {
			t.Fatalf("%s: Depth error: %v", label, err)
		}
		if d != wantTotal || st.Total != wantTotal || st.Ready != wantReady || st.Scheduled != wantSched {
			t.Fatalf("%s: got depth=%d stats=%+v, want total=%d ready=%d sched=%d",
				label, d, st, wantTotal, wantReady, wantSched)
		}
	}

	assertStats(0, 0, 0, "initial")

	// 1. Immediate enqueue + scheduled enqueue
	if err := buf.Enqueue(ctx, &Message{ID: "imm-1"}); err != nil {
		t.Fatalf("enqueue imm-1: %v", err)
	}
	if err := buf.Enqueue(ctx, &Message{ID: "sched-1", SendAt: time.Now().UTC().Add(1 * time.Hour)}); err != nil {
		t.Fatalf("enqueue sched-1: %v", err)
	}
	assertStats(2, 1, 1, "after immediate + scheduled enqueue")

	// 2. Dequeue moves message in-flight (still counted as Ready until Ack/Nack)
	deq, err := buf.Dequeue(ctx)
	if err != nil || deq.ID != "imm-1" {
		t.Fatalf("dequeue imm-1: msg=%v err=%v", deq, err)
	}
	assertStats(2, 1, 1, "while in-flight")

	// 3. Transient Nack moves message from Ready to Scheduled (retry backoff)
	if err := buf.Nack(ctx, deq.ID, errors.New("421 tempfail")); err != nil {
		t.Fatalf("transient nack: %v", err)
	}
	assertStats(2, 0, 2, "after transient nack")

	// 4. Acking a scheduled message cancels its timer and decrements Scheduled
	if err := buf.Ack(ctx, "sched-1"); err != nil {
		t.Fatalf("ack sched-1: %v", err)
	}
	assertStats(1, 0, 1, "after acking scheduled")

	// 5. Wait for retry timer promotion -> dequeue -> Ack -> duplicate Ack (no underflow)
	waitCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	deq2, err := buf.Dequeue(waitCtx)
	if err != nil || deq2.ID != "imm-1" {
		t.Fatalf("dequeue retried imm-1: msg=%v err=%v", deq2, err)
	}
	assertStats(1, 1, 0, "after retry promotion")

	if err := buf.Ack(ctx, deq2.ID); err != nil {
		t.Fatalf("ack imm-1: %v", err)
	}
	if err := buf.Ack(ctx, deq2.ID); err != nil {
		t.Fatalf("duplicate ack imm-1: %v", err)
	}
	assertStats(0, 0, 0, "after drain + duplicate ack")
}

func TestMemoryBuffer_SaturationDoesNotOvershootReadyDepth(t *testing.T) {
	const capSize = 3
	buf := NewMemoryBuffer(capSize)
	defer buf.Close()

	ctx := context.Background()
	for i := 0; i < capSize; i++ {
		if err := buf.Enqueue(ctx, &Message{ID: fmt.Sprintf("fill-%d", i)}); err != nil {
			t.Fatalf("fill %d: %v", i, err)
		}
	}

	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				if err := buf.Enqueue(ctx, &Message{ID: fmt.Sprintf("drop-%d-%d", worker, i)}); !errors.Is(err, ErrBufferFull) {
					t.Errorf("expected ErrBufferFull, got %v", err)
				}
				st, _ := buf.Stats(ctx)
				if st.Ready > capSize {
					t.Errorf("readyDepth overshot capacity during 503 saturation: got %d > %d", st.Ready, capSize)
				}
			}
		}(w)
	}
	wg.Wait()
}
