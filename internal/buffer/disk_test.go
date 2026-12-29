package buffer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestDiskBuffer_EnqueueDequeueAck(t *testing.T) {
	tmpDir := t.TempDir()

	buf, err := NewDiskBuffer(tmpDir, 100)
	if err != nil {
		t.Fatalf("failed initializing disk buffer: %v", err)
	}
	defer buf.Close()

	ctx := context.Background()
	msg := &Message{
		ID:         "test_msg_001",
		From:       "sender@example.com",
		To:         []string{"recipient@example.com"},
		Subject:    "Persistent Disk Test",
		Text:       "Hello from disk buffer",
		EnqueuedAt: time.Now().UTC(),
	}

	if err := buf.Enqueue(ctx, msg); err != nil {
		t.Fatalf("failed enqueuing: %v", err)
	}

	// Verify file exists in spool/ready on disk
	spoolFile := filepath.Join(tmpDir, "spool", "ready", "test_msg_001.json")
	if _, err := os.Stat(spoolFile); err != nil {
		t.Fatalf("expected spool file to exist on disk: %v", err)
	}

	// Dequeue lazily loads from disk
	deqMsg, err := buf.Dequeue(ctx)
	if err != nil {
		t.Fatalf("failed dequeuing: %v", err)
	}
	if deqMsg.ID != "test_msg_001" || deqMsg.Text != "Hello from disk buffer" {
		t.Errorf("unexpected dequeued message: %+v", deqMsg)
	}

	// Ack
	if err := buf.Ack(ctx, deqMsg.ID); err != nil {
		t.Fatalf("failed acking: %v", err)
	}

	// Verify file is unlinked on disk
	if _, err := os.Stat(spoolFile); !os.IsNotExist(err) {
		t.Errorf("expected spool file to be unlinked after Ack")
	}

	// Duplicate Ack must NOT underflow depth
	if err := buf.Ack(ctx, deqMsg.ID); err != nil {
		t.Fatalf("duplicate ack failed: %v", err)
	}
	if d, _ := buf.Depth(ctx); d != 0 {
		t.Fatalf("expected depth 0 after duplicate Ack, got %d", d)
	}
	if buf.ReadyDepth() != 0 {
		t.Fatalf("expected readyDepth 0, got %d", buf.ReadyDepth())
	}
}

func TestDiskBuffer_CrashRecoveryAcrossRestarts(t *testing.T) {
	tmpDir := t.TempDir()
	ctx := context.Background()

	// 1. First instance writes 3 messages then crashes/stops
	buf1, err := NewDiskBuffer(tmpDir, 100)
	if err != nil {
		t.Fatalf("failed initializing disk buffer: %v", err)
	}

	for _, id := range []string{"msg_a", "msg_b", "msg_c"} {
		msg := &Message{
			ID:         id,
			From:       "sender@example.com",
			To:         []string{"recipient@example.com"},
			Subject:    "Recovery Test " + id,
			EnqueuedAt: time.Now().UTC(),
		}
		if err := buf1.Enqueue(ctx, msg); err != nil {
			t.Fatalf("failed enqueuing: %v", err)
		}
	}

	_ = buf1.Close()

	// 2. Second instance starts up pointing to same directory
	buf2, err := NewDiskBuffer(tmpDir, 100)
	if err != nil {
		t.Fatalf("failed initializing recovered disk buffer: %v", err)
	}
	defer buf2.Close()

	depth, err := buf2.Depth(ctx)
	if err != nil {
		t.Fatalf("failed getting depth: %v", err)
	}
	if depth != 3 {
		t.Errorf("expected recovered depth of 3, got: %d", depth)
	}

	recoveredIDs := make(map[string]bool)
	for i := 0; i < 3; i++ {
		deq, err := buf2.Dequeue(ctx)
		if err != nil {
			t.Fatalf("failed dequeuing recovered item %d: %v", i, err)
		}
		recoveredIDs[deq.ID] = true
		_ = buf2.Ack(ctx, deq.ID)
	}

	for _, id := range []string{"msg_a", "msg_b", "msg_c"} {
		if !recoveredIDs[id] {
			t.Errorf("expected recovered message %s was not retrieved", id)
		}
	}
}

func TestDiskBuffer_ScheduledDispatch(t *testing.T) {
	tmpDir := t.TempDir()

	buf, err := NewDiskBuffer(tmpDir, 100)
	if err != nil {
		t.Fatalf("failed initializing disk buffer: %v", err)
	}
	defer buf.Close()

	ctx := context.Background()
	scheduledTime := time.Now().UTC().Add(150 * time.Millisecond)
	msg := &Message{
		ID:         "sched_001",
		From:       "sender@example.com",
		To:         []string{"recipient@example.com"},
		Subject:    "Scheduled Email",
		SendAt:     scheduledTime,
		EnqueuedAt: time.Now().UTC(),
	}

	if err := buf.Enqueue(ctx, msg); err != nil {
		t.Fatalf("failed enqueuing scheduled message: %v", err)
	}

	// Immediate dequeue with short timeout should timeout because message is scheduled for future
	timeoutCtx, cancel := context.WithTimeout(ctx, 30*time.Millisecond)
	_, err = buf.Dequeue(timeoutCtx)
	cancel()
	if err == nil {
		t.Fatalf("expected Dequeue to wait for SendAt, but got message immediately")
	}

	// Dequeue with context covering the scheduled time should succeed
	waitCtx, waitCancel := context.WithTimeout(ctx, 1*time.Second)
	defer waitCancel()
	deqMsg, err := buf.Dequeue(waitCtx)
	if err != nil {
		t.Fatalf("expected Dequeue to succeed after SendAt: %v", err)
	}
	if deqMsg.ID != "sched_001" {
		t.Fatalf("expected msg sched_001, got: %s", deqMsg.ID)
	}
	_ = buf.Ack(ctx, deqMsg.ID)
}

func TestDiskBuffer_OrphanedTmpPurgedOnStartup(t *testing.T) {
	tmpDir := t.TempDir()

	orphanTmp := filepath.Join(tmpDir, "tmp", "crashed_write.tmp")
	if err := os.MkdirAll(filepath.Dir(orphanTmp), 0750); err != nil {
		t.Fatalf("failed creating tmp dir: %v", err)
	}
	if err := os.WriteFile(orphanTmp, []byte("corrupt-partial-json"), 0600); err != nil {
		t.Fatalf("failed writing simulated crashed tmp file: %v", err)
	}

	buf, err := NewDiskBuffer(tmpDir, 100)
	if err != nil {
		t.Fatalf("failed initializing disk buffer: %v", err)
	}
	defer buf.Close()

	if _, err := os.Stat(orphanTmp); !os.IsNotExist(err) {
		t.Errorf("expected orphaned .tmp file to be purged on startup, but it still exists")
	}
}

func TestDiskBuffer_OverflowRecoveryBeyondCapacity(t *testing.T) {
	tmpDir := t.TempDir()

	// Seed legacy flat spool/*.json files to verify v0.1.x upgrade migration + overflow recovery
	spoolDir := filepath.Join(tmpDir, "spool")
	if err := os.MkdirAll(spoolDir, 0750); err != nil {
		t.Fatalf("failed creating spool dir: %v", err)
	}

	const totalMessages = 10
	for i := 0; i < totalMessages; i++ {
		id := fmt.Sprintf("overflow_msg_%02d", i)
		msg := &Message{
			ID:         id,
			From:       "sender@example.com",
			To:         []string{"recipient@example.com"},
			Subject:    "Overflow Test " + id,
			EnqueuedAt: time.Now().UTC(),
		}
		data, _ := json.Marshal(msg)
		if err := os.WriteFile(filepath.Join(spoolDir, id+".json"), data, 0600); err != nil {
			t.Fatalf("failed seeding spool file: %v", err)
		}
	}

	// Initialize buffer with capacity of only 3 (less than total 10)
	buf, err := NewDiskBuffer(tmpDir, 3)
	if err != nil {
		t.Fatalf("failed initializing disk buffer: %v", err)
	}
	defer buf.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	dequeuedIDs := make(map[string]bool)
	for i := 0; i < totalMessages; i++ {
		msg, err := buf.Dequeue(ctx)
		if err != nil {
			t.Fatalf("failed dequeuing message %d: %v", i, err)
		}
		dequeuedIDs[msg.ID] = true
		_ = buf.Ack(ctx, msg.ID)
	}

	if len(dequeuedIDs) != totalMessages {
		t.Fatalf("expected %d unique messages dequeued, got %d", totalMessages, len(dequeuedIDs))
	}

	depth, _ := buf.Depth(ctx)
	if depth != 0 {
		t.Fatalf("expected depth 0 after acking all, got %d", depth)
	}
}

func TestDiskBuffer_StartupDeduplicatesReadyAndScheduled(t *testing.T) {
	tmpDir := t.TempDir()
	readyDir := filepath.Join(tmpDir, "spool", "ready")
	schedDir := filepath.Join(tmpDir, "spool", "scheduled")
	if err := os.MkdirAll(readyDir, 0750); err != nil {
		t.Fatalf("mkdir ready: %v", err)
	}
	if err := os.MkdirAll(schedDir, 0750); err != nil {
		t.Fatalf("mkdir scheduled: %v", err)
	}

	// Simulate crash during Nack after writing scheduled/ (attempt=2) before unlinking ready/ (attempt=1)
	id := "dup_crash_001"
	staleReady := &Message{ID: id, From: "a@example.com", To: []string{"b@example.com"}, Attempts: 1}
	retryTime := time.Now().UTC().Add(120 * time.Millisecond)
	newerSched := &Message{ID: id, From: "a@example.com", To: []string{"b@example.com"}, Attempts: 2, SendAt: retryTime, LastError: "421 tempfail"}

	rawReady, _ := json.Marshal(staleReady)
	rawSched, _ := json.Marshal(newerSched)

	readyPath := filepath.Join(readyDir, id+".json")
	schedPath := filepath.Join(schedDir, formatScheduledFilename(retryTime, id))
	if err := os.WriteFile(readyPath, rawReady, 0600); err != nil {
		t.Fatalf("write ready: %v", err)
	}
	if err := os.WriteFile(schedPath, rawSched, 0600); err != nil {
		t.Fatalf("write sched: %v", err)
	}

	buf, err := NewDiskBuffer(tmpDir, 10)
	if err != nil {
		t.Fatalf("NewDiskBuffer failed: %v", err)
	}
	defer buf.Close()

	// Stale ready/ copy must have been removed, and depth must be 1 (scheduled only).
	if _, err := os.Stat(readyPath); !os.IsNotExist(err) {
		t.Fatalf("expected stale ready/ duplicate to be removed during recovery")
	}
	if buf.ReadyDepth() != 0 || buf.ScheduledDepth() != 1 {
		t.Fatalf("expected ready=0 scheduled=1, got ready=%d scheduled=%d", buf.ReadyDepth(), buf.ScheduledDepth())
	}

	// Dequeue should receive the newer scheduled copy (Attempts == 2) once readyAt arrives.
	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()
	deq, err := buf.Dequeue(ctx)
	if err != nil {
		t.Fatalf("Dequeue failed: %v", err)
	}
	if deq.Attempts != 2 || deq.LastError != "421 tempfail" {
		t.Fatalf("expected scheduled copy (Attempts=2), got: %+v", deq)
	}
	_ = buf.Ack(ctx, deq.ID)
}

func TestDiskBuffer_NackBackoffNoOverflowAndDeadLetter(t *testing.T) {
	// Verify backoff computation never overflows int64 even at extreme attempt counts (37, 56, 64, 1000).
	for _, attempt := range []int{0, 1, 5, 10, 36, 37, 55, 56, 63, 64, 1000} {
		d := computeBackoffDelay(attempt)
		if d <= 0 || d > maxBackoffDelay {
			t.Fatalf("backoff overflow or out of bounds for attempt=%d: got %v", attempt, d)
		}
	}

	tmpDir := t.TempDir()
	buf, err := NewDiskBufferWithOptions(tmpDir, DiskBufferOptions{
		ReadyCapacity:     10,
		ScheduledCapacity: 10,
		MaxAttempts:       2,
	})
	if err != nil {
		t.Fatalf("NewDiskBufferWithOptions: %v", err)
	}
	defer buf.Close()

	ctx := context.Background()

	// 1. Transient failure reaches maxAttempts -> dead-lettered
	msg := &Message{ID: "retry_dlq_1", From: "a@example.com", To: []string{"b@example.com"}}
	if err := buf.Enqueue(ctx, msg); err != nil {
		t.Fatalf("Enqueue: %v", err)
	}

	deq1, err := buf.Dequeue(ctx)
	if err != nil {
		t.Fatalf("Dequeue 1: %v", err)
	}
	if err := buf.Nack(ctx, deq1.ID, errors.New("421 temporary failure")); err != nil {
		t.Fatalf("first transient Nack should schedule retry, got err: %v", err)
	}

	waitCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	deq2, err := buf.Dequeue(waitCtx)
	if err != nil {
		t.Fatalf("Dequeue 2 after retry backoff: %v", err)
	}
	if deq2.Attempts != 1 {
		t.Fatalf("expected Attempts=1 on retry, got %d", deq2.Attempts)
	}
	if err := buf.Nack(ctx, deq2.ID, errors.New("421 still failing")); err == nil {
		t.Fatalf("expected dead-letter error on maxAttempts exhaustion")
	}

	dlqPath := filepath.Join(tmpDir, "spool", "dead-letter", "retry_dlq_1.json")
	if _, err := os.Stat(dlqPath); err != nil {
		t.Fatalf("expected dead-letter file at %s: %v", dlqPath, err)
	}
	if d, _ := buf.Depth(ctx); d != 0 {
		t.Fatalf("expected depth 0 after dead-lettering, got %d", d)
	}

	// 2. Permanent 5xx error dead-letters immediately on attempt 1 without retry
	permMsg := &Message{ID: "perm_dlq_1", From: "a@example.com", To: []string{"b@example.com"}}
	if err := buf.Enqueue(ctx, permMsg); err != nil {
		t.Fatalf("Enqueue permMsg: %v", err)
	}
	deqPerm, err := buf.Dequeue(ctx)
	if err != nil {
		t.Fatalf("Dequeue permMsg: %v", err)
	}
	if err := buf.Nack(ctx, deqPerm.ID, MarkPermanent(errors.New("550 user unknown"))); err == nil {
		t.Fatalf("expected immediate dead-letter error for permanent failure")
	}
	permDLQPath := filepath.Join(tmpDir, "spool", "dead-letter", "perm_dlq_1.json")
	if _, err := os.Stat(permDLQPath); err != nil {
		t.Fatalf("expected permanent failure in dead-letter dir: %v", err)
	}
	if d, _ := buf.Depth(ctx); d != 0 {
		t.Fatalf("expected depth 0 after permanent dead-letter, got %d", d)
	}
}

func TestDiskBuffer_ConcurrentCapacityAndSeparateScheduledQuota(t *testing.T) {
	tmpDir := t.TempDir()
	buf, err := NewDiskBufferWithOptions(tmpDir, DiskBufferOptions{
		ReadyCapacity:     5,
		ScheduledCapacity: 3,
		MaxAttempts:       5,
	})
	if err != nil {
		t.Fatalf("NewDiskBufferWithOptions: %v", err)
	}
	defer buf.Close()

	ctx := context.Background()

	// Fill scheduled capacity completely — must NOT starve ready capacity.
	future := time.Now().UTC().Add(1 * time.Hour)
	for i := 0; i < 3; i++ {
		if err := buf.Enqueue(ctx, &Message{ID: fmt.Sprintf("sched_%d", i), SendAt: future}); err != nil {
			t.Fatalf("scheduled enqueue %d failed: %v", i, err)
		}
	}
	if err := buf.Enqueue(ctx, &Message{ID: "sched_overflow", SendAt: future}); err != ErrBufferFull {
		t.Fatalf("expected ErrBufferFull for scheduled overflow, got: %v", err)
	}

	// Blast 30 concurrent immediate Enqueues against ReadyCapacity=5 — must never block, exactly 5 succeed.
	var accepted atomic.Int32
	var rejected atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 30; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			err := buf.Enqueue(ctx, &Message{ID: fmt.Sprintf("imm_%d", idx)})
			if err == nil {
				accepted.Add(1)
			} else if errors.Is(err, ErrBufferFull) {
				rejected.Add(1)
			} else {
				t.Errorf("unexpected enqueue error: %v", err)
			}
		}(i)
	}
	wg.Wait()

	if accepted.Load() != 5 || rejected.Load() != 25 {
		t.Fatalf("expected 5 accepted / 25 ErrBufferFull, got accepted=%d rejected=%d", accepted.Load(), rejected.Load())
	}
}

func TestDiskBuffer_CorruptFileQuarantined(t *testing.T) {
	tmpDir := t.TempDir()
	readyDir := filepath.Join(tmpDir, "spool", "ready")
	if err := os.MkdirAll(readyDir, 0750); err != nil {
		t.Fatalf("mkdir: %v", err)
	}

	// Write one corrupt JSON file and one valid JSON file
	if err := os.WriteFile(filepath.Join(readyDir, "aaa_corrupt.json"), []byte("{not-json"), 0600); err != nil {
		t.Fatalf("write corrupt: %v", err)
	}
	validBytes, _ := json.Marshal(&Message{ID: "bbb_valid", From: "a@example.com", To: []string{"b@example.com"}})
	if err := os.WriteFile(filepath.Join(readyDir, "bbb_valid.json"), validBytes, 0600); err != nil {
		t.Fatalf("write valid: %v", err)
	}

	buf, err := NewDiskBuffer(tmpDir, 10)
	if err != nil {
		t.Fatalf("NewDiskBuffer: %v", err)
	}
	defer buf.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()
	msg, err := buf.Dequeue(ctx)
	if err != nil {
		t.Fatalf("Dequeue should skip corrupt file and return valid message: %v", err)
	}
	if msg.ID != "bbb_valid" {
		t.Fatalf("expected bbb_valid, got %s", msg.ID)
	}
	_ = buf.Ack(ctx, msg.ID)

	if _, err := os.Stat(filepath.Join(tmpDir, "spool", "corrupt", "aaa_corrupt.json")); err != nil {
		t.Fatalf("expected corrupt file to be quarantined: %v", err)
	}
	if d, _ := buf.Depth(ctx); d != 0 {
		t.Fatalf("expected depth 0 after quarantine + ack, got %d", d)
	}
}

func TestDiskBuffer_StatsBreakdown(t *testing.T) {
	tmpDir := t.TempDir()
	buf, err := NewDiskBuffer(tmpDir, 10)
	if err != nil {
		t.Fatalf("NewDiskBuffer: %v", err)
	}
	defer buf.Close()

	ctx := context.Background()
	if err := buf.Enqueue(ctx, &Message{ID: "ready_1", From: "a@example.com", To: []string{"b@example.com"}}); err != nil {
		t.Fatalf("enqueue ready_1: %v", err)
	}
	if err := buf.Enqueue(ctx, &Message{ID: "sched_1", From: "a@example.com", To: []string{"b@example.com"}, SendAt: time.Now().UTC().Add(1 * time.Hour)}); err != nil {
		t.Fatalf("enqueue sched_1: %v", err)
	}

	st, err := buf.Stats(ctx)
	if err != nil {
		t.Fatalf("Stats: %v", err)
	}
	if st.Total != 2 || st.Ready != 1 || st.Scheduled != 1 {
		t.Fatalf("expected {Total:2 Ready:1 Scheduled:1}, got %+v", st)
	}

	msg, err := buf.Dequeue(ctx)
	if err != nil {
		t.Fatalf("Dequeue: %v", err)
	}
	_ = buf.Ack(ctx, msg.ID)
	_ = buf.Ack(ctx, "sched_1")

	st, err = buf.Stats(ctx)
	if err != nil {
		t.Fatalf("Stats after drain: %v", err)
	}
	if st.Total != 0 || st.Ready != 0 || st.Scheduled != 0 {
		t.Fatalf("expected all-zero stats after drain, got %+v", st)
	}
}
