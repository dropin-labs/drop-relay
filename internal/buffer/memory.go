package buffer

import (
	"context"
	"fmt"
	"log"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dropin-labs/drop-relay/internal/metrics"
)

// MemoryBufferOptions tunes capacity and retry limits for MemoryBuffer.
type MemoryBufferOptions struct {
	ReadyCapacity     int
	ScheduledCapacity int
	MaxAttempts       int
}

// MemoryBuffer is an in-memory channel-backed buffer with bounded capacity and in-flight tracking.
type MemoryBuffer struct {
	queue             chan *Message
	inFlight          map[string]*Message
	mu                sync.RWMutex
	capacity          int
	scheduledCapacity int
	maxAttempts       int
	closed            atomic.Bool
	stopCh            chan struct{}
	sendWg            sync.WaitGroup
	timersMu          sync.Mutex
	timers            map[string]*time.Timer
}

// NewMemoryBuffer creates a thread-safe bounded in-memory buffer with default options.
func NewMemoryBuffer(capacity int) *MemoryBuffer {
	return NewMemoryBufferWithOptions(MemoryBufferOptions{
		ReadyCapacity:     capacity,
		ScheduledCapacity: capacity,
		MaxAttempts:       defaultMaxDeliveryAttempts,
	})
}

// NewMemoryBufferWithOptions creates a thread-safe bounded in-memory buffer.
func NewMemoryBufferWithOptions(opts MemoryBufferOptions) *MemoryBuffer {
	if opts.ReadyCapacity <= 0 {
		opts.ReadyCapacity = 10000
	}
	if opts.ScheduledCapacity <= 0 {
		opts.ScheduledCapacity = opts.ReadyCapacity
	}
	if opts.MaxAttempts <= 0 {
		opts.MaxAttempts = defaultMaxDeliveryAttempts
	}
	return &MemoryBuffer{
		queue:             make(chan *Message, opts.ReadyCapacity),
		inFlight:          make(map[string]*Message),
		capacity:          opts.ReadyCapacity,
		scheduledCapacity: opts.ScheduledCapacity,
		maxAttempts:       opts.MaxAttempts,
		stopCh:            make(chan struct{}),
		timers:            make(map[string]*time.Timer),
	}
}

// Enqueue adds a message to the buffer or schedules it for deferred dispatch.
func (b *MemoryBuffer) Enqueue(ctx context.Context, msg *Message) error {
	if b.closed.Load() {
		return ErrBufferClosed
	}

	if msg == nil {
		return fmt.Errorf("cannot enqueue nil message")
	}

	if msg.EnqueuedAt.IsZero() {
		msg.EnqueuedAt = time.Now().UTC()
	}

	if !msg.SendAt.IsZero() && msg.SendAt.After(time.Now().UTC()) {
		return b.schedule(msg)
	}

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-b.stopCh:
		return ErrBufferClosed
	case b.queue <- msg:
		return nil
	default:
		return ErrBufferFull
	}
}

func (b *MemoryBuffer) schedule(msg *Message) error {
	delay := time.Until(msg.SendAt)
	if delay <= 0 {
		if !b.sendQueue(msg) {
			return ErrBufferClosed
		}
		return nil
	}

	b.timersMu.Lock()
	defer b.timersMu.Unlock()

	if b.closed.Load() {
		return ErrBufferClosed
	}
	if _, exists := b.timers[msg.ID]; !exists && len(b.timers) >= b.scheduledCapacity {
		return ErrBufferFull
	}

	timer := time.AfterFunc(delay, func() {
		b.timersMu.Lock()
		delete(b.timers, msg.ID)
		b.timersMu.Unlock()

		b.sendQueue(msg)
	})

	if prev, ok := b.timers[msg.ID]; ok {
		prev.Stop()
	}
	b.timers[msg.ID] = timer
	return nil
}

func (b *MemoryBuffer) sendQueue(msg *Message) bool {
	b.mu.RLock()
	if b.closed.Load() {
		b.mu.RUnlock()
		return false
	}
	b.sendWg.Add(1)
	b.mu.RUnlock()
	defer b.sendWg.Done()

	select {
	case <-b.stopCh:
		return false
	case b.queue <- msg:
		return true
	}
}

// Dequeue retrieves the next message from the buffer, blocking until one is available or context ends.
func (b *MemoryBuffer) Dequeue(ctx context.Context) (*Message, error) {
	if b.closed.Load() && len(b.queue) == 0 {
		return nil, ErrBufferClosed
	}

	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-b.stopCh:
		// Attempt non-blocking drain if items remain
		select {
		case msg, ok := <-b.queue:
			if ok && msg != nil {
				b.trackInFlight(msg)
				return msg, nil
			}
		default:
		}
		return nil, ErrBufferClosed
	case msg, ok := <-b.queue:
		if !ok || msg == nil {
			return nil, ErrBufferClosed
		}
		b.trackInFlight(msg)
		return msg, nil
	}
}

func (b *MemoryBuffer) trackInFlight(msg *Message) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.inFlight[msg.ID] = msg
}

// Ack confirms successful processing of a message and removes it from the in-flight tracker.
func (b *MemoryBuffer) Ack(_ context.Context, id string) error {
	b.timersMu.Lock()
	if t, ok := b.timers[id]; ok {
		t.Stop()
		delete(b.timers, id)
	}
	b.timersMu.Unlock()

	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.inFlight, id)
	return nil
}

// Nack handles failed processing by incrementing retry counter and scheduling re-enqueue with backoff,
// or dropping immediately on permanent errors / retry exhaustion.
func (b *MemoryBuffer) Nack(_ context.Context, id string, err error) error {
	b.mu.Lock()
	msg, exists := b.inFlight[id]
	if exists {
		delete(b.inFlight, id)
	}
	b.mu.Unlock()

	if !exists || msg == nil {
		return ErrNotFound
	}

	msg.Attempts++
	if err != nil {
		msg.LastError = err.Error()
	}

	permanent := IsPermanent(err)
	if permanent || msg.Attempts >= b.maxAttempts {
		reason := "max_attempts"
		if permanent {
			reason = "permanent_smtp_error"
		}
		metrics.DeadLetteredTotal.WithLabelValues(reason).Inc()
		log.Printf("[ERROR] MemoryBuffer dropped message: id=%s attempts=%d reason=%s err=%v", id, msg.Attempts, reason, err)
		return fmt.Errorf("message %s dropped (%s after %d attempts): %w", id, reason, msg.Attempts, err)
	}

	// Schedule capped exponential backoff without dropping when queue is temporarily full.
	backoff := computeBackoffDelay(msg.Attempts)
	msg.SendAt = time.Now().UTC().Add(backoff)

	b.timersMu.Lock()
	if b.closed.Load() {
		b.timersMu.Unlock()
		return ErrBufferClosed
	}
	timer := time.AfterFunc(backoff, func() {
		b.timersMu.Lock()
		delete(b.timers, msg.ID)
		b.timersMu.Unlock()

		b.sendQueue(msg)
	})
	if prev, ok := b.timers[msg.ID]; ok {
		prev.Stop()
	}
	b.timers[msg.ID] = timer
	b.timersMu.Unlock()

	return nil
}

// Depth returns the current number of queued messages waiting for dispatch.
func (b *MemoryBuffer) Depth(_ context.Context) (int64, error) {
	return int64(len(b.queue)), nil
}

// Close shuts down the buffer cleanly.
func (b *MemoryBuffer) Close() error {
	b.mu.Lock()
	if !b.closed.CompareAndSwap(false, true) {
		b.mu.Unlock()
		return nil
	}
	close(b.stopCh)

	b.timersMu.Lock()
	for _, t := range b.timers {
		t.Stop()
	}
	b.timers = make(map[string]*time.Timer)
	b.timersMu.Unlock()
	b.mu.Unlock()

	b.sendWg.Wait()
	return nil
}
