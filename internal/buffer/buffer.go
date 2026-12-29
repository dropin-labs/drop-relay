package buffer

import (
	"context"
	"errors"
	"time"
)

var (
	// ErrBufferFull indicates that the buffer has reached maximum capacity.
	ErrBufferFull = errors.New("buffer capacity exceeded")
	// ErrBufferClosed indicates that the buffer has been closed.
	ErrBufferClosed = errors.New("buffer is closed")
	// ErrNotFound indicates the specified message was not found.
	ErrNotFound = errors.New("message not found in buffer")
	// ErrTimeout indicates a dequeue operation timed out.
	ErrTimeout = errors.New("dequeue operation timed out")
	// ErrPermanent indicates a non-retryable delivery failure (e.g. SMTP 5xx).
	ErrPermanent = errors.New("permanent delivery failure")
)

type permanentError struct {
	err error
}

func (e *permanentError) Error() string {
	if e.err == nil {
		return ErrPermanent.Error()
	}
	return e.err.Error()
}

func (e *permanentError) Unwrap() error {
	return e.err
}

func (e *permanentError) Is(target error) bool {
	return target == ErrPermanent
}

// MarkPermanent wraps err so buffer.Nack dead-letters the message immediately without retry.
func MarkPermanent(err error) error {
	if err == nil {
		return nil
	}
	return &permanentError{err: err}
}

// IsPermanent reports whether err represents a non-retryable delivery failure.
func IsPermanent(err error) bool {
	return errors.Is(err, ErrPermanent)
}

// Message encapsulates a normalized email ready for transport.
type Message struct {
	ID         string            `json:"id"`
	From       string            `json:"from"`
	FromName   string            `json:"from_name,omitempty"`
	To         []string          `json:"to"`
	Cc         []string          `json:"cc,omitempty"`
	Bcc        []string          `json:"bcc,omitempty"`
	Subject    string            `json:"subject"`
	Text       string            `json:"text,omitempty"`
	HTML       string            `json:"html,omitempty"`
	Headers    map[string]string `json:"headers,omitempty"`
	Raw        []byte            `json:"raw,omitempty"`
	Attempts   int               `json:"attempts"`
	LastError  string            `json:"last_error,omitempty"`
	SendAt     time.Time         `json:"send_at,omitempty"`
	EnqueuedAt time.Time         `json:"enqueued_at"`
}

// QueueStats reports a point-in-time snapshot of active (non-acked, non-dead-lettered) spool backlog.
type QueueStats struct {
	Total     int64 // Total active messages: Ready + Scheduled
	Ready     int64 // Immediately dispatchable + in-flight messages
	Scheduled int64 // Future-scheduled + retry-backoff messages
}

// StatsProvider is optionally implemented by buffers that expose a breakdown of ready vs.
// scheduled backlog without blocking Prometheus /metrics scrapes on network I/O.
type StatsProvider interface {
	Stats(ctx context.Context) (QueueStats, error)
}

// Buffer defines the contract for email spooling and backpressure control.
type Buffer interface {
	Enqueue(ctx context.Context, msg *Message) error
	Dequeue(ctx context.Context) (*Message, error)
	Ack(ctx context.Context, id string) error
	Nack(ctx context.Context, id string, err error) error
	// Depth returns the total active (undelivered, non-dead-lettered) message count (Ready + Scheduled).
	Depth(ctx context.Context) (int64, error)
	Close() error
}
