package buffer

import (
	"container/heap"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dropin-labs/drop-relay/internal/metrics"
)

const (
	defaultMaxDeliveryAttempts = 5
	maxBackoffExponent         = 10
	baseBackoffDelay           = 500 * time.Millisecond
	maxBackoffDelay            = 30 * time.Second
)

// DiskBufferOptions tunes capacity and retry limits for DiskBuffer.
type DiskBufferOptions struct {
	ReadyCapacity     int
	ScheduledCapacity int
	MaxAttempts       int
}

type schedEntry struct {
	id       string
	filename string
	readyAt  time.Time
	index    int
}

type schedMinHeap []*schedEntry

func (h schedMinHeap) Len() int           { return len(h) }
func (h schedMinHeap) Less(i, j int) bool { return h[i].readyAt.Before(h[j].readyAt) }
func (h schedMinHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index = i
	h[j].index = j
}
func (h *schedMinHeap) Push(x any) {
	e := x.(*schedEntry)
	e.index = len(*h)
	*h = append(*h, e)
}
func (h *schedMinHeap) Pop() any {
	old := *h
	n := len(old)
	e := old[n-1]
	old[n-1] = nil
	e.index = -1
	*h = old[:n-1]
	return e
}

// DiskBuffer implements a crash-durable, atomic, constant-RAM disk spool buffer.
//
// Full message payloads are never retained in memory: only lightweight message IDs
// and scheduled timestamps are indexed in RAM, while message bodies are read lazily
// from disk during Dequeue.
//
// On-disk layout under baseDir:
//
//	spool/ready/<id>.json               — ready-to-dispatch and in-flight messages
//	spool/scheduled/<unix_ms>_<id>.json — future-scheduled and retry-backoff messages
//	spool/dead-letter/<id>.json         — permanently failed or retry-exhausted messages
//	spool/corrupt/<filename>            — quarantined unreadable/malformed files
//	tmp/<id>.<seq>.tmp                  — atomic write staging area
type DiskBuffer struct {
	baseDir       string
	spoolDir      string
	readyDir      string
	scheduledDir  string
	deadLetterDir string
	corruptDir    string
	tmpDir        string

	readyCapacity     int
	scheduledCapacity int
	maxAttempts       int

	closed         atomic.Bool
	readyDepth     atomic.Int64
	scheduledDepth atomic.Int64
	tmpSeq         atomic.Uint64

	readyMu     sync.Mutex
	readyQueue  []string
	inFlight    map[string]struct{}
	readyNotify chan struct{}

	schedMu   sync.Mutex
	schedHeap schedMinHeap
	schedByID map[string]*schedEntry
	schedWake chan struct{}

	stopCh chan struct{}
	bgWg   sync.WaitGroup
}

// NewDiskBuffer initializes and mounts the persistent disk spool directory with default options.
func NewDiskBuffer(baseDir string, capacity int) (*DiskBuffer, error) {
	return NewDiskBufferWithOptions(baseDir, DiskBufferOptions{
		ReadyCapacity:     capacity,
		ScheduledCapacity: capacity,
		MaxAttempts:       defaultMaxDeliveryAttempts,
	})
}

// NewDiskBufferWithOptions initializes and mounts the persistent disk spool directory.
func NewDiskBufferWithOptions(baseDir string, opts DiskBufferOptions) (*DiskBuffer, error) {
	if opts.ReadyCapacity <= 0 {
		opts.ReadyCapacity = 10000
	}
	if opts.ScheduledCapacity <= 0 {
		opts.ScheduledCapacity = opts.ReadyCapacity
	}
	if opts.MaxAttempts <= 0 {
		opts.MaxAttempts = defaultMaxDeliveryAttempts
	}
	if baseDir == "" {
		baseDir = "/var/spool/drop-relay"
	}

	spoolDir := filepath.Join(baseDir, "spool")
	readyDir := filepath.Join(spoolDir, "ready")
	scheduledDir := filepath.Join(spoolDir, "scheduled")
	deadLetterDir := filepath.Join(spoolDir, "dead-letter")
	corruptDir := filepath.Join(spoolDir, "corrupt")
	tmpDir := filepath.Join(baseDir, "tmp")

	for _, dir := range []string{spoolDir, readyDir, scheduledDir, deadLetterDir, corruptDir, tmpDir} {
		if err := os.MkdirAll(dir, 0750); err != nil {
			return nil, fmt.Errorf("failed creating disk spool directory %s: %w", dir, err)
		}
	}

	b := &DiskBuffer{
		baseDir:           baseDir,
		spoolDir:          spoolDir,
		readyDir:          readyDir,
		scheduledDir:      scheduledDir,
		deadLetterDir:     deadLetterDir,
		corruptDir:        corruptDir,
		tmpDir:            tmpDir,
		readyCapacity:     opts.ReadyCapacity,
		scheduledCapacity: opts.ScheduledCapacity,
		maxAttempts:       opts.MaxAttempts,
		inFlight:          make(map[string]struct{}),
		readyNotify:       make(chan struct{}, 1),
		schedByID:         make(map[string]*schedEntry),
		schedWake:         make(chan struct{}, 1),
		stopCh:            make(chan struct{}),
	}

	// Clean orphaned .tmp fragments left from abrupt power losses or crashes
	b.cleanOrphanedTmp()

	// Crash Recovery: hydrate lightweight ID index without retaining bodies in RAM
	if err := b.recoverPending(); err != nil {
		return nil, fmt.Errorf("failed recovering disk spool on startup: %w", err)
	}

	b.bgWg.Add(1)
	go b.schedulerLoop()

	return b, nil
}

// cleanOrphanedTmp purges uncommitted temporary files from previous abrupt shutdowns.
func (b *DiskBuffer) cleanOrphanedTmp() {
	entries, err := os.ReadDir(b.tmpDir)
	if err != nil {
		return
	}
	for _, entry := range entries {
		if !entry.IsDir() && filepath.Ext(entry.Name()) == ".tmp" {
			_ = os.Remove(filepath.Join(b.tmpDir, entry.Name()))
		}
	}
}

// migrateLegacySpool moves any v0.1.x flat spool/*.json files into spool/ready or spool/scheduled.
func (b *DiskBuffer) migrateLegacySpool() error {
	entries, err := os.ReadDir(b.spoolDir)
	if err != nil {
		return err
	}

	now := time.Now().UTC()
	for _, entry := range entries {
		if entry.IsDir() || filepath.Ext(entry.Name()) != ".json" {
			continue
		}

		srcPath := filepath.Join(b.spoolDir, entry.Name())
		data, err := os.ReadFile(srcPath)
		if err != nil {
			b.quarantineFile(srcPath, entry.Name(), fmt.Sprintf("read error: %v", err))
			continue
		}

		var meta struct {
			ID     string    `json:"id"`
			SendAt time.Time `json:"send_at"`
		}
		if err := json.Unmarshal(data, &meta); err != nil {
			b.quarantineFile(srcPath, entry.Name(), fmt.Sprintf("invalid json: %v", err))
			continue
		}

		id := meta.ID
		if id == "" {
			id = strings.TrimSuffix(entry.Name(), ".json")
		}
		if err := validateMessageID(id); err != nil {
			b.quarantineFile(srcPath, entry.Name(), fmt.Sprintf("invalid message id: %v", err))
			continue
		}

		if !meta.SendAt.IsZero() && meta.SendAt.After(now) {
			dstName := formatScheduledFilename(meta.SendAt, id)
			dstPath := filepath.Join(b.scheduledDir, dstName)
			if err := os.Rename(srcPath, dstPath); err != nil {
				return fmt.Errorf("failed migrating legacy scheduled file %s: %w", entry.Name(), err)
			}
		} else {
			dstPath := filepath.Join(b.readyDir, id+".json")
			if err := os.Rename(srcPath, dstPath); err != nil {
				return fmt.Errorf("failed migrating legacy ready file %s: %w", entry.Name(), err)
			}
		}
	}
	return nil
}

// recoverPending indexes ready/ and scheduled/ by filename without reading message bodies into RAM.
// If the same message ID exists in both ready/ and scheduled/ (due to a crash during Nack between
// atomic rename into scheduled/ and unlink from ready/), the scheduled/ copy is preserved and the
// stale duplicate in ready/ is removed.
func (b *DiskBuffer) recoverPending() error {
	if err := b.migrateLegacySpool(); err != nil {
		return err
	}

	// 1. Index scheduled/ first so we can deduplicate against ready/.
	schedEntries, err := os.ReadDir(b.scheduledDir)
	if err != nil {
		return err
	}

	scheduledByID := make(map[string]*schedEntry, len(schedEntries))
	for _, entry := range schedEntries {
		if entry.IsDir() || filepath.Ext(entry.Name()) != ".json" {
			continue
		}

		readyAt, id, ok := parseScheduledFilename(entry.Name())
		if !ok || validateMessageID(id) != nil {
			b.quarantineFile(filepath.Join(b.scheduledDir, entry.Name()), entry.Name(), "malformed scheduled filename")
			continue
		}

		if prev, exists := scheduledByID[id]; exists {
			// Crash left two scheduled revisions for the same ID: keep the later retry timestamp.
			if readyAt.After(prev.readyAt) {
				_ = os.Remove(filepath.Join(b.scheduledDir, prev.filename))
				scheduledByID[id] = &schedEntry{id: id, filename: entry.Name(), readyAt: readyAt}
			} else {
				_ = os.Remove(filepath.Join(b.scheduledDir, entry.Name()))
			}
			continue
		}

		scheduledByID[id] = &schedEntry{
			id:       id,
			filename: entry.Name(),
			readyAt:  readyAt,
		}
	}

	// 2. Index ready/ second, deduplicating any ID already present in scheduled/.
	readyEntries, err := os.ReadDir(b.readyDir)
	if err != nil {
		return err
	}

	b.readyMu.Lock()
	for _, entry := range readyEntries {
		if entry.IsDir() || filepath.Ext(entry.Name()) != ".json" {
			continue
		}

		id := strings.TrimSuffix(entry.Name(), ".json")
		if validateMessageID(id) != nil {
			b.quarantineFile(filepath.Join(b.readyDir, entry.Name()), entry.Name(), "invalid ready filename")
			continue
		}

		if _, existsInScheduled := scheduledByID[id]; existsInScheduled {
			// Crash occurred between Rename into scheduled/ and Remove from ready/.
			// Keep scheduled/ (which has incremented attempts/backoff) and unlink stale ready/.
			stalePath := filepath.Join(b.readyDir, entry.Name())
			if rmErr := os.Remove(stalePath); rmErr != nil && !os.IsNotExist(rmErr) {
				log.Printf("[WARN] Failed removing stale duplicate ready spool file %s: %v", stalePath, rmErr)
			} else {
				log.Printf("[INFO] Deduplicated spool entry %s on startup (kept scheduled copy)", id)
			}
			continue
		}

		b.readyQueue = append(b.readyQueue, id)
		b.readyDepth.Add(1)
	}
	hasReady := len(b.readyQueue) > 0
	b.readyMu.Unlock()

	if hasReady {
		b.signalReady()
	}

	// 3. Populate min-heap with all recovered scheduled entries.
	b.schedMu.Lock()
	for _, se := range scheduledByID {
		heap.Push(&b.schedHeap, se)
		b.schedByID[se.id] = se
		b.scheduledDepth.Add(1)
	}
	b.schedMu.Unlock()

	return nil
}

// schedulerLoop drives all scheduled and retry-backoff deliveries using a single min-heap timer.
func (b *DiskBuffer) schedulerLoop() {
	defer b.bgWg.Done()

	var timer *time.Timer
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()

	for {
		var nextReady time.Time
		hasNext := false

		b.schedMu.Lock()
		now := time.Now().UTC()
		for len(b.schedHeap) > 0 && !b.schedHeap[0].readyAt.After(now) {
			entry := heap.Pop(&b.schedHeap).(*schedEntry)
			delete(b.schedByID, entry.id)
			b.schedMu.Unlock()

			b.promoteScheduled(entry)

			b.schedMu.Lock()
			now = time.Now().UTC()
		}
		if len(b.schedHeap) > 0 {
			nextReady = b.schedHeap[0].readyAt
			hasNext = true
		}
		b.schedMu.Unlock()

		if !hasNext {
			select {
			case <-b.stopCh:
				return
			case <-b.schedWake:
			}
			continue
		}

		waitDur := time.Until(nextReady)
		if waitDur <= 0 {
			continue
		}

		if timer == nil {
			timer = time.NewTimer(waitDur)
		} else {
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(waitDur)
		}

		select {
		case <-b.stopCh:
			return
		case <-b.schedWake:
		case <-timer.C:
		}
	}
}

func (b *DiskBuffer) promoteScheduled(entry *schedEntry) {
	schedPath := filepath.Join(b.scheduledDir, entry.filename)
	readyPath := filepath.Join(b.readyDir, entry.id+".json")

	if err := os.Rename(schedPath, readyPath); err != nil {
		if !os.IsNotExist(err) {
			log.Printf("[ERROR] Failed promoting scheduled spool file %s to ready: %v", entry.filename, err)
		}
		return
	}
	_ = syncDir(b.readyDir)

	b.scheduledDepth.Add(-1)
	b.readyDepth.Add(1)

	b.readyMu.Lock()
	if !b.closed.Load() {
		b.readyQueue = append(b.readyQueue, entry.id)
		b.readyMu.Unlock()
		b.signalReady()
		return
	}
	b.readyMu.Unlock()
}

// Enqueue atomically persists a message to disk and indexes only its ID/timestamp in memory.
func (b *DiskBuffer) Enqueue(ctx context.Context, msg *Message) error {
	if b.closed.Load() {
		return ErrBufferClosed
	}
	if msg == nil {
		return fmt.Errorf("cannot enqueue nil message")
	}
	if err := validateMessageID(msg.ID); err != nil {
		return fmt.Errorf("invalid message id: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	if msg.EnqueuedAt.IsZero() {
		msg.EnqueuedAt = time.Now().UTC()
	}

	isScheduled := !msg.SendAt.IsZero() && msg.SendAt.After(time.Now().UTC())

	// 1. Atomic CAS slot reservation BEFORE any disk I/O (eliminates TOCTOU race and blocking).
	var counter *atomic.Int64
	var limit int64
	if isScheduled {
		counter = &b.scheduledDepth
		limit = int64(b.scheduledCapacity)
	} else {
		counter = &b.readyDepth
		limit = int64(b.readyCapacity)
	}
	if !reserveSlot(counter, limit) {
		return ErrBufferFull
	}

	released := false
	releaseSlot := func() {
		if !released {
			released = true
			counter.Add(-1)
		}
	}

	payload, err := json.Marshal(msg)
	if err != nil {
		releaseSlot()
		return fmt.Errorf("failed to serialize message: %w", err)
	}

	if err := ctx.Err(); err != nil {
		releaseSlot()
		return err
	}
	if b.closed.Load() {
		releaseSlot()
		return ErrBufferClosed
	}

	var destDir, destName, destPath string
	if isScheduled {
		destDir = b.scheduledDir
		destName = formatScheduledFilename(msg.SendAt, msg.ID)
		destPath = filepath.Join(destDir, destName)
	} else {
		destDir = b.readyDir
		destName = msg.ID + ".json"
		destPath = filepath.Join(destDir, destName)
	}

	// 2. Atomic write: tmp + fsync + POSIX rename + parent directory fsync.
	if err := b.writeAtomic(msg.ID, destDir, destPath, payload); err != nil {
		releaseSlot()
		return err
	}

	// 3. Register lightweight ID in memory index (never retain *Message body in RAM).
	if isScheduled {
		b.schedMu.Lock()
		if b.closed.Load() {
			b.schedMu.Unlock()
			_ = os.Remove(destPath)
			releaseSlot()
			return ErrBufferClosed
		}
		se := &schedEntry{
			id:       msg.ID,
			filename: destName,
			readyAt:  msg.SendAt.UTC(),
		}
		heap.Push(&b.schedHeap, se)
		b.schedByID[msg.ID] = se
		b.schedMu.Unlock()
		b.signalSched()
		return nil
	}

	b.readyMu.Lock()
	if b.closed.Load() {
		b.readyMu.Unlock()
		_ = os.Remove(destPath)
		releaseSlot()
		return ErrBufferClosed
	}
	b.readyQueue = append(b.readyQueue, msg.ID)
	b.readyMu.Unlock()
	b.signalReady()
	return nil
}

// Dequeue retrieves the next ready message ID and lazily loads its JSON body from disk.
func (b *DiskBuffer) Dequeue(ctx context.Context) (*Message, error) {
	for {
		if b.closed.Load() {
			return nil, ErrBufferClosed
		}

		id, ok := b.popReadyID()
		if ok {
			msg, err := b.loadReadyMessage(id)
			if err != nil {
				// File was already removed or quarantined as corrupt; fetch next.
				continue
			}
			return msg, nil
		}

		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-b.stopCh:
			return nil, ErrBufferClosed
		case <-b.readyNotify:
		}
	}
}

func (b *DiskBuffer) popReadyID() (string, bool) {
	b.readyMu.Lock()
	defer b.readyMu.Unlock()

	if len(b.readyQueue) == 0 {
		return "", false
	}

	id := b.readyQueue[0]
	b.readyQueue[0] = "" // allow GC of string header
	b.readyQueue = b.readyQueue[1:]
	if len(b.readyQueue) == 0 && cap(b.readyQueue) > 1024 {
		b.readyQueue = nil // reclaim oversized backing array after burst
	}
	b.inFlight[id] = struct{}{}

	if len(b.readyQueue) > 0 {
		// Prevent missed wakeups when multiple workers wait on readyNotify.
		b.signalReady()
	}
	return id, true
}

func (b *DiskBuffer) loadReadyMessage(id string) (*Message, error) {
	readyPath := filepath.Join(b.readyDir, id+".json")
	data, err := os.ReadFile(readyPath)
	if err != nil {
		b.clearInFlight(id)
		if !os.IsNotExist(err) {
			b.quarantineReady(id, readyPath, fmt.Sprintf("read error: %v", err))
		}
		return nil, err
	}

	msg := new(Message)
	if err := json.Unmarshal(data, msg); err != nil {
		b.clearInFlight(id)
		b.quarantineReady(id, readyPath, fmt.Sprintf("invalid json: %v", err))
		return nil, err
	}

	if msg.ID == "" {
		msg.ID = id
	}
	return msg, nil
}

// Ack confirms delivery and unlinks the spool file from disk without underflowing depth on duplicate calls.
func (b *DiskBuffer) Ack(_ context.Context, id string) error {
	if err := validateMessageID(id); err != nil {
		return err
	}

	b.clearInFlight(id)

	// Check if cancelling a still-scheduled message.
	var removedSchedFile string
	b.schedMu.Lock()
	if se, ok := b.schedByID[id]; ok {
		heap.Remove(&b.schedHeap, se.index)
		delete(b.schedByID, id)
		removedSchedFile = se.filename
	}
	b.schedMu.Unlock()

	if removedSchedFile != "" {
		schedPath := filepath.Join(b.scheduledDir, removedSchedFile)
		if err := os.Remove(schedPath); err == nil {
			b.scheduledDepth.Add(-1)
		} else if !os.IsNotExist(err) {
			return fmt.Errorf("failed unlinking scheduled spool file: %w", err)
		}
		return nil
	}

	readyPath := filepath.Join(b.readyDir, id+".json")
	err := os.Remove(readyPath)
	if err == nil {
		b.readyDepth.Add(-1)
		return nil
	}
	if os.IsNotExist(err) {
		return nil
	}
	return fmt.Errorf("failed unlinking spool file: %w", err)
}

// Nack handles delivery failure with capped exponential backoff, atomic retry scheduling,
// and dead-letter quarantine for permanent errors or retry exhaustion.
func (b *DiskBuffer) Nack(_ context.Context, id string, lastErr error) error {
	if err := validateMessageID(id); err != nil {
		return err
	}

	b.clearInFlight(id)

	readyPath := filepath.Join(b.readyDir, id+".json")
	data, err := os.ReadFile(readyPath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("failed reading spool file for nack: %w", err)
	}

	var msg Message
	if err := json.Unmarshal(data, &msg); err != nil {
		b.quarantineReady(id, readyPath, fmt.Sprintf("corrupt json on nack: %v", err))
		return err
	}

	msg.Attempts++
	if lastErr != nil {
		msg.LastError = lastErr.Error()
	}

	permanent := IsPermanent(lastErr)
	exhausted := msg.Attempts >= b.maxAttempts

	if permanent || exhausted {
		reason := "max_attempts"
		if permanent {
			reason = "permanent_smtp_error"
		}

		payload, mErr := json.Marshal(&msg)
		if mErr != nil {
			return fmt.Errorf("failed serializing dead-letter message %s: %w", id, mErr)
		}

		dlqPath := filepath.Join(b.deadLetterDir, id+".json")
		if wErr := b.writeAtomic(id, b.deadLetterDir, dlqPath, payload); wErr != nil {
			return fmt.Errorf("failed writing dead-letter spool file for %s: %w", id, wErr)
		}

		if rmErr := os.Remove(readyPath); rmErr == nil {
			b.readyDepth.Add(-1)
		} else if !os.IsNotExist(rmErr) {
			log.Printf("[WARN] Failed removing ready spool file %s after dead-lettering: %v", readyPath, rmErr)
		}

		metrics.DeadLetteredTotal.WithLabelValues(reason).Inc()
		log.Printf("[ERROR] Message moved to dead-letter spool: id=%s attempts=%d reason=%s err=%v", id, msg.Attempts, reason, lastErr)
		return fmt.Errorf("message %s dead-lettered (%s after %d attempts): %w", id, reason, msg.Attempts, lastErr)
	}

	delay := computeBackoffDelay(msg.Attempts)
	nextRetry := time.Now().UTC().Add(delay)
	msg.SendAt = nextRetry

	payload, mErr := json.Marshal(&msg)
	if mErr != nil {
		return fmt.Errorf("failed serializing retry message %s: %w", id, mErr)
	}

	schedName := formatScheduledFilename(nextRetry, id)
	schedPath := filepath.Join(b.scheduledDir, schedName)

	// Crash-safe ordering: write scheduled/<next>_<id>.json FIRST, then remove ready/<id>.json.
	// If a crash happens between these two steps, recoverPending() deduplicates and keeps scheduled/.
	if wErr := b.writeAtomic(id, b.scheduledDir, schedPath, payload); wErr != nil {
		return fmt.Errorf("failed persisting retry state for %s: %w", id, wErr)
	}

	if rmErr := os.Remove(readyPath); rmErr == nil {
		b.readyDepth.Add(-1)
	} else if !os.IsNotExist(rmErr) {
		log.Printf("[WARN] Failed removing ready spool file %s after scheduling retry: %v", readyPath, rmErr)
	}

	b.schedMu.Lock()
	if b.closed.Load() {
		// File is durably persisted in scheduled/ and will be recovered on next boot.
		b.schedMu.Unlock()
		return nil
	}
	se := &schedEntry{
		id:       id,
		filename: schedName,
		readyAt:  nextRetry,
	}
	heap.Push(&b.schedHeap, se)
	b.schedByID[id] = se
	b.scheduledDepth.Add(1)
	b.schedMu.Unlock()

	b.signalSched()
	return nil
}

// Depth returns the total active count of messages in the disk spool (ready + scheduled).
func (b *DiskBuffer) Depth(_ context.Context) (int64, error) {
	total := b.readyDepth.Load() + b.scheduledDepth.Load()
	if total < 0 {
		return 0, nil
	}
	return total, nil
}

// ReadyDepth returns the current count of messages in ready/ (queued + in-flight).
func (b *DiskBuffer) ReadyDepth() int64 {
	d := b.readyDepth.Load()
	if d < 0 {
		return 0
	}
	return d
}

// ScheduledDepth returns the current count of messages in scheduled/.
func (b *DiskBuffer) ScheduledDepth() int64 {
	d := b.scheduledDepth.Load()
	if d < 0 {
		return 0
	}
	return d
}

// Stats returns a lock-free O(1) snapshot of active ready and scheduled spool counts.
func (b *DiskBuffer) Stats(_ context.Context) (QueueStats, error) {
	ready := b.ReadyDepth()
	sched := b.ScheduledDepth()
	return QueueStats{
		Total:     ready + sched,
		Ready:     ready,
		Scheduled: sched,
	}, nil
}

// Close shuts down the buffer and waits for the background scheduler goroutine to exit cleanly.
func (b *DiskBuffer) Close() error {
	if !b.closed.CompareAndSwap(false, true) {
		return nil
	}
	close(b.stopCh)
	b.bgWg.Wait()
	return nil
}

func (b *DiskBuffer) writeAtomic(id, destDir, destPath string, payload []byte) error {
	seq := b.tmpSeq.Add(1)
	tmpFile := filepath.Join(b.tmpDir, fmt.Sprintf("%s.%d.tmp", id, seq))
	f, err := os.OpenFile(tmpFile, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return fmt.Errorf("failed opening disk tmp file: %w", err)
	}

	if _, err := f.Write(payload); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpFile)
		return fmt.Errorf("failed writing message to disk: %w", err)
	}

	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpFile)
		return fmt.Errorf("failed syncing message to disk block storage: %w", err)
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmpFile)
		return fmt.Errorf("failed closing disk tmp file: %w", err)
	}

	if err := os.Rename(tmpFile, destPath); err != nil {
		_ = os.Remove(tmpFile)
		return fmt.Errorf("failed renaming message to spool file: %w", err)
	}

	if err := syncDir(destDir); err != nil {
		log.Printf("[WARN] Directory fsync failed for %s: %v", destDir, err)
	}
	return nil
}

func (b *DiskBuffer) quarantineReady(id, srcPath, reason string) {
	if err := b.quarantineFile(srcPath, id+".json", reason); err == nil {
		b.readyDepth.Add(-1)
	}
}

func (b *DiskBuffer) quarantineFile(srcPath, name, reason string) error {
	dstPath := filepath.Join(b.corruptDir, name)
	if err := os.Rename(srcPath, dstPath); err != nil {
		if !os.IsNotExist(err) {
			log.Printf("[WARN] Failed quarantining corrupt spool file %s (%s): %v", srcPath, reason, err)
		}
		return err
	}
	log.Printf("[WARN] Quarantined corrupt spool file %s -> %s (%s)", srcPath, dstPath, reason)
	return nil
}

func (b *DiskBuffer) clearInFlight(id string) {
	b.readyMu.Lock()
	delete(b.inFlight, id)
	b.readyMu.Unlock()
}

func (b *DiskBuffer) signalReady() {
	select {
	case b.readyNotify <- struct{}{}:
	default:
	}
}

func (b *DiskBuffer) signalSched() {
	select {
	case b.schedWake <- struct{}{}:
	default:
	}
}

func reserveSlot(counter *atomic.Int64, limit int64) bool {
	for {
		cur := counter.Load()
		if cur >= limit {
			return false
		}
		if counter.CompareAndSwap(cur, cur+1) {
			return true
		}
	}
}

// computeBackoffDelay computes capped exponential backoff without any risk of int64 overflow.
func computeBackoffDelay(attempts int) time.Duration {
	exp := attempts - 1
	if exp < 0 {
		exp = 0
	}
	if exp > maxBackoffExponent {
		exp = maxBackoffExponent
	}
	delay := time.Duration(1<<uint(exp)) * baseBackoffDelay
	if delay > maxBackoffDelay {
		delay = maxBackoffDelay
	}
	return delay
}

func formatScheduledFilename(readyAt time.Time, id string) string {
	ms := readyAt.UTC().UnixMilli()
	if ms < 0 {
		ms = 0
	}
	return fmt.Sprintf("%d_%s.json", ms, id)
}

func parseScheduledFilename(name string) (time.Time, string, bool) {
	if !strings.HasSuffix(name, ".json") {
		return time.Time{}, "", false
	}
	stem := strings.TrimSuffix(name, ".json")
	msStr, id, ok := strings.Cut(stem, "_")
	if !ok || msStr == "" || id == "" {
		return time.Time{}, "", false
	}
	ms, err := strconv.ParseInt(msStr, 10, 64)
	if err != nil || ms < 0 {
		return time.Time{}, "", false
	}
	return time.UnixMilli(ms).UTC(), id, true
}

func validateMessageID(id string) error {
	if id == "" {
		return fmt.Errorf("empty message id")
	}
	if strings.Contains(id, "..") || strings.ContainsAny(id, "/\\\x00") {
		return fmt.Errorf("unsafe characters in message id %q", id)
	}
	return nil
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	syncErr := d.Sync()
	closeErr := d.Close()
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}
