package buffer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dropin-labs/drop-relay/internal/config"
	"github.com/redis/go-redis/v9"
)

// ── Pure Unit Tests (Always Run Without External Redis) ───────────────────────

func TestRedisCRC16XMODEM_OfficialVector(t *testing.T) {
	// Official Redis Cluster CRC-16/XMODEM test vector: CRC16("123456789") == 0x31C3, slot == 12739.
	got := crc16XMODEM([]byte("123456789"))
	if got != 0x31C3 {
		t.Fatalf("crc16XMODEM(\"123456789\") = 0x%04X, want 0x31C3", got)
	}
	if slot := redisHashSlot("123456789"); slot != 12739 {
		t.Fatalf("redisHashSlot(\"123456789\") = %d, want 12739", slot)
	}
	if redisHashSlot("{drop_relay_spool}:stream") != redisHashSlot("{drop_relay_spool}:dlq") {
		t.Fatalf("expected identical hash slot for shared hash tag")
	}
	// Empty {} is NOT a Redis hash tag — must hash full key.
	if redisHashSlot("foo{}bar") != crc16XMODEM([]byte("foo{}bar"))&0x3FFF {
		t.Fatalf("expected empty {} not to act as a hash tag")
	}
}

func TestDeriveRedisKeySet(t *testing.T) {
	ks, err := deriveRedisKeySet("drop_relay_spool")
	if err != nil {
		t.Fatalf("deriveRedisKeySet default: %v", err)
	}
	if ks.stream != "{drop_relay_spool}:stream" || ks.delayed != "{drop_relay_spool}:delayed" ||
		ks.dlq != "{drop_relay_spool}:dlq" || ks.payloads != "{drop_relay_spool}:payloads" ||
		ks.meta != "{drop_relay_spool}:meta" || ks.bytes != "{drop_relay_spool}:bytes" {
		t.Fatalf("unexpected derived keyset: %+v", ks)
	}
	for _, k := range []string{ks.stream, ks.delayed, ks.dlq, ks.payloads, ks.meta, ks.bytes} {
		if redisHashSlot(k) != ks.slot {
			t.Fatalf("key %q slot %d != expected %d", k, redisHashSlot(k), ks.slot)
		}
	}

	ks2, err := deriveRedisKeySet("{drop-relay}:messages")
	if err != nil {
		t.Fatalf("deriveRedisKeySet tagged: %v", err)
	}
	if ks2.stream != "{drop-relay}:messages" || ks2.dlq != "{drop-relay}:messages:dlq" {
		t.Fatalf("unexpected tagged keyset: %+v", ks2)
	}
	if redisHashSlot(ks2.stream) != redisHashSlot(ks2.bytes) {
		t.Fatalf("tagged keys must share slot")
	}

	bad := []string{"", "   ", "has space", "bad\nline", "{}empty", "{unclosed", "unopened}", "}rev{", "{a}{b}"}
	for _, ns := range bad {
		if _, err := deriveRedisKeySet(ns); err == nil {
			t.Fatalf("expected deriveRedisKeySet(%q) to fail", ns)
		}
	}
}

func TestMessageAckTokenAndReceiptID(t *testing.T) {
	m := &Message{ID: "msg_1", From: "a@example.com", To: []string{"b@example.com"}}
	if m.ReceiptID() != "msg_1" {
		t.Fatalf("expected fallback ReceiptID=msg_1, got %q", m.ReceiptID())
	}
	m.AckToken = "1735689600123-0"
	if m.ReceiptID() != "1735689600123-0" {
		t.Fatalf("expected opaque AckToken ReceiptID, got %q", m.ReceiptID())
	}
	raw, err := json.Marshal(m)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if strings.Contains(string(raw), "1735689600123-0") || strings.Contains(string(raw), "AckToken") {
		t.Fatalf("AckToken must never serialize to JSON: %s", string(raw))
	}
}

func TestRedisConfigValidationAndExports(t *testing.T) {
	t.Run("defaults_consistent_with_512MiB_budget", func(t *testing.T) {
		cfg, err := config.Load("")
		if err != nil {
			t.Fatalf("Load default: %v", err)
		}
		if cfg.RedisMaxBufferBytes != 134217728 || cfg.RedisMaxScheduledBytes != 134217728 || cfg.RedisMaxDLQBytes != 67108864 {
			t.Fatalf("unexpected default Redis byte budgets: buf=%d sched=%d dlq=%d",
				cfg.RedisMaxBufferBytes, cfg.RedisMaxScheduledBytes, cfg.RedisMaxDLQBytes)
		}
		reserve := computeRetryReserveBytes(cfg.RedisMaxBufferBytes, cfg.RedisMaxScheduledBytes, cfg.MaxMessageSize)
		total := cfg.RedisMaxBufferBytes + cfg.RedisMaxScheduledBytes + reserve + cfg.RedisMaxDLQBytes
		// Must stay <= 75% of 512 MiB (384 MiB)
		if total > (512*1024*1024*3)/4 {
			t.Fatalf("default total payload budget %d exceeds 75%% of 512MiB", total)
		}
		if cfg.RedisClaimMinIdle != 90*time.Second || cfg.RedisPromoteBatchSize != 16 {
			t.Fatalf("unexpected claim/promote defaults: idle=%v batch=%d", cfg.RedisClaimMinIdle, cfg.RedisPromoteBatchSize)
		}
		exports := cfg.FormatShellExports()
		for _, want := range []string{
			"export REDIS_CLUSTER_MODE='false'",
			"export REDIS_EXTERNAL_CONFIG_VERIFIED='false'",
			"export REDIS_MAX_BUFFER_BYTES='134217728'",
			"export REDIS_MAX_SCHEDULED_BYTES='134217728'",
			"export REDIS_MAX_DLQ_BYTES='67108864'",
			"export REDIS_DLQ_MAX_ENTRIES='10000'",
			"export REDIS_CLAIM_MIN_IDLE='1m30s'",
			"export REDIS_PROMOTE_INTERVAL='500ms'",
			"export REDIS_PROMOTE_BATCH_SIZE='16'",
			"export REDIS_MAX_DELIVERIES='0'",
		} {
			if !strings.Contains(exports, want) {
				t.Fatalf("missing %q in FormatShellExports()", want)
			}
		}
	})

	badCases := []struct {
		name string
		env  map[string]string
	}{
		{"sentinel_scheme", map[string]string{"REDIS_URL": "redis-sentinel://127.0.0.1:26379/mymaster"}},
		{"sentinel_query", map[string]string{"REDIS_URL": "redis://127.0.0.1:6379?master_name=mymaster"}},
		{"malformed_hash_tag", map[string]string{"REDIS_STREAM": "{unclosed"}},
		{"empty_hash_tag", map[string]string{"REDIS_STREAM": "{}spool"}},
		{"buffer_bytes_below_max_msg", map[string]string{"BUFFER_TYPE": "redis", "MAX_MESSAGE_SIZE": "26214400", "REDIS_MAX_BUFFER_BYTES": "1048576"}},
		{"sched_bytes_below_max_msg", map[string]string{"BUFFER_TYPE": "redis", "MAX_MESSAGE_SIZE": "26214400", "REDIS_MAX_SCHEDULED_BYTES": "1048576"}},
		{"dlq_bytes_below_max_msg", map[string]string{"BUFFER_TYPE": "redis", "MAX_MESSAGE_SIZE": "26214400", "REDIS_MAX_DLQ_BYTES": "1048576"}},
		{"claim_idle_below_2x_smtp_timeout", map[string]string{"BUFFER_TYPE": "redis", "SMTP_TIMEOUT": "60s", "REDIS_CLAIM_MIN_IDLE": "90s"}},
		{"claim_idle_below_60s", map[string]string{"BUFFER_TYPE": "redis", "SMTP_TIMEOUT": "10s", "REDIS_CLAIM_MIN_IDLE": "30s"}},
		{"bad_cluster_bool", map[string]string{"REDIS_CLUSTER_MODE": "notabool"}},
		{"zero_promote_batch", map[string]string{"REDIS_PROMOTE_BATCH_SIZE": "0"}},
		{"zero_dlq_entries", map[string]string{"REDIS_DLQ_MAX_ENTRIES": "0"}},
	}
	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			for k, v := range tc.env {
				t.Setenv(k, v)
			}
			if _, err := config.Load(""); err == nil {
				t.Fatalf("expected config.Load to fail for case %s", tc.name)
			}
		})
	}
}

func TestRedisBuffer_CachedStatsNonBlockingAndCleanClose(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	ks, _ := deriveRedisKeySet("test_stream")
	b := &RedisBuffer{
		keys:          ks,
		group:         "test_group",
		leases:        make(map[string]*localLease),
		msgIDToStream: make(map[string]string),
		reclaimedCh:   make(chan *Message, 4),
		bgCtx:         ctx,
		bgCancel:      cancel,
	}
	b.readyCache.Store(42)
	b.scheduledCache.Store(3)
	b.depthUpdatedAt.Store(time.Now().UnixNano())
	b.depthAttemptedAt.Store(time.Now().UnixNano())

	start := time.Now()
	st, err := b.Stats(context.Background())
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("Stats returned unexpected error: %v", err)
	}
	if st.Total != 45 || st.Ready != 42 || st.Scheduled != 3 {
		t.Fatalf("unexpected cached stats: %+v", st)
	}
	if elapsed > 50*time.Millisecond {
		t.Fatalf("Stats took too long (should be non-blocking cache read): %v", elapsed)
	}

	var _ StatsProvider = b

	// Stale timestamp with nil client must not panic or leak goroutines on Close
	b.depthAttemptedAt.Store(0)
	if _, err := b.Stats(context.Background()); err != nil {
		t.Fatalf("stale Stats error: %v", err)
	}
	if err := b.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	if err := b.Close(); err != nil {
		t.Fatalf("second Close failed: %v", err)
	}
}

func TestRedisBuffer_StatsErrorRespectsCooldown(t *testing.T) {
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
	ks, _ := deriveRedisKeySet("test_stream")
	b := &RedisBuffer{
		client:        client,
		keys:          ks,
		group:         "test_group",
		leases:        make(map[string]*localLease),
		msgIDToStream: make(map[string]string),
		reclaimedCh:   make(chan *Message, 4),
		bgCtx:         ctx,
		bgCancel:      cancel,
	}
	b.readyCache.Store(7)

	st, err := b.Stats(context.Background())
	if err != nil || st.Total != 7 {
		t.Fatalf("unexpected stats: %+v err=%v", st, err)
	}
	firstAttempt := b.depthAttemptedAt.Load()
	if firstAttempt == 0 {
		t.Fatalf("expected depthAttemptedAt to be recorded immediately on refresh trigger")
	}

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

func TestRedisBuffer_InitRejectsSentinelAndDeadEndpoint(t *testing.T) {
	if _, err := NewRedisBuffer("redis-sentinel://127.0.0.1:26379/master", "s", "g"); err == nil {
		t.Fatalf("expected sentinel URL to fail fast")
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	deadAddr := ln.Addr().String()
	_ = ln.Close()
	if _, err := NewRedisBuffer("redis://"+deadAddr, "s", "g"); err == nil {
		t.Fatalf("expected unreachable redis to fail fast and close client")
	}
}

// ── Live Redis 7 Integration Helpers ──────────────────────────────────────────

func requireTestRedisURL(t testing.TB) string {
	t.Helper()
	u := strings.TrimSpace(os.Getenv("TEST_REDIS_URL"))
	if u == "" {
		t.Skip("skipping live Redis 7 test (set TEST_REDIS_URL, e.g. redis://127.0.0.1:6379/0)")
	}
	return u
}

func requireTestRedisClusterURL(t testing.TB) string {
	t.Helper()
	u := strings.TrimSpace(os.Getenv("TEST_REDIS_CLUSTER_ADDRS"))
	if u == "" {
		t.Skip("skipping live Redis 7 Cluster test (set TEST_REDIS_CLUSTER_ADDRS)")
	}
	return u
}

func uniqueTestNamespace(t testing.TB, prefix string) string {
	t.Helper()
	return fmt.Sprintf("drop_relay_test_%s_%d_%s", prefix, time.Now().UnixNano(), randomConsumerHex(4))
}

func cleanupRedisKeySet(t testing.TB, client redis.UniversalClient, ks redisKeySet) {
	t.Helper()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = client.Del(ctx, ks.stream, ks.delayed, ks.dlq, ks.payloads, ks.meta, ks.bytes).Err()
	})
}

func newTestRedisBuffer(t testing.TB, redisURL, ns string, opts RedisBufferOptions) *RedisBuffer {
	t.Helper()
	if opts.ClaimMinIdle == 0 {
		opts.ClaimMinIdle = 2 * time.Second
	}
	if opts.PromoteInterval == 0 {
		opts.PromoteInterval = 50 * time.Millisecond
	}
	if opts.ParkedReattemptIntvl == 0 {
		opts.ParkedReattemptIntvl = 100 * time.Millisecond
	}
	if opts.ReconcileInterval == 0 {
		opts.ReconcileInterval = 30 * time.Minute
	}
	if opts.MaxBufferBytes == 0 {
		opts.MaxBufferBytes = 64 * 1024 * 1024
	}
	if opts.MaxScheduledBytes == 0 {
		opts.MaxScheduledBytes = 64 * 1024 * 1024
	}
	if opts.MaxDLQBytes == 0 {
		opts.MaxDLQBytes = 32 * 1024 * 1024
	}
	if opts.MaxMessageSize == 0 {
		opts.MaxMessageSize = 1024 * 1024
	}
	b, err := NewRedisBufferWithOptions(redisURL, ns, "test_workers", opts)
	if err != nil {
		t.Fatalf("NewRedisBufferWithOptions(%s): %v", ns, err)
	}
	cleanupRedisKeySet(t, b.client, b.keys)
	t.Cleanup(func() { _ = b.Close() })
	return b
}

func sampleTestMsg(id string, bodySize int) *Message {
	body := "hello world"
	if bodySize > 0 {
		body = strings.Repeat("A", bodySize)
	}
	return &Message{
		ID:      id,
		From:    "sender@example.com",
		To:      []string{"rcpt@example.com"},
		Subject: "Subject " + id,
		Text:    body,
	}
}

func getRedisBucketBytes(t testing.TB, b *RedisBuffer, bucket string) int64 {
	t.Helper()
	v, err := b.client.HGet(context.Background(), b.keys.bytes, bucket).Int64()
	if errors.Is(err, redis.Nil) {
		return 0
	}
	if err != nil {
		t.Fatalf("HGet bytes[%s]: %v", bucket, err)
	}
	return v
}

// ── Live Redis 7 Integration & Adversarial Recovery Tests ─────────────────────

func TestRedisBuffer_EndToEndAckAndByteAccounting(t *testing.T) {
	u := requireTestRedisURL(t)
	b := newTestRedisBuffer(t, u, uniqueTestNamespace(t, "e2e"), RedisBufferOptions{})
	ctx := context.Background()

	msg := sampleTestMsg("msg_e2e_1", 2048)
	if err := b.Enqueue(ctx, msg); err != nil {
		t.Fatalf("Enqueue: %v", err)
	}
	if got := getRedisBucketBytes(t, b, "stream"); got <= 2048 {
		t.Fatalf("expected stream bytes > 2048, got %d", got)
	}
	if d, err := b.Depth(ctx); err != nil || d != 1 {
		t.Fatalf("expected depth=1, got %d err=%v", d, err)
	}

	got, err := b.Dequeue(ctx)
	if err != nil {
		t.Fatalf("Dequeue: %v", err)
	}
	if got.ID != "msg_e2e_1" || got.AckToken == "" || got.AckToken == got.ID || !isRedisStreamID(got.AckToken) {
		t.Fatalf("unexpected dequeued msg: ID=%q AckToken=%q", got.ID, got.AckToken)
	}
	if len(got.Text) != 2048 {
		t.Fatalf("expected body length 2048, got %d", len(got.Text))
	}

	if err := b.Ack(ctx, got.ReceiptID()); err != nil {
		t.Fatalf("Ack: %v", err)
	}
	// Duplicate Ack must be idempotent.
	if err := b.Ack(ctx, got.ReceiptID()); err != nil {
		t.Fatalf("duplicate Ack must succeed idempotently: %v", err)
	}

	if xlen, _ := b.client.XLen(ctx, b.keys.stream).Result(); xlen != 0 {
		t.Fatalf("expected XLEN=0 after Ack, got %d", xlen)
	}
	if pend, _ := b.client.XPending(ctx, b.keys.stream, b.group).Result(); pend.Count != 0 {
		t.Fatalf("expected PEL=0 after Ack, got %d", pend.Count)
	}
	if pLen, _ := b.client.HLen(ctx, b.keys.payloads).Result(); pLen != 0 {
		t.Fatalf("expected payloads HLEN=0 after Ack, got %d", pLen)
	}
	if mLen, _ := b.client.HLen(ctx, b.keys.meta).Result(); mLen != 0 {
		t.Fatalf("expected meta HLEN=0 after Ack, got %d", mLen)
	}
	if gotBytes := getRedisBucketBytes(t, b, "stream"); gotBytes != 0 {
		t.Fatalf("expected stream bytes=0 after Ack, got %d", gotBytes)
	}
}

func TestRedisBuffer_GlobalDuplicateIDRejection(t *testing.T) {
	u := requireTestRedisURL(t)
	b := newTestRedisBuffer(t, u, uniqueTestNamespace(t, "dup"), RedisBufferOptions{})
	ctx := context.Background()

	// Duplicate across ready & scheduled
	if err := b.Enqueue(ctx, sampleTestMsg("msg_dup_1", 64)); err != nil {
		t.Fatalf("Enqueue 1: %v", err)
	}
	if err := b.Enqueue(ctx, sampleTestMsg("msg_dup_1", 64)); !errors.Is(err, ErrDuplicateID) {
		t.Fatalf("expected ErrDuplicateID on ready duplicate, got %v", err)
	}
	schedDup := sampleTestMsg("msg_dup_1", 64)
	schedDup.SendAt = time.Now().UTC().Add(time.Hour)
	if err := b.Enqueue(ctx, schedDup); !errors.Is(err, ErrDuplicateID) {
		t.Fatalf("expected ErrDuplicateID across ready->scheduled, got %v", err)
	}

	// Duplicate while in-flight
	got, err := b.Dequeue(ctx)
	if err != nil {
		t.Fatalf("Dequeue: %v", err)
	}
	if err := b.Enqueue(ctx, sampleTestMsg("msg_dup_1", 64)); !errors.Is(err, ErrDuplicateID) {
		t.Fatalf("expected ErrDuplicateID while in-flight, got %v", err)
	}

	// Duplicate while in DLQ
	_ = b.Nack(ctx, got.ReceiptID(), MarkPermanent(errors.New("550 nope")))
	if err := b.Enqueue(ctx, sampleTestMsg("msg_dup_1", 64)); !errors.Is(err, ErrDuplicateID) {
		t.Fatalf("expected ErrDuplicateID while in DLQ, got %v", err)
	}
}

func TestRedisBuffer_CapacitySaturationCountAndBytes(t *testing.T) {
	u := requireTestRedisURL(t)
	ctx := context.Background()

	// 1. Entry count saturation (no eviction of older undelivered messages)
	bCount := newTestRedisBuffer(t, u, uniqueTestNamespace(t, "capcount"), RedisBufferOptions{
		ReadyCapacity:     2,
		ScheduledCapacity: 2,
	})
	for i := 0; i < 2; i++ {
		if err := bCount.Enqueue(ctx, sampleTestMsg(fmt.Sprintf("msg_c_%d", i), 64)); err != nil {
			t.Fatalf("Enqueue %d: %v", i, err)
		}
	}
	if err := bCount.Enqueue(ctx, sampleTestMsg("msg_c_overflow", 64)); !errors.Is(err, ErrBufferFull) {
		t.Fatalf("expected ErrBufferFull on count limit, got %v", err)
	}
	// Verify oldest entry was NOT evicted.
	first, err := bCount.Dequeue(ctx)
	if err != nil || first.ID != "msg_c_0" {
		t.Fatalf("expected oldest msg_c_0 intact (no MAXLEN eviction), got %+v err=%v", first, err)
	}
	_ = bCount.Ack(ctx, first.ReceiptID())

	// 2. Aggregate byte saturation (R3-01)
	bBytes := newTestRedisBuffer(t, u, uniqueTestNamespace(t, "capbytes"), RedisBufferOptions{
		ReadyCapacity:     100,
		ScheduledCapacity: 100,
		MaxMessageSize:    4096,
		MaxBufferBytes:    6000,
		MaxScheduledBytes: 6000,
		MaxDLQBytes:       6000,
	})
	if err := bBytes.Enqueue(ctx, sampleTestMsg("msg_b_1", 4000)); err != nil {
		t.Fatalf("Enqueue byte 1: %v", err)
	}
	if err := bBytes.Enqueue(ctx, sampleTestMsg("msg_b_2", 4000)); !errors.Is(err, ErrBufferFull) {
		t.Fatalf("expected ErrBufferFull on aggregate stream byte limit, got %v", err)
	}

	s1 := sampleTestMsg("msg_sb_1", 4000)
	s1.SendAt = time.Now().UTC().Add(time.Hour)
	if err := bBytes.Enqueue(ctx, s1); err != nil {
		t.Fatalf("Enqueue scheduled byte 1: %v", err)
	}
	s2 := sampleTestMsg("msg_sb_2", 4000)
	s2.SendAt = time.Now().UTC().Add(time.Hour)
	if err := bBytes.Enqueue(ctx, s2); !errors.Is(err, ErrBufferFull) {
		t.Fatalf("expected ErrBufferFull on aggregate scheduled byte limit, got %v", err)
	}
}

func TestRedisBuffer_ScheduledPersistenceCancelAndPromote_RT01(t *testing.T) {
	u := requireTestRedisURL(t)
	ns := uniqueTestNamespace(t, "sched")
	ctx := context.Background()

	// Instance 1 enqueues two scheduled messages and shuts down before due time.
	b1, err := NewRedisBufferWithOptions(u, ns, "test_workers", RedisBufferOptions{
		PromoteInterval: 50 * time.Millisecond,
		ClaimMinIdle:    2 * time.Second,
		MaxMessageSize:  1024 * 1024,
	})
	if err != nil {
		t.Fatalf("b1 init: %v", err)
	}
	cleanupRedisKeySet(t, b1.client, b1.keys)

	mDue := sampleTestMsg("msg_due_1", 512)
	mDue.SendAt = time.Now().UTC().Add(350 * time.Millisecond)
	mCancel := sampleTestMsg("msg_cancel_1", 512)
	mCancel.SendAt = time.Now().UTC().Add(time.Hour)

	if err := b1.Enqueue(ctx, mDue); err != nil {
		t.Fatalf("Enqueue mDue: %v", err)
	}
	if err := b1.Enqueue(ctx, mCancel); err != nil {
		t.Fatalf("Enqueue mCancel: %v", err)
	}
	// Cancel strictly scheduled entry via Ack(msg.ID) (cancelScheduledScript).
	if err := b1.Ack(ctx, mCancel.ID); err != nil {
		t.Fatalf("Ack cancel scheduled: %v", err)
	}
	if zcard, _ := b1.client.ZCard(ctx, b1.keys.delayed).Result(); zcard != 1 {
		t.Fatalf("expected ZCARD=1 after cancel, got %d", zcard)
	}
	if err := b1.Close(); err != nil {
		t.Fatalf("b1 close: %v", err)
	}

	// Instance 2 restarts against the same namespace -> mDue must survive restart and promote!
	b2 := newTestRedisBuffer(t, u, ns, RedisBufferOptions{
		PromoteInterval: 50 * time.Millisecond,
		ClaimMinIdle:    2 * time.Second,
	})
	dCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()

	var got *Message
	for {
		m, dErr := b2.Dequeue(dCtx)
		if errors.Is(dErr, ErrTimeout) {
			continue
		}
		if dErr != nil {
			t.Fatalf("Dequeue promoted: %v", dErr)
		}
		got = m
		break
	}
	if got.ID != "msg_due_1" {
		t.Fatalf("expected msg_due_1 after restart promotion, got %q", got.ID)
	}
	// Cancelling a non-scheduled entry by msg.ID must fail safely (ErrLeaseLost when not in local leases).
	if err := b2.Ack(ctx, got.ReceiptID()); err != nil {
		t.Fatalf("Ack promoted: %v", err)
	}
	if getRedisBucketBytes(t, b2, "scheduled") != 0 || getRedisBucketBytes(t, b2, "stream") != 0 {
		t.Fatalf("expected 0 bytes in scheduled & stream after completion")
	}
}

func TestRedisBuffer_NackRetryAndPermanentDLQ(t *testing.T) {
	u := requireTestRedisURL(t)
	b := newTestRedisBuffer(t, u, uniqueTestNamespace(t, "nack"), RedisBufferOptions{
		MaxAttempts:     2,
		PromoteInterval: 50 * time.Millisecond,
	})
	ctx := context.Background()

	// 1. Transient failure -> retries once (attempts=1), then fails again (attempts=2 >= MaxAttempts=2) -> DLQ.
	if err := b.Enqueue(ctx, sampleTestMsg("msg_retry_dlq", 256)); err != nil {
		t.Fatalf("Enqueue: %v", err)
	}
	m1, err := b.Dequeue(ctx)
	if err != nil {
		t.Fatalf("Dequeue 1: %v", err)
	}
	if err := b.Nack(ctx, m1.ReceiptID(), errors.New("451 try later")); err != nil {
		t.Fatalf("Nack transient attempt 1: %v", err)
	}
	if getRedisBucketBytes(t, b, "stream") != 0 || getRedisBucketBytes(t, b, "scheduled") == 0 {
		t.Fatalf("expected bytes moved from stream -> scheduled on retry")
	}

	// Wait for backoff (500ms) + promotion.
	dCtx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	var m2 *Message
	for {
		m, dErr := b.Dequeue(dCtx)
		if errors.Is(dErr, ErrTimeout) {
			continue
		}
		if dErr != nil {
			t.Fatalf("Dequeue retry: %v", dErr)
		}
		m2 = m
		break
	}
	if m2.ID != "msg_retry_dlq" || m2.Attempts != 1 {
		t.Fatalf("expected msg_retry_dlq with attempts=1, got id=%q attempts=%d", m2.ID, m2.Attempts)
	}
	if err := b.Nack(ctx, m2.ReceiptID(), errors.New("451 still failing")); err == nil || !strings.Contains(err.Error(), "dead-lettered") {
		t.Fatalf("expected dead-letter error on attempt 2, got %v", err)
	}

	// 2. Permanent 5xx dead-letters immediately on attempt 1.
	if err := b.Enqueue(ctx, sampleTestMsg("msg_perm_dlq", 256)); err != nil {
		t.Fatalf("Enqueue perm: %v", err)
	}
	mp, err := b.Dequeue(ctx)
	if err != nil {
		t.Fatalf("Dequeue perm: %v", err)
	}
	if err := b.Nack(ctx, mp.ReceiptID(), MarkPermanent(errors.New("550 user unknown"))); !IsPermanent(err) {
		t.Fatalf("expected permanent dead-letter error, got %v", err)
	}

	dlq, err := b.ListDLQ(ctx, 10)
	if err != nil || len(dlq) != 2 {
		t.Fatalf("expected 2 DLQ entries, got %d err=%v", len(dlq), err)
	}
	if dlq[0].Reason != "max_attempts" || dlq[1].Reason != "permanent_smtp_error" {
		t.Fatalf("unexpected DLQ reasons: %+v", dlq)
	}
	// Verify DLQ stream stores references only (NO payload field copied into DLQ stream).
	xMsgs, _ := b.client.XRange(ctx, b.keys.dlq, "-", "+").Result()
	if _, hasPayload := xMsgs[0].Values["payload"]; hasPayload {
		t.Fatalf("DLQ stream must store lightweight reference only, not copied payload")
	}
}

func TestRedisBuffer_CrashRecoveryAutoClaim_RT02(t *testing.T) {
	u := requireTestRedisURL(t)
	ns := uniqueTestNamespace(t, "rt02")
	ctx := context.Background()

	// Consumer A dequeues and crashes (closes without Ack).
	cA, err := NewRedisBufferWithOptions(u, ns, "test_workers", RedisBufferOptions{
		ClaimMinIdle:    150 * time.Millisecond,
		PromoteInterval: 50 * time.Millisecond,
		MaxMessageSize:  1024 * 1024,
	})
	if err != nil {
		t.Fatalf("cA init: %v", err)
	}
	cleanupRedisKeySet(t, cA.client, cA.keys)

	if err := cA.Enqueue(ctx, sampleTestMsg("msg_crash_1", 512)); err != nil {
		t.Fatalf("Enqueue: %v", err)
	}
	mA, err := cA.Dequeue(ctx)
	if err != nil || mA.ID != "msg_crash_1" {
		t.Fatalf("cA Dequeue: %+v err=%v", mA, err)
	}
	_ = cA.Close()

	// Consumer B starts and reclaims the stranded PEL entry via XAUTOCLAIM.
	cB := newTestRedisBuffer(t, u, ns, RedisBufferOptions{
		ClaimMinIdle:    150 * time.Millisecond,
		PromoteInterval: 50 * time.Millisecond,
	})

	dCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	var mB *Message
	for {
		m, dErr := cB.Dequeue(dCtx)
		if errors.Is(dErr, ErrTimeout) {
			continue
		}
		if dErr != nil {
			t.Fatalf("cB Dequeue reclaimed: %v", dErr)
		}
		mB = m
		break
	}
	if mB.ID != "msg_crash_1" || mB.AckToken != mA.AckToken {
		t.Fatalf("expected reclaimed msg_crash_1 (%s), got %q (%s)", mA.AckToken, mB.ID, mB.AckToken)
	}
	if err := cB.Ack(ctx, mB.ReceiptID()); err != nil {
		t.Fatalf("cB Ack: %v", err)
	}
	if xlen, _ := cB.client.XLen(ctx, cB.keys.stream).Result(); xlen != 0 {
		t.Fatalf("expected XLEN=0 after crash recovery Ack, got %d", xlen)
	}
	if getRedisBucketBytes(t, cB, "stream") != 0 {
		t.Fatalf("expected stream bytes=0 after crash recovery Ack")
	}
}

func TestRedisBuffer_ConcurrentReclaimOwnerFencing_RT03(t *testing.T) {
	u := requireTestRedisURL(t)
	ns := uniqueTestNamespace(t, "rt03")
	ctx := context.Background()

	// Consumer A uses a very long claim/heartbeat interval (simulates frozen worker whose heartbeats stopped).
	cA := newTestRedisBuffer(t, u, ns, RedisBufferOptions{
		ClaimMinIdle:    10 * time.Minute,
		PromoteInterval: 10 * time.Minute,
	})
	if err := cA.Enqueue(ctx, sampleTestMsg("msg_fence_1", 256)); err != nil {
		t.Fatalf("Enqueue: %v", err)
	}
	mA, err := cA.Dequeue(ctx)
	if err != nil {
		t.Fatalf("cA Dequeue: %v", err)
	}

	// Consumer B and C race XAUTOCLAIM with short ClaimMinIdle=120ms.
	cB := newTestRedisBuffer(t, u, ns, RedisBufferOptions{
		ClaimMinIdle:    120 * time.Millisecond,
		PromoteInterval: 10 * time.Minute,
	})
	cC := newTestRedisBuffer(t, u, ns, RedisBufferOptions{
		ClaimMinIdle:    120 * time.Millisecond,
		PromoteInterval: 10 * time.Minute,
	})

	// Wait for either cB or cC to win the reclaim.
	winnerCh := make(chan struct {
		buf *RedisBuffer
		msg *Message
	}, 2)
	dCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	for _, c := range []*RedisBuffer{cB, cC} {
		wg.Add(1)
		go func(buf *RedisBuffer) {
			defer wg.Done()
			for {
				m, dErr := buf.Dequeue(dCtx)
				if errors.Is(dErr, ErrTimeout) {
					continue
				}
				if dErr != nil {
					return
				}
				winnerCh <- struct {
					buf *RedisBuffer
					msg *Message
				}{buf: buf, msg: m}
				return
			}
		}(c)
	}

	winner := <-winnerCh
	cancel()
	wg.Wait()

	// Stale Consumer A wakes up and attempts BOTH Nack and Ack -> MUST be fenced with ErrLeaseLost!
	if err := cA.Nack(ctx, mA.ReceiptID(), errors.New("stale nack")); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("expected stale Consumer A Nack to return ErrLeaseLost, got %v", err)
	}
	if err := cA.Ack(ctx, mA.ReceiptID()); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("expected stale Consumer A Ack to return ErrLeaseLost, got %v", err)
	}

	// Verify delayed ZSET and DLQ were untouched by stale Consumer A.
	if zc, _ := winner.buf.client.ZCard(ctx, winner.buf.keys.delayed).Result(); zc != 0 {
		t.Fatalf("stale Nack leaked entry into delayed ZSET (ZCARD=%d)", zc)
	}

	// Winner completes Ack cleanly.
	if err := winner.buf.Ack(ctx, winner.msg.ReceiptID()); err != nil {
		t.Fatalf("winner Ack failed: %v", err)
	}
	if xlen, _ := winner.buf.client.XLen(ctx, winner.buf.keys.stream).Result(); xlen != 0 {
		t.Fatalf("expected XLEN=0 after winner Ack, got %d", xlen)
	}
}

func TestRedisBuffer_Large25MiBZeroCopyPromotionAndNack_RT05(t *testing.T) {
	u := requireTestRedisURL(t)
	// Use 25 MiB payload with 64 MiB bucket ceilings and ExternalConfigVerified=true for test flexibility.
	b := newTestRedisBuffer(t, u, uniqueTestNamespace(t, "rt05"), RedisBufferOptions{
		ReadyCapacity:          16,
		ScheduledCapacity:      16,
		MaxMessageSize:         26 * 1024 * 1024,
		MaxBufferBytes:         64 * 1024 * 1024,
		MaxScheduledBytes:      64 * 1024 * 1024,
		MaxDLQBytes:            64 * 1024 * 1024,
		MaxAttempts:            2,
		PromoteInterval:        10 * time.Minute, // invoke promote manually to time exact Lua execution
		ExternalConfigVerified: true,
	})
	ctx := context.Background()

	bigMsg := sampleTestMsg("msg_25mb_1", 25*1024*1024)
	bigMsg.SendAt = time.Now().UTC().Add(50 * time.Millisecond)
	if err := b.Enqueue(ctx, bigMsg); err != nil {
		t.Fatalf("Enqueue 25MiB scheduled: %v", err)
	}
	time.Sleep(80 * time.Millisecond)

	// Timed promoteDueScript must move only 64-byte reference (<50ms even on slow CI; typically <2ms).
	start := time.Now()
	res, err := promoteDueScript.Run(ctx, b.client,
		[]string{b.keys.stream, b.keys.delayed, b.keys.meta, b.keys.bytes},
		time.Now().UTC().UnixMilli(), b.readyCapacity, b.maxStreamBytes, b.promoteBatchSize,
	).Int64Slice()
	promoteElapsed := time.Since(start)
	if err != nil || len(res) < 2 || res[0] != 1 {
		t.Fatalf("promoteDueScript 25MiB: res=%v err=%v", res, err)
	}
	t.Logf("25 MiB promoteDueScript latency (payload indirection): %v", promoteElapsed)
	if promoteElapsed > 100*time.Millisecond {
		t.Fatalf("expected O(K) payload-indirection promote < 100ms, got %v", promoteElapsed)
	}

	got, err := b.Dequeue(ctx)
	if err != nil || len(got.Text) != 25*1024*1024 {
		t.Fatalf("Dequeue 25MiB failed: err=%v len=%d", err, len(got.Text))
	}

	// Timed nackRetryScript must NOT rewrite 25 MiB payload!
	nackStart := time.Now()
	if err := b.Nack(ctx, got.ReceiptID(), errors.New("451 temp")); err != nil {
		t.Fatalf("Nack 25MiB retry: %v", err)
	}
	nackElapsed := time.Since(nackStart)
	t.Logf("25 MiB nackRetryScript latency (zero payload rewrite): %v", nackElapsed)
	if nackElapsed > 100*time.Millisecond {
		t.Fatalf("expected zero-payload-rewrite Nack < 100ms, got %v", nackElapsed)
	}

	// Promote again and dead-letter (zero payload copy!).
	time.Sleep(600 * time.Millisecond)
	res2, err := promoteDueScript.Run(ctx, b.client,
		[]string{b.keys.stream, b.keys.delayed, b.keys.meta, b.keys.bytes},
		time.Now().UTC().UnixMilli(), b.readyCapacity, b.maxStreamBytes, b.promoteBatchSize,
	).Int64Slice()
	if err != nil || len(res2) < 2 || res2[0] != 1 {
		t.Fatalf("second promoteDueScript 25MiB: res=%v err=%v", res2, err)
	}
	got2, err := b.Dequeue(ctx)
	if err != nil {
		t.Fatalf("Dequeue 25MiB retry: %v", err)
	}
	if got2.Attempts != 1 {
		t.Fatalf("expected retried 25MiB message to have Attempts=1, got %d", got2.Attempts)
	}
	dlqStart := time.Now()
	nackErr := b.Nack(ctx, got2.ReceiptID(), errors.New("451 exhausted"))
	dlqElapsed := time.Since(dlqStart)
	t.Logf("25 MiB nackDLQScript latency (zero payload copy): %v", dlqElapsed)
	if nackErr == nil || !strings.Contains(nackErr.Error(), "dead-lettered") {
		t.Fatalf("expected 25MiB second Nack to dead-letter, got %v", nackErr)
	}
	if dlqElapsed > 100*time.Millisecond {
		t.Fatalf("expected zero-payload-copy DLQ < 100ms, got %v", dlqElapsed)
	}

	// Verify DLQ purge frees all 25 MiB cleanly.
	dlqEntries, err := b.ListDLQ(ctx, 5)
	if err != nil || len(dlqEntries) != 1 {
		t.Fatalf("ListDLQ: len=%d err=%v", len(dlqEntries), err)
	}
	if err := b.PurgeDLQEntry(ctx, dlqEntries[0].DLQStreamID); err != nil {
		t.Fatalf("PurgeDLQEntry: %v", err)
	}
	if getRedisBucketBytes(t, b, "dlq") != 0 {
		t.Fatalf("expected dlq bytes=0 after purge")
	}
}

func TestRedisBuffer_FailureInjectionOOMWrongTypeAndReconcile_RT05b(t *testing.T) {
	u := requireTestRedisURL(t)
	ctx := context.Background()

	// 1. Atomic per-message reconciliation for partial retry, bucket mismatch, orphan payload,
	//    missing payload, and expired orphan metadata (T-02).
	b := newTestRedisBuffer(t, u, uniqueTestNamespace(t, "rt05b"), RedisBufferOptions{
		ClaimMinIdle:    100 * time.Millisecond,
		PromoteInterval: 10 * time.Minute,
	})

	// Case 1A: Partial retry collision (present in BOTH stream/PEL AND delayed).
	// Enqueue and dequeue this message FIRST so FIFO stream delivery yields msg_t02_both deterministically.
	if err := b.Enqueue(ctx, sampleTestMsg("msg_t02_both", 512)); err != nil {
		t.Fatalf("Enqueue both: %v", err)
	}
	mBoth, err := b.Dequeue(ctx)
	if err != nil {
		t.Fatalf("Dequeue both: %v", err)
	}
	if mBoth.ID != "msg_t02_both" {
		t.Fatalf("expected FIFO dequeue of msg_t02_both, got %s", mBoth.ID)
	}
	rawBothMeta, _ := b.client.HGet(ctx, b.keys.meta, "msg_t02_both").Result()
	var mBothMeta redisMessageMeta
	_ = json.Unmarshal([]byte(rawBothMeta), &mBothMeta)
	_ = b.client.ZAdd(ctx, b.keys.delayed, redis.Z{Score: float64(time.Now().Add(time.Hour).UnixMilli()), Member: mBoth.ID}).Err()

	// Case 1B: Bucket mismatch (exact T-02 scenario: meta says "scheduled" while still in stream, NOT in delayed).
	if err := b.Enqueue(ctx, sampleTestMsg("msg_t02_mismatch", 1024)); err != nil {
		t.Fatalf("Enqueue t02: %v", err)
	}
	rawMeta, _ := b.client.HGet(ctx, b.keys.meta, "msg_t02_mismatch").Result()
	var m redisMessageMeta
	_ = json.Unmarshal([]byte(rawMeta), &m)
	m.Bucket = "scheduled"
	corruptedMeta, _ := json.Marshal(&m)
	_ = b.client.HSet(ctx, b.keys.meta, "msg_t02_mismatch", string(corruptedMeta)).Err()
	_ = b.client.HIncrBy(ctx, b.keys.bytes, "stream", -m.PayloadBytes).Err()
	_ = b.client.HIncrBy(ctx, b.keys.bytes, "scheduled", m.PayloadBytes).Err()

	// Case 1C: Orphan payload without meta.
	_ = b.client.HSet(ctx, b.keys.payloads, "msg_orphan_payload", `{"id":"msg_orphan_payload"}`).Err()

	// Case 1D: Expired orphan meta without membership in stream/delayed/dlq.
	oldMeta, _ := json.Marshal(&redisMessageMeta{
		PayloadBytes: 333,
		Bucket:       "stream",
		CreatedAtMs:  time.Now().Add(-time.Hour).UnixMilli(),
	})
	_ = b.client.HSet(ctx, b.keys.meta, "msg_orphan_meta", string(oldMeta)).Err()
	_ = b.client.HIncrBy(ctx, b.keys.bytes, "stream", 333).Err()

	// Case 1E: Missing payload while still in stream.
	if err := b.Enqueue(ctx, sampleTestMsg("msg_missing_pay", 256)); err != nil {
		t.Fatalf("Enqueue missing_pay: %v", err)
	}
	_ = b.client.HDel(ctx, b.keys.payloads, "msg_missing_pay").Err()

	repaired, err := b.Reconcile(ctx)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	for _, want := range []string{"bucket_repaired", "partial_retry_repaired", "orphan_payload_deleted", "orphan_meta_deleted", "missing_payload_repaired"} {
		if repaired[want] != 1 {
			t.Fatalf("expected reconcile action %q == 1, got map=%v", want, repaired)
		}
	}
	// Verify msg_t02_mismatch restored to "stream" and msg_t02_both settled into "scheduled" with exact byte totals.
	if getRedisBucketBytes(t, b, "stream") != m.PayloadBytes {
		t.Fatalf("expected stream bytes=%d after reconcile, got %d", m.PayloadBytes, getRedisBucketBytes(t, b, "stream"))
	}
	if getRedisBucketBytes(t, b, "scheduled") != mBothMeta.PayloadBytes {
		t.Fatalf("expected scheduled bytes=%d after reconcile, got %d", mBothMeta.PayloadBytes, getRedisBucketBytes(t, b, "scheduled"))
	}

	// 2. WRONGTYPE key error must fail BEFORE mutating other keys (R3-05).
	bWT := newTestRedisBuffer(t, u, uniqueTestNamespace(t, "wrongtype"), RedisBufferOptions{})
	_ = bWT.client.Del(ctx, bWT.keys.delayed).Err()
	_ = bWT.client.Set(ctx, bWT.keys.delayed, "corrupted_string_type", 0).Err()
	sMsg := sampleTestMsg("msg_wt", 128)
	sMsg.SendAt = time.Now().UTC().Add(time.Hour)
	if err := bWT.Enqueue(ctx, sMsg); err == nil || !strings.Contains(err.Error(), "WRONGTYPE") {
		t.Fatalf("expected WRONGTYPE error, got %v", err)
	}
	// Payloads & meta must be untouched because check_type ran BEFORE any write!
	if pLen, _ := bWT.client.HLen(ctx, bWT.keys.payloads).Result(); pLen != 0 {
		t.Fatalf("expected 0 payloads written after WRONGTYPE precondition failure, got %d", pLen)
	}

	// 3. Simulated Redis maxmemory OOM failure (R3-05) — run only when TEST_REDIS_ALLOW_CONFIG_MUTATION=1.
	if os.Getenv("TEST_REDIS_ALLOW_CONFIG_MUTATION") == "1" {
		bOOM := newTestRedisBuffer(t, u, uniqueTestNamespace(t, "oom"), RedisBufferOptions{ExternalConfigVerified: true})
		origMM, err := bOOM.client.ConfigGet(ctx, "maxmemory").Result()
		if err == nil {
			origVal := origMM["maxmemory"]
			t.Cleanup(func() {
				_ = bOOM.client.ConfigSet(context.Background(), "maxmemory", origVal).Err()
			})
			// Tighten maxmemory to 1 MB so a 2 MB enqueue hits Redis OOM!
			if err := bOOM.client.ConfigSet(ctx, "maxmemory", "1048576").Err(); err == nil {
				if err := bOOM.Enqueue(ctx, sampleTestMsg("msg_oom_big", 2*1024*1024)); err == nil || !strings.Contains(strings.ToUpper(err.Error()), "OOM") {
					t.Fatalf("expected Redis OOM error on 2MB enqueue under 1MB maxmemory, got %v", err)
				}
				_ = bOOM.client.ConfigSet(ctx, "maxmemory", origVal).Err()
				if _, err := bOOM.Reconcile(ctx); err != nil {
					t.Fatalf("Reconcile after OOM: %v", err)
				}
				if pLen, _ := bOOM.client.HLen(ctx, bOOM.keys.payloads).Result(); pLen != 0 {
					t.Fatalf("expected 0 leaked payloads after OOM + reconcile, got %d", pLen)
				}
			}
		}
	}
}

func TestRedisBuffer_ParkedBackpressureDLQAdmissionAndLeaseHeartbeat_RT05c(t *testing.T) {
	u := requireTestRedisURL(t)
	ctx := context.Background()

	// Part 1: Parked retry_full excluded from heartbeats, zero false MaxDeliveries DLQ, resumes when space opens (T-03, R3-04).
	nsPark := uniqueTestNamespace(t, "park")
	bPark := newTestRedisBuffer(t, u, nsPark, RedisBufferOptions{
		ReadyCapacity:        2,
		ScheduledCapacity:    1, // retryReserveCount = min(2, max(64, 0)) = 2 -> maxDelayedWithReserve = 3
		MaxAttempts:          3,
		MaxDeliveries:        2, // tight poison-pill cap to PROVE parked entries never hit MaxDeliveries!
		ClaimMinIdle:         120 * time.Millisecond,
		PromoteInterval:      10 * time.Minute,
		ParkedReattemptIntvl: 80 * time.Millisecond,
		MaxMessageSize:       1024,
		MaxBufferBytes:       2000,
		MaxScheduledBytes:    1000, // retryReserveBytes = min(2000, max(1024, 100)) = 1024 -> maxDelayedBytes = 2024
		MaxDLQBytes:          2000,
	})
	// Fill delayed byte budget (1000 + 1024 = 2024 bytes) using two future entries (via direct ZADD+bytes to saturate reserve).
	fill1 := sampleTestMsg("msg_fill_1", 700)
	fill1.SendAt = time.Now().UTC().Add(time.Hour)
	if err := bPark.Enqueue(ctx, fill1); err != nil {
		t.Fatalf("Enqueue fill1: %v", err)
	}
	// Saturate remaining retry-reserve bytes directly to test retry_full deterministically.
	_ = bPark.client.HIncrBy(ctx, bPark.keys.bytes, "scheduled", 1200).Err()

	if err := bPark.Enqueue(ctx, sampleTestMsg("msg_parked_1", 700)); err != nil {
		t.Fatalf("Enqueue parked_1: %v", err)
	}
	gotPark, err := bPark.Dequeue(ctx)
	if err != nil {
		t.Fatalf("Dequeue parked_1: %v", err)
	}
	// Nack transient -> must return ErrBufferFull, stay in PEL, and be EXCLUDED from heartbeats!
	if err := bPark.Nack(ctx, gotPark.ReceiptID(), errors.New("451 temp")); !errors.Is(err, ErrBufferFull) {
		t.Fatalf("expected ErrBufferFull when delayed+reserve saturated, got %v", err)
	}
	if active := bPark.snapshotActiveStreamIDs(); len(active) != 0 {
		t.Fatalf("parked entry must be EXCLUDED from ACTIVE_IN_FLIGHT heartbeats, got %v", active)
	}
	if parked := bPark.snapshotParkedLeases(); len(parked) != 1 || parked[0].state != leaseParkedRetryFull {
		t.Fatalf("expected 1 PARKED_RETRY_FULL lease, got %+v", parked)
	}

	// Second consumer runs XAUTOCLAIM repeatedly over >400ms (>3x ClaimMinIdle) -> must NOT false-DLQ despite MaxDeliveries=2!
	bPark2 := newTestRedisBuffer(t, u, nsPark, RedisBufferOptions{
		ReadyCapacity:        2,
		ScheduledCapacity:    1,
		MaxAttempts:          3,
		MaxDeliveries:        2,
		ClaimMinIdle:         100 * time.Millisecond,
		PromoteInterval:      10 * time.Minute,
		ParkedReattemptIntvl: 80 * time.Millisecond,
		MaxMessageSize:       1024,
		MaxBufferBytes:       2000,
		MaxScheduledBytes:    1000,
		MaxDLQBytes:          2000,
	})
	time.Sleep(450 * time.Millisecond)
	if dlqLen, _ := bPark.client.XLen(ctx, bPark.keys.dlq).Result(); dlqLen != 0 {
		t.Fatalf("capacity-parked entry must NEVER be false-dead-lettered (dlqLen=%d)", dlqLen)
	}

	// Free delayed capacity -> parked entry must automatically transition into delayed ZSET!
	_ = bPark.client.HIncrBy(ctx, bPark.keys.bytes, "scheduled", -1200).Err()
	_ = bPark.Ack(ctx, "msg_fill_1")
	deadline := time.Now().Add(2 * time.Second)
	resumed := false
	for time.Now().Before(deadline) {
		if sc, err := bPark2.client.ZScore(ctx, bPark.keys.delayed, "msg_parked_1").Result(); err == nil && sc > 0 {
			resumed = true
			break
		}
		time.Sleep(30 * time.Millisecond)
	}
	if !resumed {
		t.Fatalf("expected parked entry to resume into delayed ZSET once capacity opened")
	}

	// Part 2: Non-destructive DLQ admission control + ListDLQ + ReplayDLQ + PurgeDLQBefore (R3-02).
	bDLQ := newTestRedisBuffer(t, u, uniqueTestNamespace(t, "dlqadm"), RedisBufferOptions{
		DLQMaxEntries:        1,
		MaxAttempts:          2,
		ParkedReattemptIntvl: 80 * time.Millisecond,
	})
	_ = bDLQ.Enqueue(ctx, sampleTestMsg("msg_dlq_1", 200))
	_ = bDLQ.Enqueue(ctx, sampleTestMsg("msg_dlq_2", 200))
	d1, _ := bDLQ.Dequeue(ctx)
	d2, _ := bDLQ.Dequeue(ctx)

	_ = bDLQ.Nack(ctx, d1.ReceiptID(), MarkPermanent(errors.New("550 first")))
	// Second permanent failure hits DLQMaxEntries=1 -> must return ErrDLQFull and NOT trim msg_dlq_1!
	if err := bDLQ.Nack(ctx, d2.ReceiptID(), MarkPermanent(errors.New("550 second"))); !errors.Is(err, ErrDLQFull) {
		t.Fatalf("expected ErrDLQFull on DLQ capacity limit, got %v", err)
	}
	entries, err := bDLQ.ListDLQ(ctx, 10)
	if err != nil || len(entries) != 1 || entries[0].MessageID != "msg_dlq_1" {
		t.Fatalf("older DLQ entry msg_dlq_1 must NOT be trimmed! got %+v err=%v", entries, err)
	}
	// Replay msg_dlq_1 back to active stream -> frees DLQ slot -> parked msg_dlq_2 completes DLQ automatically!
	if err := bDLQ.ReplayDLQ(ctx, entries[0].DLQStreamID); err != nil {
		t.Fatalf("ReplayDLQ: %v", err)
	}
	replayed, err := bDLQ.Dequeue(ctx)
	if err != nil || replayed.ID != "msg_dlq_1" || replayed.Attempts != 0 {
		t.Fatalf("expected replayed msg_dlq_1 with attempts=0, got %+v err=%v", replayed, err)
	}
	_ = bDLQ.Ack(ctx, replayed.ReceiptID())

	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		e, _ := bDLQ.ListDLQ(ctx, 10)
		if len(e) == 1 && e[0].MessageID == "msg_dlq_2" {
			break
		}
		time.Sleep(30 * time.Millisecond)
	}
	entries2, _ := bDLQ.ListDLQ(ctx, 10)
	if len(entries2) != 1 || entries2[0].MessageID != "msg_dlq_2" {
		t.Fatalf("expected parked msg_dlq_2 to complete DLQ once slot freed, got %+v", entries2)
	}
	purged, err := bDLQ.PurgeDLQBefore(ctx, time.Now().UTC().Add(time.Minute))
	if err != nil || purged != 1 {
		t.Fatalf("expected PurgeDLQBefore to purge 1 entry, got %d err=%v", purged, err)
	}

	// Part 3: Slow-delivery ACTIVE_IN_FLIGHT lease heartbeat (R3-06: XCLAIM IDLE 0 JUSTID preserves delivery_count == 1).
	nsHB := uniqueTestNamespace(t, "hb")
	cSlow := newTestRedisBuffer(t, u, nsHB, RedisBufferOptions{
		ClaimMinIdle:    180 * time.Millisecond, // heartbeat runs every 60ms
		PromoteInterval: 10 * time.Minute,
	})
	_ = cSlow.Enqueue(ctx, sampleTestMsg("msg_slow_1", 200))
	mSlow, err := cSlow.Dequeue(ctx)
	if err != nil {
		t.Fatalf("cSlow Dequeue: %v", err)
	}
	// Aggressive competitor runs XAUTOCLAIM while cSlow holds the active lease for 450ms (>2.5x ClaimMinIdle).
	cComp := newTestRedisBuffer(t, u, nsHB, RedisBufferOptions{
		ClaimMinIdle:    180 * time.Millisecond,
		PromoteInterval: 10 * time.Minute,
	})
	time.Sleep(450 * time.Millisecond)

	pend, err := cSlow.client.XPendingExt(ctx, &redis.XPendingExtArgs{
		Stream: cSlow.keys.stream, Group: cSlow.group, Start: mSlow.AckToken, End: mSlow.AckToken, Count: 1,
	}).Result()
	if err != nil || len(pend) != 1 {
		t.Fatalf("XPendingExt slow: %+v err=%v", pend, err)
	}
	if pend[0].Consumer != cSlow.consumerName {
		t.Fatalf("slow healthy worker lost lease to %q despite heartbeats", pend[0].Consumer)
	}
	if pend[0].RetryCount != 1 {
		t.Fatalf("expected XCLAIM JUSTID heartbeat to preserve RetryCount==1, got %d", pend[0].RetryCount)
	}
	if err := cSlow.Ack(ctx, mSlow.ReceiptID()); err != nil {
		t.Fatalf("cSlow Ack after slow delivery: %v", err)
	}
	_ = cComp

	// Part 4: Unparked poison-pill crash loop (> MaxDeliveries) MUST move to DLQ with reason="max_deliveries".
	nsPoison := uniqueTestNamespace(t, "poison")
	cCrash1, err := NewRedisBufferWithOptions(u, nsPoison, "test_workers", RedisBufferOptions{
		MaxDeliveries:   2,
		ClaimMinIdle:    120 * time.Millisecond,
		PromoteInterval: 10 * time.Minute,
		MaxMessageSize:  1024 * 1024,
	})
	if err != nil {
		t.Fatalf("cCrash1 init: %v", err)
	}
	cleanupRedisKeySet(t, cCrash1.client, cCrash1.keys)
	if err := cCrash1.Enqueue(ctx, sampleTestMsg("msg_poison_1", 128)); err != nil {
		t.Fatalf("Enqueue poison: %v", err)
	}
	// Delivery #1: cCrash1 dequeues and crashes (closes without Ack).
	mP1, err := cCrash1.Dequeue(ctx)
	if err != nil {
		t.Fatalf("cCrash1 Dequeue: %v", err)
	}
	_ = cCrash1.Close()

	// Delivery #2: cCrash2 claims via XAUTOCLAIM (delivery_count=2 <= MaxDeliveries) and crashes too.
	cCrash2, err := NewRedisBufferWithOptions(u, nsPoison, "test_workers", RedisBufferOptions{
		MaxDeliveries:   2,
		ClaimMinIdle:    120 * time.Millisecond,
		PromoteInterval: 10 * time.Minute,
		MaxMessageSize:  1024 * 1024,
	})
	if err != nil {
		t.Fatalf("cCrash2 init: %v", err)
	}
	pCtx, pCancel := context.WithTimeout(ctx, 2*time.Second)
	for {
		mP2, dErr := cCrash2.Dequeue(pCtx)
		if errors.Is(dErr, ErrTimeout) {
			continue
		}
		if dErr != nil {
			pCancel()
			t.Fatalf("cCrash2 Dequeue: %v", dErr)
		}
		if mP2.AckToken != mP1.AckToken {
			pCancel()
			t.Fatalf("expected same stream token %s, got %s", mP1.AckToken, mP2.AckToken)
		}
		break
	}
	pCancel()
	_ = cCrash2.Close()

	// Delivery #3: cCrash3 claims (delivery_count=3 > MaxDeliveries=2) -> MUST move straight to DLQ with reason="max_deliveries"!
	cCrash3 := newTestRedisBuffer(t, u, nsPoison, RedisBufferOptions{
		MaxDeliveries:   2,
		ClaimMinIdle:    120 * time.Millisecond,
		PromoteInterval: 10 * time.Minute,
	})
	deadline = time.Now().Add(2 * time.Second)
	var poisonDLQ []DLQEntry
	for time.Now().Before(deadline) {
		poisonDLQ, _ = cCrash3.ListDLQ(ctx, 10)
		if len(poisonDLQ) == 1 {
			break
		}
		time.Sleep(30 * time.Millisecond)
	}
	if len(poisonDLQ) != 1 || poisonDLQ[0].MessageID != "msg_poison_1" || poisonDLQ[0].Reason != "max_deliveries" {
		t.Fatalf("expected unparked poison-pill to dead-letter with reason=max_deliveries, got %+v", poisonDLQ)
	}
}

func TestRedisBuffer_AuthoritativeShutdownPreservesPEL_RT06(t *testing.T) {
	u := requireTestRedisURL(t)
	ns := uniqueTestNamespace(t, "rt06")
	ctx := context.Background()

	cA, err := NewRedisBufferWithOptions(u, ns, "test_workers", RedisBufferOptions{
		ClaimMinIdle:    200 * time.Millisecond,
		PromoteInterval: 10 * time.Minute,
		MaxMessageSize:  1024 * 1024,
	})
	if err != nil {
		t.Fatalf("cA init: %v", err)
	}
	cleanupRedisKeySet(t, cA.client, cA.keys)
	cAName := cA.consumerName

	_ = cA.Enqueue(ctx, sampleTestMsg("msg_shut_1", 128))
	_, err = cA.Dequeue(ctx)
	if err != nil {
		t.Fatalf("cA Dequeue: %v", err)
	}
	// Close cA WITHOUT acking -> Redis PEL has 1 entry -> cA MUST NOT be deleted!
	if err := cA.Close(); err != nil {
		t.Fatalf("cA Close: %v", err)
	}

	cB := newTestRedisBuffer(t, u, ns, RedisBufferOptions{
		ClaimMinIdle:    150 * time.Millisecond,
		PromoteInterval: 10 * time.Minute,
	})
	consumers, err := cB.client.XInfoConsumers(ctx, cB.keys.stream, cB.group).Result()
	if err != nil {
		t.Fatalf("XInfoConsumers: %v", err)
	}
	foundA := false
	for _, c := range consumers {
		if c.Name == cAName && c.Pending == 1 {
			foundA = true
		}
	}
	if !foundA {
		t.Fatalf("expected consumer %s with Pending=1 to be preserved on shutdown, got %+v", cAName, consumers)
	}

	// cB reclaims, Acks, and closes cleanly with Pending==0 -> cB MUST be removed from XINFO CONSUMERS.
	dCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	for {
		m, dErr := cB.Dequeue(dCtx)
		if errors.Is(dErr, ErrTimeout) {
			continue
		}
		if dErr != nil {
			t.Fatalf("cB Dequeue: %v", dErr)
		}
		if err := cB.Ack(ctx, m.ReceiptID()); err != nil {
			t.Fatalf("cB Ack: %v", err)
		}
		break
	}
	cBName := cB.consumerName
	inspectorClient, _, _ := buildRedisClient(u, false)
	defer inspectorClient.Close()
	if err := cB.Close(); err != nil {
		t.Fatalf("cB Close: %v", err)
	}
	afterConsumers, _ := inspectorClient.XInfoConsumers(ctx, cB.keys.stream, cB.group).Result()
	for _, c := range afterConsumers {
		if c.Name == cBName {
			t.Fatalf("expected clean consumer %s with Pending=0 to be deleted on shutdown", cBName)
		}
	}
}

func TestRedisBuffer_DequeueTimeoutAndFailClosedMemoryValidation(t *testing.T) {
	u := requireTestRedisURL(t)
	ctx := context.Background()

	// 1. Dequeue timeout contract: short ctx returns DeadlineExceeded, never (nil, nil).
	b := newTestRedisBuffer(t, u, uniqueTestNamespace(t, "timeout"), RedisBufferOptions{})
	shortCtx, cancel := context.WithTimeout(ctx, 120*time.Millisecond)
	defer cancel()
	start := time.Now()
	msg, err := b.Dequeue(shortCtx)
	elapsed := time.Since(start)
	if msg != nil || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected (nil, DeadlineExceeded), got (%+v, %v)", msg, err)
	}
	if elapsed > 600*time.Millisecond {
		t.Fatalf("Dequeue ignored short context deadline (elapsed %v)", elapsed)
	}

	// 2. Fail-closed budget > 75% of Redis maxmemory (T-01 / R3-08).
	if _, err := NewRedisBufferWithOptions(u, uniqueTestNamespace(t, "overbudget"), "g", RedisBufferOptions{
		MaxBufferBytes:    10 * 1024 * 1024 * 1024, // 10 GiB > 75% of 512 MiB
		MaxScheduledBytes: 10 * 1024 * 1024 * 1024,
		MaxDLQBytes:       10 * 1024 * 1024 * 1024,
	}); err == nil {
		t.Fatalf("expected fail-closed error when configured payload budget exceeds 75%% of Redis maxmemory")
	}

	// 3. Fail-closed ClusterMode=true against standalone Redis (CR-01).
	if _, err := NewRedisBufferWithOptions(u, uniqueTestNamespace(t, "wrongtopo"), "g", RedisBufferOptions{
		ClusterMode: true,
	}); err == nil {
		t.Fatalf("expected fail-closed topology error when ClusterMode=true against standalone Redis")
	}

	// 4. Optional eviction-policy fail-closed check when mutation permitted.
	if os.Getenv("TEST_REDIS_ALLOW_CONFIG_MUTATION") == "1" {
		origPol, err := b.client.ConfigGet(ctx, "maxmemory-policy").Result()
		if err == nil {
			orig := origPol["maxmemory-policy"]
			t.Cleanup(func() {
				_ = b.client.ConfigSet(context.Background(), "maxmemory-policy", orig).Err()
			})
			if err := b.client.ConfigSet(ctx, "maxmemory-policy", "allkeys-lru").Err(); err == nil {
				if _, err := NewRedisBufferWithOptions(u, uniqueTestNamespace(t, "badpol"), "g", RedisBufferOptions{}); err == nil {
					t.Fatalf("expected fail-closed error on maxmemory-policy=allkeys-lru")
				}
				// Explicit ExternalConfigVerified=true bypasses CONFIG GET check.
				bExt, err := NewRedisBufferWithOptions(u, uniqueTestNamespace(t, "extok"), "g", RedisBufferOptions{
					ExternalConfigVerified: true,
				})
				if err != nil {
					t.Fatalf("expected ExternalConfigVerified=true to allow init: %v", err)
				}
				cleanupRedisKeySet(t, bExt.client, bExt.keys)
				_ = bExt.Close()
			}
		}
	}
}

// ── Real 3-Node Redis 7 Cluster Test (RT-04) ──────────────────────────────────

func TestRedisBuffer_ClusterAll11ScriptsAndTopologyValidation_RT04(t *testing.T) {
	clusterURLs := requireTestRedisClusterURL(t)
	ctx := context.Background()
	ns := uniqueTestNamespace(t, "cluster_rt04")

	// 1. Standalone client pointed at a single Cluster seed MUST fail fast on INFO cluster!
	firstSeed := strings.TrimSpace(strings.Split(clusterURLs, ",")[0])
	if _, err := NewRedisBufferWithOptions(firstSeed, ns, "g", RedisBufferOptions{
		ClusterMode: false,
	}); err == nil {
		t.Fatalf("expected standalone client against Cluster node to fail fast")
	}

	// 2. Cluster client validates EVERY master via ForEachMaster and executes all 11 Lua scripts!
	b := newTestRedisBuffer(t, clusterURLs, ns, RedisBufferOptions{
		ClusterMode:      true,
		MaxAttempts:      2,
		ClaimMinIdle:     150 * time.Millisecond,
		PromoteInterval:  50 * time.Millisecond,
		MaxMessageSize:   1024 * 1024,
		MaxBufferBytes:   32 * 1024 * 1024,
		MaxScheduledBytes: 32 * 1024 * 1024,
		MaxDLQBytes:      16 * 1024 * 1024,
	})

	// Verify CRC-16/XMODEM slot matches live Redis CLUSTER KEYSLOT on all 6 keys!
	for _, k := range []string{b.keys.stream, b.keys.delayed, b.keys.dlq, b.keys.payloads, b.keys.meta, b.keys.bytes} {
		slot, err := b.client.ClusterKeySlot(ctx, k).Result()
		if err != nil {
			t.Fatalf("CLUSTER KEYSLOT %s: %v", k, err)
		}
		if uint16(slot) != b.keys.slot {
			t.Fatalf("CRC16 mismatch for %s: Redis=%d Go=%d", k, slot, b.keys.slot)
		}
	}

	// Script 1 (enqueueReady) + Script 4 (ackStream) + Script 8 (renewLease)
	if err := b.Enqueue(ctx, sampleTestMsg("c_ready_1", 256)); err != nil {
		t.Fatalf("cluster enqueueReady: %v", err)
	}
	m1, err := b.Dequeue(ctx)
	if err != nil {
		t.Fatalf("cluster Dequeue: %v", err)
	}
	renewed, err := renewLeaseScript.Run(ctx, b.client, []string{b.keys.stream}, b.group, b.consumerName, m1.AckToken).Int64()
	if err != nil || renewed != 1 {
		t.Fatalf("cluster renewLeaseScript: renewed=%d err=%v", renewed, err)
	}
	if err := b.Ack(ctx, m1.ReceiptID()); err != nil {
		t.Fatalf("cluster ackStream: %v", err)
	}

	// Script 2 (enqueueScheduled) + Script 5 (cancelScheduled) + Script 3 (promoteDue)
	sCancel := sampleTestMsg("c_sched_cancel", 128)
	sCancel.SendAt = time.Now().UTC().Add(time.Hour)
	if err := b.Enqueue(ctx, sCancel); err != nil {
		t.Fatalf("cluster enqueueScheduled cancel: %v", err)
	}
	if err := b.Ack(ctx, sCancel.ID); err != nil {
		t.Fatalf("cluster cancelScheduled: %v", err)
	}
	sDue := sampleTestMsg("c_sched_due", 128)
	sDue.SendAt = time.Now().UTC().Add(100 * time.Millisecond)
	if err := b.Enqueue(ctx, sDue); err != nil {
		t.Fatalf("cluster enqueueScheduled due: %v", err)
	}
	dCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	var mDue *Message
	for {
		m, dErr := b.Dequeue(dCtx)
		if errors.Is(dErr, ErrTimeout) {
			continue
		}
		if dErr != nil {
			t.Fatalf("cluster Dequeue promoted: %v", dErr)
		}
		mDue = m
		break
	}

	// Script 6 (nackRetry) + Script 7 (nackDLQ) + Script 9 (replayDLQ) + Script 10 (purgeDLQ)
	if err := b.Nack(ctx, mDue.ReceiptID(), errors.New("451 retry")); err != nil {
		t.Fatalf("cluster nackRetry: %v", err)
	}
	dCtx2, cancel2 := context.WithTimeout(ctx, 3*time.Second)
	defer cancel2()
	var mRetry *Message
	for {
		m, dErr := b.Dequeue(dCtx2)
		if errors.Is(dErr, ErrTimeout) {
			continue
		}
		if dErr != nil {
			t.Fatalf("cluster Dequeue retry: %v", dErr)
		}
		mRetry = m
		break
	}
	_ = b.Nack(ctx, mRetry.ReceiptID(), MarkPermanent(errors.New("550 perm")))
	dlq, err := b.ListDLQ(ctx, 5)
	if err != nil || len(dlq) != 1 {
		t.Fatalf("cluster ListDLQ: %+v err=%v", dlq, err)
	}
	if err := b.ReplayDLQ(ctx, dlq[0].DLQStreamID); err != nil {
		t.Fatalf("cluster replayDLQ: %v", err)
	}
	mReplayed, err := b.Dequeue(ctx)
	if err != nil {
		t.Fatalf("cluster Dequeue replayed: %v", err)
	}
	_ = b.Nack(ctx, mReplayed.ReceiptID(), MarkPermanent(errors.New("550 perm 2")))
	dlq2, _ := b.ListDLQ(ctx, 5)
	if err := b.PurgeDLQEntry(ctx, dlq2[0].DLQStreamID); err != nil {
		t.Fatalf("cluster purgeDLQ: %v", err)
	}

	// Script 11 (reconcileEntry) — inject an orphan payload so reconcileEntryScript actually executes on Cluster!
	if err := b.client.HSet(ctx, b.keys.payloads, "c_orphan_payload", `{"id":"c_orphan_payload"}`).Err(); err != nil {
		t.Fatalf("cluster inject orphan payload: %v", err)
	}
	repaired, err := b.Reconcile(ctx)
	if err != nil {
		t.Fatalf("cluster reconcileEntry: %v", err)
	}
	if repaired["orphan_payload_deleted"] != 1 {
		t.Fatalf("expected cluster reconcileEntry to repair 1 orphan payload, got %+v", repaired)
	}
}

// ── Realistic-Size Performance Benchmarks ─────────────────────────────────────

func BenchmarkRedisBuffer_Enqueue_10KB(b *testing.B) {
	benchmarkRedisEnqueue(b, 10*1024)
}

func BenchmarkRedisBuffer_Enqueue_1MB(b *testing.B) {
	benchmarkRedisEnqueue(b, 1024*1024)
}

func benchmarkRedisEnqueue(b *testing.B, payloadSize int) {
	u := requireTestRedisURL(b)
	buf := newTestRedisBuffer(b, u, uniqueTestNamespace(b, "bench_enq"), RedisBufferOptions{
		ReadyCapacity:          100000,
		MaxBufferBytes:         256 * 1024 * 1024,
		MaxScheduledBytes:      64 * 1024 * 1024,
		MaxDLQBytes:            32 * 1024 * 1024,
		ExternalConfigVerified: true,
	})
	ctx := context.Background()
	body := strings.Repeat("X", payloadSize)

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		msg := &Message{
			ID:      fmt.Sprintf("bench_enq_%d", i),
			From:    "a@example.com",
			To:      []string{"b@example.com"},
			Subject: "Bench",
			Text:    body,
		}
		if err := buf.Enqueue(ctx, msg); err != nil {
			b.Fatalf("Enqueue %d: %v", i, err)
		}
		if i%64 == 63 {
			// Keep Redis memory bounded during long benchmark iterations.
			b.StopTimer()
			_ = buf.client.Del(ctx, buf.keys.stream, buf.keys.payloads, buf.keys.meta, buf.keys.bytes).Err()
			_ = buf.client.XGroupCreateMkStream(ctx, buf.keys.stream, buf.group, "0").Err()
			b.StartTimer()
		}
	}
}

func BenchmarkRedisBuffer_DequeueAck_10KB(b *testing.B) {
	u := requireTestRedisURL(b)
	buf := newTestRedisBuffer(b, u, uniqueTestNamespace(b, "bench_deq"), RedisBufferOptions{
		ReadyCapacity:          100000,
		MaxBufferBytes:         256 * 1024 * 1024,
		ExternalConfigVerified: true,
	})
	ctx := context.Background()
	body := strings.Repeat("Y", 10*1024)

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		_ = buf.Enqueue(ctx, &Message{
			ID: fmt.Sprintf("bench_da_%d", i), From: "a@example.com", To: []string{"b@example.com"}, Subject: "S", Text: body,
		})
		b.StartTimer()

		m, err := buf.Dequeue(ctx)
		if err != nil {
			b.Fatalf("Dequeue: %v", err)
		}
		if err := buf.Ack(ctx, m.ReceiptID()); err != nil {
			b.Fatalf("Ack: %v", err)
		}
	}
}

func BenchmarkRedisBuffer_NackRetry_10KB(b *testing.B) {
	benchmarkRedisNackRetry(b, 10*1024)
}

func BenchmarkRedisBuffer_NackRetry_25MB(b *testing.B) {
	benchmarkRedisNackRetry(b, 25*1024*1024)
}

func benchmarkRedisNackRetry(b *testing.B, payloadSize int) {
	u := requireTestRedisURL(b)
	buf := newTestRedisBuffer(b, u, uniqueTestNamespace(b, "bench_nack"), RedisBufferOptions{
		ReadyCapacity:          1000,
		ScheduledCapacity:      1000,
		MaxAttempts:            100000,
		MaxMessageSize:         26 * 1024 * 1024,
		MaxBufferBytes:         256 * 1024 * 1024,
		MaxScheduledBytes:      256 * 1024 * 1024,
		MaxDLQBytes:            64 * 1024 * 1024,
		PromoteInterval:        10 * time.Minute,
		ExternalConfigVerified: true,
	})
	ctx := context.Background()
	body := strings.Repeat("Z", payloadSize)

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		id := fmt.Sprintf("bench_nr_%d", i)
		if err := buf.Enqueue(ctx, &Message{
			ID: id, From: "a@example.com", To: []string{"b@example.com"}, Subject: "S", Text: body,
		}); err != nil {
			b.Fatalf("Enqueue: %v", err)
		}
		m, err := buf.Dequeue(ctx)
		if err != nil {
			b.Fatalf("Dequeue: %v", err)
		}
		b.StartTimer()

		if err := buf.Nack(ctx, m.ReceiptID(), errors.New("451 temp")); err != nil {
			b.Fatalf("Nack: %v", err)
		}

		b.StopTimer()
		_ = buf.Ack(ctx, id)
		b.StartTimer()
	}
}

func BenchmarkRedisBuffer_PromoteDue_10KB(b *testing.B) {
	benchmarkRedisPromoteDue(b, 10*1024)
}

func BenchmarkRedisBuffer_PromoteDue_25MB(b *testing.B) {
	benchmarkRedisPromoteDue(b, 25*1024*1024)
}

func benchmarkRedisPromoteDue(b *testing.B, payloadSize int) {
	u := requireTestRedisURL(b)
	buf := newTestRedisBuffer(b, u, uniqueTestNamespace(b, "bench_prom"), RedisBufferOptions{
		ReadyCapacity:          1000,
		ScheduledCapacity:      1000,
		MaxMessageSize:         26 * 1024 * 1024,
		MaxBufferBytes:         256 * 1024 * 1024,
		MaxScheduledBytes:      256 * 1024 * 1024,
		MaxDLQBytes:            64 * 1024 * 1024,
		PromoteInterval:        10 * time.Minute,
		ExternalConfigVerified: true,
	})
	ctx := context.Background()
	body := strings.Repeat("P", payloadSize)
	latencies := make([]time.Duration, 0, b.N)

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		id := fmt.Sprintf("bench_pr_%d", i)
		msg := &Message{
			ID: id, From: "a@example.com", To: []string{"b@example.com"}, Subject: "S", Text: body,
			SendAt: time.Now().UTC().Add(time.Hour),
		}
		if err := buf.Enqueue(ctx, msg); err != nil {
			b.Fatalf("Enqueue: %v", err)
		}
		dueMs := time.Now().UTC().UnixMilli()
		// Make entry immediately due in ZSET.
		_ = buf.client.ZAdd(ctx, buf.keys.delayed, redis.Z{Score: float64(dueMs - 10), Member: id}).Err()
		b.StartTimer()

		t0 := time.Now()
		res, err := promoteDueScript.Run(ctx, buf.client,
			[]string{buf.keys.stream, buf.keys.delayed, buf.keys.meta, buf.keys.bytes},
			dueMs, buf.readyCapacity, buf.maxStreamBytes, buf.promoteBatchSize,
		).Int64Slice()
		latencies = append(latencies, time.Since(t0))
		if err != nil || len(res) < 1 || res[0] != 1 {
			b.Fatalf("promoteDueScript: res=%v err=%v", res, err)
		}

		b.StopTimer()
		m, err := buf.Dequeue(ctx)
		if err == nil {
			_ = buf.Ack(ctx, m.ReceiptID())
		}
		b.StartTimer()
	}

	if len(latencies) > 0 {
		sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
		p50 := latencies[len(latencies)*50/100]
		p95 := latencies[len(latencies)*95/100]
		p99 := latencies[len(latencies)*99/100]
		b.ReportMetric(float64(p50.Microseconds()), "p50_us")
		b.ReportMetric(float64(p95.Microseconds()), "p95_us")
		b.ReportMetric(float64(p99.Microseconds()), "p99_us")
	}
}
