package buffer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dropin-labs/drop-relay/internal/config"
	"github.com/prometheus/client_golang/prometheus"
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
	if promoteElapsed > 500*time.Millisecond {
		t.Fatalf("expected O(K) payload-indirection promote < 500ms, got %v", promoteElapsed)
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
	if nackElapsed > 500*time.Millisecond {
		t.Fatalf("expected zero-payload-rewrite Nack < 500ms, got %v", nackElapsed)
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
	if dlqElapsed > 500*time.Millisecond {
		t.Fatalf("expected zero-payload-copy DLQ < 500ms, got %v", dlqElapsed)
	}

	// Structurally verify DLQ stream entry holds ONLY small reference fields (zero 25 MiB copy!).
	rawDLQ, err := b.client.XRange(ctx, b.keys.dlq, "-", "+").Result()
	if err != nil || len(rawDLQ) != 1 {
		t.Fatalf("XRange dlq: len=%d err=%v", len(rawDLQ), err)
	}
	dlqFieldBytes := 0
	for k, v := range rawDLQ[0].Values {
		dlqFieldBytes += len(k) + len(fmt.Sprint(v))
	}
	if dlqFieldBytes > 512 {
		t.Fatalf("expected DLQ stream entry to hold lightweight reference (<512B), got %d bytes", dlqFieldBytes)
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
	// Fill delayed + retry-reserve byte budget (1000 + 1024 = 2024 bytes) with REAL messages
	// so bPark2's startup reconcileBytesScript preserves genuine saturation!
	fill1 := sampleTestMsg("msg_fill_1", 700)
	fill1.SendAt = time.Now().UTC().Add(time.Hour)
	if err := bPark.Enqueue(ctx, fill1); err != nil {
		t.Fatalf("Enqueue fill1: %v", err)
	}
	// Put a second real 700B message (~830B JSON) into delayed via retry reserve (~1660B total in delayed;
	// adding msg_parked_1 (~830B) would reach ~2490B > 2024B).
	if err := bPark.Enqueue(ctx, sampleTestMsg("msg_fill_2", 700)); err != nil {
		t.Fatalf("Enqueue fill2: %v", err)
	}
	gotFill2, err := bPark.Dequeue(ctx)
	if err != nil {
		t.Fatalf("Dequeue fill2: %v", err)
	}
	if err := bPark.Nack(ctx, gotFill2.ReceiptID(), errors.New("451 fill reserve")); err != nil {
		t.Fatalf("Nack fill2 into retry reserve: %v", err)
	}
	// Push fill2 far into the future so it stays in delayed while testing saturation.
	_ = bPark.client.ZAdd(ctx, bPark.keys.delayed, redis.Z{Score: float64(time.Now().UTC().Add(time.Hour).UnixMilli()), Member: "msg_fill_2"}).Err()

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

	// Second consumer runs XAUTOCLAIM repeatedly over >400ms (>3x ClaimMinIdle) -> must remain parked
	// in PEL and NEVER false-DLQ despite MaxDeliveries=2!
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
	if _, zErr := bPark.client.ZScore(ctx, bPark.keys.delayed, "msg_parked_1").Result(); !errors.Is(zErr, redis.Nil) {
		t.Fatalf("expected msg_parked_1 to remain parked in PEL while delayed+reserve is saturated")
	}

	// Free delayed capacity -> parked entry must automatically transition into delayed ZSET!
	if err := bPark.Ack(ctx, "msg_fill_1"); err != nil {
		t.Fatalf("cancel fill1: %v", err)
	}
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

	// Script 11 (reconcileEntry) + Script 12 (reconcileBytes) on Cluster:
	// inject an orphan payload AND corrupt {tag}:bytes so BOTH scripts execute and mutate on Cluster!
	if err := b.client.HSet(ctx, b.keys.payloads, "c_orphan_payload", `{"id":"c_orphan_payload"}`).Err(); err != nil {
		t.Fatalf("cluster inject orphan payload: %v", err)
	}
	if err := b.client.HSet(ctx, b.keys.bytes, "stream", "9999").Err(); err != nil {
		t.Fatalf("cluster inject drifted bytes: %v", err)
	}
	repaired, err := b.Reconcile(ctx)
	if err != nil {
		t.Fatalf("cluster reconcile: %v", err)
	}
	if repaired["orphan_payload_deleted"] != 1 || repaired["bytes_reconciled"] != 1 {
		t.Fatalf("expected cluster reconcile to run both reconcileEntry and reconcileBytes, got %+v", repaired)
	}
	if getRedisBucketBytes(t, b, "stream") != 0 {
		t.Fatalf("expected cluster stream bytes=0 after reconcileBytesScript")
	}
}

// ── Gate 1 Review Adversarial Tests (RT-05d, RT-05e, RT-05f, RT-04b) ──────────

// TestRedisBuffer_PartialDLQReplayAndPromoteReconciliation_RT05d exercises EVERY
// intermediate crash/partial-mutation state in nackDLQScript, replayDLQScript,
// promoteDueScript, enqueueReadyScript, and orphan DLQ entries, asserting stream
// membership, PEL ownership, metadata pointers, payload survival, and byte counters.
func TestRedisBuffer_PartialDLQReplayAndPromoteReconciliation_RT05d(t *testing.T) {
	u := requireTestRedisURL(t)
	ctx := context.Background()

	readMeta := func(t *testing.T, b *RedisBuffer, id string) redisMessageMeta {
		t.Helper()
		raw, err := b.client.HGet(ctx, b.keys.meta, id).Result()
		if err != nil {
			t.Fatalf("HGet meta %s: %v", id, err)
		}
		var m redisMessageMeta
		if err := json.Unmarshal([]byte(raw), &m); err != nil {
			t.Fatalf("unmarshal meta %s: %v", id, err)
		}
		return m
	}

	t.Run("dlq_after_xadd_before_xack_xdel", func(t *testing.T) {
		b := newTestRedisBuffer(t, u, uniqueTestNamespace(t, "dlq1"), RedisBufferOptions{
			ClaimMinIdle:    100 * time.Millisecond,
			PromoteInterval: 10 * time.Minute,
		})
		if err := b.Enqueue(ctx, sampleTestMsg("msg_dlq_p1", 512)); err != nil {
			t.Fatalf("Enqueue: %v", err)
		}
		got, err := b.Dequeue(ctx)
		if err != nil {
			t.Fatalf("Dequeue: %v", err)
		}
		beforeMeta := readMeta(t, b, got.ID)

		// Simulate crash immediately after XADD dlq (before XACK, XDEL stream, HSET meta, move_bytes).
		did, err := b.client.XAdd(ctx, &redis.XAddArgs{
			Stream: b.keys.dlq,
			Values: map[string]any{"id": got.ID, "reason": "permanent_smtp_error", "error": "550 simulated", "failed_at": fmt.Sprintf("%d", time.Now().UTC().UnixMilli())},
		}).Result()
		if err != nil {
			t.Fatalf("XAdd dlq: %v", err)
		}

		repaired, err := b.Reconcile(ctx)
		if err != nil {
			t.Fatalf("Reconcile: %v", err)
		}
		if repaired["partial_dlq_repaired"] != 1 {
			t.Fatalf("expected partial_dlq_repaired=1, got %+v", repaired)
		}
		if xlen, _ := b.client.XLen(ctx, b.keys.stream).Result(); xlen != 0 {
			t.Fatalf("expected stream XLEN=0, got %d", xlen)
		}
		if pend, _ := b.client.XPending(ctx, b.keys.stream, b.group).Result(); pend.Count != 0 {
			t.Fatalf("expected PEL=0, got %d", pend.Count)
		}
		if dlen, _ := b.client.XLen(ctx, b.keys.dlq).Result(); dlen != 1 {
			t.Fatalf("expected dlq XLEN=1, got %d", dlen)
		}
		if exists, _ := b.client.HExists(ctx, b.keys.payloads, got.ID).Result(); !exists {
			t.Fatalf("payload was lost during partial DLQ reconciliation")
		}
		afterMeta := readMeta(t, b, got.ID)
		if afterMeta.Bucket != "dlq" || afterMeta.DLQID != did || afterMeta.StreamID != "" {
			t.Fatalf("unexpected repaired meta: %+v (want dlq_id=%s)", afterMeta, did)
		}
		if getRedisBucketBytes(t, b, "stream") != 0 || getRedisBucketBytes(t, b, "dlq") != beforeMeta.PayloadBytes {
			t.Fatalf("unexpected bytes after DLQ-1 repair: stream=%d dlq=%d want=%d",
				getRedisBucketBytes(t, b, "stream"), getRedisBucketBytes(t, b, "dlq"), beforeMeta.PayloadBytes)
		}
	})

	t.Run("dlq_after_xdel_before_meta_update_aged_no_silent_loss", func(t *testing.T) {
		b := newTestRedisBuffer(t, u, uniqueTestNamespace(t, "dlq2"), RedisBufferOptions{
			ClaimMinIdle:    100 * time.Millisecond,
			PromoteInterval: 10 * time.Minute,
		})
		if err := b.Enqueue(ctx, sampleTestMsg("msg_dlq_p2", 640)); err != nil {
			t.Fatalf("Enqueue: %v", err)
		}
		got, err := b.Dequeue(ctx)
		if err != nil {
			t.Fatalf("Dequeue: %v", err)
		}
		// Age created_at_ms past minOrphanAgeMs to PROVE Reconcile never mistakenly orphan-deletes it!
		m := readMeta(t, b, got.ID)
		m.CreatedAtMs = time.Now().Add(-2 * time.Hour).UnixMilli()
		rawAged, _ := json.Marshal(&m)
		_ = b.client.HSet(ctx, b.keys.meta, got.ID, string(rawAged)).Err()

		// Simulate crash AFTER XADD dlq + XACK + XDEL stream, BEFORE HSET meta (meta still says stream, dlq_id="").
		did, err := b.client.XAdd(ctx, &redis.XAddArgs{
			Stream: b.keys.dlq,
			Values: map[string]any{"id": got.ID, "reason": "max_attempts", "error": "451 exhausted", "failed_at": fmt.Sprintf("%d", time.Now().UTC().UnixMilli())},
		}).Result()
		if err != nil {
			t.Fatalf("XAdd dlq: %v", err)
		}
		_ = b.client.XAck(ctx, b.keys.stream, b.group, got.AckToken).Err()
		_ = b.client.XDel(ctx, b.keys.stream, got.AckToken).Err()

		repaired, err := b.Reconcile(ctx)
		if err != nil {
			t.Fatalf("Reconcile: %v", err)
		}
		if repaired["partial_dlq_repaired"] != 1 || repaired["orphan_meta_deleted"] != 0 {
			t.Fatalf("expected partial_dlq_repaired=1 and orphan_meta_deleted=0, got %+v", repaired)
		}
		if exists, _ := b.client.HExists(ctx, b.keys.payloads, got.ID).Result(); !exists {
			t.Fatalf("CRITICAL: payload silently deleted during DLQ-2 reconciliation")
		}
		afterMeta := readMeta(t, b, got.ID)
		if afterMeta.Bucket != "dlq" || afterMeta.DLQID != did || afterMeta.StreamID != "" {
			t.Fatalf("unexpected meta after DLQ-2 repair: %+v", afterMeta)
		}
		if getRedisBucketBytes(t, b, "stream") != 0 || getRedisBucketBytes(t, b, "dlq") != m.PayloadBytes {
			t.Fatalf("unexpected bytes after DLQ-2 repair: stream=%d dlq=%d",
				getRedisBucketBytes(t, b, "stream"), getRedisBucketBytes(t, b, "dlq"))
		}
		dlqList, err := b.ListDLQ(ctx, 5)
		if err != nil || len(dlqList) != 1 || dlqList[0].MessageID != got.ID || dlqList[0].Bytes != m.PayloadBytes {
			t.Fatalf("ListDLQ after DLQ-2 repair: %+v err=%v", dlqList, err)
		}
	})

	t.Run("dlq_after_meta_before_bytes_move", func(t *testing.T) {
		b := newTestRedisBuffer(t, u, uniqueTestNamespace(t, "dlq3"), RedisBufferOptions{
			ClaimMinIdle:    100 * time.Millisecond,
			PromoteInterval: 10 * time.Minute,
		})
		_ = b.Enqueue(ctx, sampleTestMsg("msg_dlq_p3", 700))
		got, _ := b.Dequeue(ctx)
		m := readMeta(t, b, got.ID)
		did, _ := b.client.XAdd(ctx, &redis.XAddArgs{
			Stream: b.keys.dlq,
			Values: map[string]any{"id": got.ID, "reason": "max_attempts", "error": "err", "failed_at": fmt.Sprintf("%d", time.Now().UTC().UnixMilli())},
		}).Result()
		_ = b.client.XAck(ctx, b.keys.stream, b.group, got.AckToken).Err()
		_ = b.client.XDel(ctx, b.keys.stream, got.AckToken).Err()
		// HSET meta wrote bucket="dlq", dlq_id=did, then crashed BEFORE move_bytes.
		m.Bucket = "dlq"
		m.StreamID = ""
		m.DLQID = did
		rawPartial, _ := json.Marshal(&m)
		_ = b.client.HSet(ctx, b.keys.meta, got.ID, string(rawPartial)).Err()

		repaired, err := b.Reconcile(ctx)
		if err != nil {
			t.Fatalf("Reconcile: %v", err)
		}
		if repaired["bytes_reconciled"] != 1 {
			t.Fatalf("expected bytes_reconciled=1, got %+v", repaired)
		}
		if getRedisBucketBytes(t, b, "stream") != 0 || getRedisBucketBytes(t, b, "dlq") != m.PayloadBytes {
			t.Fatalf("byte drift not repaired: stream=%d dlq=%d",
				getRedisBucketBytes(t, b, "stream"), getRedisBucketBytes(t, b, "dlq"))
		}
		// Repeated Reconcile MUST be strictly idempotent (zero changes, exact totals).
		repaired2, err := b.Reconcile(ctx)
		if err != nil || len(repaired2) != 0 {
			t.Fatalf("expected idempotent 2nd Reconcile, got %+v err=%v", repaired2, err)
		}
		if getRedisBucketBytes(t, b, "stream") != 0 || getRedisBucketBytes(t, b, "dlq") != m.PayloadBytes {
			t.Fatalf("byte totals changed on repeated Reconcile")
		}
	})

	t.Run("replay_after_xadd_before_xdel_dlq", func(t *testing.T) {
		b := newTestRedisBuffer(t, u, uniqueTestNamespace(t, "rep1"), RedisBufferOptions{
			ClaimMinIdle:    100 * time.Millisecond,
			PromoteInterval: 10 * time.Minute,
		})
		_ = b.Enqueue(ctx, sampleTestMsg("msg_rep_p1", 512))
		got, _ := b.Dequeue(ctx)
		_ = b.Nack(ctx, got.ReceiptID(), MarkPermanent(errors.New("550 perm")))
		dlqMeta := readMeta(t, b, got.ID)

		// Simulate crash immediately after XADD stream in replayDLQScript (before XDEL dlq + HSET meta).
		newSid, err := b.client.XAdd(ctx, &redis.XAddArgs{
			Stream: b.keys.stream,
			Values: map[string]any{"id": got.ID},
		}).Result()
		if err != nil {
			t.Fatalf("XAdd stream: %v", err)
		}

		repaired, err := b.Reconcile(ctx)
		if err != nil {
			t.Fatalf("Reconcile: %v", err)
		}
		if repaired["partial_replay_repaired"] != 1 {
			t.Fatalf("expected partial_replay_repaired=1, got %+v", repaired)
		}
		if dlen, _ := b.client.XLen(ctx, b.keys.dlq).Result(); dlen != 0 {
			t.Fatalf("expected dlq XLEN=0 after replay-1 repair, got %d", dlen)
		}
		if xlen, _ := b.client.XLen(ctx, b.keys.stream).Result(); xlen != 1 {
			t.Fatalf("expected stream XLEN=1 after replay-1 repair, got %d", xlen)
		}
		afterMeta := readMeta(t, b, got.ID)
		if afterMeta.Bucket != "stream" || afterMeta.StreamID != newSid || afterMeta.DLQID != "" || afterMeta.Attempts != 0 {
			t.Fatalf("unexpected meta after replay-1 repair: %+v", afterMeta)
		}
		if getRedisBucketBytes(t, b, "dlq") != 0 || getRedisBucketBytes(t, b, "stream") != dlqMeta.PayloadBytes {
			t.Fatalf("unexpected bytes after replay-1 repair: dlq=%d stream=%d",
				getRedisBucketBytes(t, b, "dlq"), getRedisBucketBytes(t, b, "stream"))
		}
		// Must be cleanly consumable and ackable.
		mOut, err := b.Dequeue(ctx)
		if err != nil || mOut.ID != got.ID || len(mOut.Text) != 512 {
			t.Fatalf("Dequeue after replay-1 repair failed: msg=%+v err=%v", mOut, err)
		}
		if err := b.Ack(ctx, mOut.ReceiptID()); err != nil {
			t.Fatalf("Ack after replay-1 repair: %v", err)
		}
		if getRedisBucketBytes(t, b, "stream") != 0 || getRedisBucketBytes(t, b, "dlq") != 0 {
			t.Fatalf("expected 0 bytes after full Ack")
		}
	})

	t.Run("replay_after_xadd_preserves_active_pel_worker", func(t *testing.T) {
		b := newTestRedisBuffer(t, u, uniqueTestNamespace(t, "rep1b"), RedisBufferOptions{
			ClaimMinIdle:    2 * time.Second,
			PromoteInterval: 10 * time.Minute,
		})
		_ = b.Enqueue(ctx, sampleTestMsg("msg_rep_pel", 400))
		got, _ := b.Dequeue(ctx)
		_ = b.Nack(ctx, got.ReceiptID(), MarkPermanent(errors.New("550 perm")))
		dlqMeta := readMeta(t, b, got.ID)

		// Replay added new stream entry and crashed before XDEL dlq; a worker already started consuming it!
		newSid, _ := b.client.XAdd(ctx, &redis.XAddArgs{
			Stream: b.keys.stream,
			Values: map[string]any{"id": got.ID},
		}).Result()
		inFlight, err := b.Dequeue(ctx)
		if err != nil || inFlight.AckToken != newSid {
			t.Fatalf("expected worker to dequeue replayed entry %s, got %+v err=%v", newSid, inFlight, err)
		}

		repaired, err := b.Reconcile(ctx)
		if err != nil {
			t.Fatalf("Reconcile: %v", err)
		}
		if repaired["partial_replay_repaired"] != 1 {
			t.Fatalf("expected partial_replay_repaired=1, got %+v", repaired)
		}
		if dlen, _ := b.client.XLen(ctx, b.keys.dlq).Result(); dlen != 0 {
			t.Fatalf("expected stale DLQ entry removed, got dlq=%d", dlen)
		}
		if pend, _ := b.client.XPending(ctx, b.keys.stream, b.group).Result(); pend.Count != 1 {
			t.Fatalf("expected live worker PEL entry preserved, got pend=%d", pend.Count)
		}
		if getRedisBucketBytes(t, b, "dlq") != 0 || getRedisBucketBytes(t, b, "stream") != dlqMeta.PayloadBytes {
			t.Fatalf("unexpected bytes: dlq=%d stream=%d", getRedisBucketBytes(t, b, "dlq"), getRedisBucketBytes(t, b, "stream"))
		}
		if err := b.Ack(ctx, inFlight.ReceiptID()); err != nil {
			t.Fatalf("live worker Ack must succeed after reconcile: %v", err)
		}
		if getRedisBucketBytes(t, b, "stream") != 0 {
			t.Fatalf("expected stream bytes=0 after Ack")
		}
	})

	t.Run("replay_after_xdel_dlq_before_meta_update_aged_no_silent_loss", func(t *testing.T) {
		b := newTestRedisBuffer(t, u, uniqueTestNamespace(t, "rep2"), RedisBufferOptions{
			ClaimMinIdle:    100 * time.Millisecond,
			PromoteInterval: 10 * time.Minute,
		})
		_ = b.Enqueue(ctx, sampleTestMsg("msg_rep_p2", 768))
		got, _ := b.Dequeue(ctx)
		_ = b.Nack(ctx, got.ReceiptID(), MarkPermanent(errors.New("550 perm")))

		// Age created_at_ms past minOrphanAgeMs to PROVE Reconcile never silently deletes it!
		m := readMeta(t, b, got.ID)
		m.CreatedAtMs = time.Now().Add(-2 * time.Hour).UnixMilli()
		rawAged, _ := json.Marshal(&m)
		_ = b.client.HSet(ctx, b.keys.meta, got.ID, string(rawAged)).Err()

		// Simulate crash AFTER XADD stream + XDEL dlq, BEFORE HSET meta.
		newSid, _ := b.client.XAdd(ctx, &redis.XAddArgs{
			Stream: b.keys.stream,
			Values: map[string]any{"id": got.ID},
		}).Result()
		_ = b.client.XDel(ctx, b.keys.dlq, m.DLQID).Err()

		repaired, err := b.Reconcile(ctx)
		if err != nil {
			t.Fatalf("Reconcile: %v", err)
		}
		if repaired["partial_replay_repaired"] != 1 || repaired["orphan_meta_deleted"] != 0 {
			t.Fatalf("expected partial_replay_repaired=1 and orphan_meta_deleted=0, got %+v", repaired)
		}
		if exists, _ := b.client.HExists(ctx, b.keys.payloads, got.ID).Result(); !exists {
			t.Fatalf("CRITICAL: payload silently deleted during Replay-2 reconciliation")
		}
		afterMeta := readMeta(t, b, got.ID)
		if afterMeta.Bucket != "stream" || afterMeta.StreamID != newSid || afterMeta.DLQID != "" {
			t.Fatalf("unexpected meta after replay-2 repair: %+v", afterMeta)
		}
		if getRedisBucketBytes(t, b, "dlq") != 0 || getRedisBucketBytes(t, b, "stream") != m.PayloadBytes {
			t.Fatalf("unexpected bytes after replay-2: dlq=%d stream=%d",
				getRedisBucketBytes(t, b, "dlq"), getRedisBucketBytes(t, b, "stream"))
		}
		mOut, err := b.Dequeue(ctx)
		if err != nil || mOut.ID != got.ID || len(mOut.Text) != 768 {
			t.Fatalf("Dequeue after replay-2 repair failed: %+v err=%v", mOut, err)
		}
		_ = b.Ack(ctx, mOut.ReceiptID())
	})

	t.Run("replay_after_meta_before_bytes_move_and_promote_enqueue_orphan_dlq", func(t *testing.T) {
		b := newTestRedisBuffer(t, u, uniqueTestNamespace(t, "rep3"), RedisBufferOptions{
			ClaimMinIdle:    100 * time.Millisecond,
			PromoteInterval: 10 * time.Minute,
		})
		// A. Replay-3: meta updated to bucket="stream", stream_id=sid, bytes still in dlq.
		_ = b.Enqueue(ctx, sampleTestMsg("msg_rep_p3", 300))
		got, _ := b.Dequeue(ctx)
		_ = b.Nack(ctx, got.ReceiptID(), MarkPermanent(errors.New("550 perm")))
		m3 := readMeta(t, b, got.ID)
		newSid, _ := b.client.XAdd(ctx, &redis.XAddArgs{Stream: b.keys.stream, Values: map[string]any{"id": got.ID}}).Result()
		_ = b.client.XDel(ctx, b.keys.dlq, m3.DLQID).Err()
		m3.Bucket = "stream"
		m3.StreamID = newSid
		m3.DLQID = ""
		rawM3, _ := json.Marshal(&m3)
		_ = b.client.HSet(ctx, b.keys.meta, got.ID, string(rawM3)).Err()

		// B. Promote-1: inStream + inDelayed while oldBucket="scheduled".
		schedMsg := sampleTestMsg("msg_prom_p1", 256)
		schedMsg.SendAt = time.Now().UTC().Add(time.Hour)
		_ = b.Enqueue(ctx, schedMsg)
		_, _ = b.client.XAdd(ctx, &redis.XAddArgs{Stream: b.keys.stream, Values: map[string]any{"id": schedMsg.ID}}).Result()

		// C. Partial enqueue: payload + stream entry exist without meta.
		rawPayload := `{"id":"msg_enq_p1","from":"a@example.com","to":["b@example.com"],"subject":"S","text":"hello"}`
		_ = b.client.HSet(ctx, b.keys.payloads, "msg_enq_p1", rawPayload).Err()
		_, _ = b.client.XAdd(ctx, &redis.XAddArgs{Stream: b.keys.stream, Values: map[string]any{"id": "msg_enq_p1"}}).Result()

		// D. Orphan DLQ entry with no meta and no payload.
		_, _ = b.client.XAdd(ctx, &redis.XAddArgs{Stream: b.keys.dlq, Values: map[string]any{"id": "msg_dangling_dlq", "reason": "test"}}).Result()

		repaired, err := b.Reconcile(ctx)
		if err != nil {
			t.Fatalf("Reconcile: %v", err)
		}
		for _, want := range []string{"bytes_reconciled", "partial_promote_repaired", "partial_enqueue_repaired", "orphan_dlq_deleted"} {
			if repaired[want] != 1 {
				t.Fatalf("expected %s=1, got %+v", want, repaired)
			}
		}
		if dlen, _ := b.client.XLen(ctx, b.keys.dlq).Result(); dlen != 0 {
			t.Fatalf("expected dlq XLEN=0, got %d", dlen)
		}
		if zcard, _ := b.client.ZCard(ctx, b.keys.delayed).Result(); zcard != 0 {
			t.Fatalf("expected delayed ZCARD=0, got %d", zcard)
		}
		if getRedisBucketBytes(t, b, "dlq") != 0 || getRedisBucketBytes(t, b, "scheduled") != 0 {
			t.Fatalf("expected dlq/scheduled bytes=0, got dlq=%d sched=%d",
				getRedisBucketBytes(t, b, "dlq"), getRedisBucketBytes(t, b, "scheduled"))
		}
		mProm := readMeta(t, b, schedMsg.ID)
		mEnq := readMeta(t, b, "msg_enq_p1")
		wantStreamBytes := m3.PayloadBytes + mProm.PayloadBytes + mEnq.PayloadBytes
		if gotStreamBytes := getRedisBucketBytes(t, b, "stream"); gotStreamBytes != wantStreamBytes {
			t.Fatalf("expected stream bytes=%d, got %d", wantStreamBytes, gotStreamBytes)
		}
	})

	// ── Rev 3 Finding 1: Ready & Scheduled Enqueue Retry Idempotency After Ambiguous Partial Failure ──
	t.Run("enqueue_retry_after_partial_failure_no_duplicate_delivery", func(t *testing.T) {
		b := newTestRedisBuffer(t, u, uniqueTestNamespace(t, "enq_retry"), RedisBufferOptions{
			ClaimMinIdle:    2 * time.Second,
			PromoteInterval: 10 * time.Minute,
		})

		// 1A. Partial ready enqueue (HSET payloads + XADD stream succeeded; crashed BEFORE HSET meta / incr_bytes).
		// Producer retries Enqueue() with the SAME ID BEFORE Reconcile() runs!
		msg1 := sampleTestMsg("msg_ready_partial_retry", 512)
		raw1, _ := json.Marshal(&redisContentPayload{
			ID: msg1.ID, From: msg1.From, To: msg1.To, Subject: msg1.Subject, Text: msg1.Text, EnqueuedAt: time.Now().UTC(),
		})
		_ = b.client.HSet(ctx, b.keys.payloads, msg1.ID, string(raw1)).Err()
		origSid, err := b.client.XAdd(ctx, &redis.XAddArgs{
			Stream: b.keys.stream,
			Values: map[string]any{"id": msg1.ID},
		}).Result()
		if err != nil {
			t.Fatalf("inject partial ready stream entry: %v", err)
		}

		// Retry Enqueue() BEFORE Reconcile() -> MUST NOT add a 2nd stream entry!
		if err := b.Enqueue(ctx, msg1); err != nil {
			t.Fatalf("expected idempotent retry Enqueue on partial ready state to succeed, got %v", err)
		}
		if xlen, _ := b.client.XLen(ctx, b.keys.stream).Result(); xlen != 1 {
			t.Fatalf("CRITICAL: retry Enqueue created duplicate stream entries (XLEN=%d, want 1)", xlen)
		}
		m1 := readMeta(t, b, msg1.ID)
		if m1.Bucket != "stream" || m1.StreamID != origSid || m1.PayloadBytes != int64(len(raw1)) {
			t.Fatalf("unexpected reconstructed meta after ready retry: %+v (want sid=%s)", m1, origSid)
		}
		if gotBytes := getRedisBucketBytes(t, b, "stream"); gotBytes != int64(len(raw1)) {
			t.Fatalf("expected stream bytes=%d after ready retry recovery, got %d", len(raw1), gotBytes)
		}
		// Subsequent duplicate retry after meta exists MUST return ErrDuplicateID.
		if err := b.Enqueue(ctx, msg1); !errors.Is(err, ErrDuplicateID) {
			t.Fatalf("expected ErrDuplicateID after partial ready enqueue converged, got %v", err)
		}
		// Exactly ONE delivery results.
		got1, err := b.Dequeue(ctx)
		if err != nil || got1.ID != msg1.ID || got1.AckToken != origSid || len(got1.Text) != 512 {
			t.Fatalf("unexpected delivery after ready retry: msg=%+v err=%v", got1, err)
		}
		if err := b.Ack(ctx, got1.ReceiptID()); err != nil {
			t.Fatalf("Ack delivered msg1: %v", err)
		}
		shortCtx, cancel := context.WithTimeout(ctx, 150*time.Millisecond)
		defer cancel()
		if dup, dErr := b.Dequeue(shortCtx); dup != nil || !errors.Is(dErr, context.DeadlineExceeded) {
			t.Fatalf("expected exactly ONE delivery (no duplicate), got msg=%+v err=%v", dup, dErr)
		}

		// 1B. Uncommitted payload-only ready enqueue (OOM after HSET payloads, BEFORE XADD stream).
		// Producer retries Enqueue() BEFORE Reconcile() -> cleans orphan payload & commits ONCE!
		msg2 := sampleTestMsg("msg_ready_payload_only_retry", 384)
		_ = b.client.HSet(ctx, b.keys.payloads, msg2.ID, `{"id":"msg_ready_payload_only_retry","stale":true}`).Err()
		if err := b.Enqueue(ctx, msg2); err != nil {
			t.Fatalf("expected retry Enqueue after payload-only failure to succeed, got %v", err)
		}
		if xlen, _ := b.client.XLen(ctx, b.keys.stream).Result(); xlen != 1 {
			t.Fatalf("expected XLEN=1 after payload-only retry, got %d", xlen)
		}
		got2, err := b.Dequeue(ctx)
		if err != nil || got2.ID != msg2.ID || len(got2.Text) != 384 {
			t.Fatalf("unexpected delivery after payload-only retry: %+v err=%v", got2, err)
		}
		_ = b.Ack(ctx, got2.ReceiptID())

		// 1C. Consumer Dequeue() reaches partial ready enqueue (payload + stream, NO meta) BEFORE retry or Reconcile()!
		msg3 := sampleTestMsg("msg_ready_dequeue_first", 256)
		raw3, _ := json.Marshal(&redisContentPayload{
			ID: msg3.ID, From: msg3.From, To: msg3.To, Subject: msg3.Subject, Text: msg3.Text, EnqueuedAt: time.Now().UTC(),
		})
		_ = b.client.HSet(ctx, b.keys.payloads, msg3.ID, string(raw3)).Err()
		sid3, _ := b.client.XAdd(ctx, &redis.XAddArgs{Stream: b.keys.stream, Values: map[string]any{"id": msg3.ID}}).Result()
		got3, err := b.Dequeue(ctx)
		if err != nil || got3.ID != msg3.ID || got3.AckToken != sid3 || len(got3.Text) != 256 {
			t.Fatalf("Dequeue on partial ready enqueue must reconstruct meta & deliver, got %+v err=%v", got3, err)
		}
		// Verify exact stream bytes BEFORE Ack()!
		if gotB3 := getRedisBucketBytes(t, b, "stream"); gotB3 != int64(len(raw3)) {
			t.Fatalf("expected stream bytes=%d BEFORE Ack after consumer recovery, got %d", len(raw3), gotB3)
		}
		if err := b.Ack(ctx, got3.ReceiptID()); err != nil {
			t.Fatalf("Ack msg3: %v", err)
		}
		if gotB3After := getRedisBucketBytes(t, b, "stream"); gotB3After != 0 {
			t.Fatalf("expected stream bytes=0 after Ack msg3, got %d", gotB3After)
		}

		// 1D. Partial scheduled enqueue (HSET payloads + ZADD delayed, crashed BEFORE HSET meta):
		// producer retries Enqueue() BEFORE Reconcile() -> reconstructs meta, keeps single ZSET entry!
		due4 := time.Now().UTC().Add(150 * time.Millisecond)
		msg4 := sampleTestMsg("msg_sched_partial_retry", 300)
		msg4.SendAt = due4
		raw4, _ := json.Marshal(&redisContentPayload{
			ID: msg4.ID, From: msg4.From, To: msg4.To, Subject: msg4.Subject, Text: msg4.Text, EnqueuedAt: time.Now().UTC(),
		})
		_ = b.client.HSet(ctx, b.keys.payloads, msg4.ID, string(raw4)).Err()
		_ = b.client.ZAdd(ctx, b.keys.delayed, redis.Z{Score: float64(due4.UnixMilli()), Member: msg4.ID}).Err()
		if err := b.Enqueue(ctx, msg4); err != nil {
			t.Fatalf("expected retry Enqueue on partial scheduled state to succeed, got %v", err)
		}
		if zcard, _ := b.client.ZCard(ctx, b.keys.delayed).Result(); zcard != 1 {
			t.Fatalf("expected ZCARD=1, got %d", zcard)
		}
		m4 := readMeta(t, b, msg4.ID)
		if m4.Bucket != "scheduled" || m4.SendAtMs != due4.UnixMilli() {
			t.Fatalf("unexpected reconstructed scheduled meta: %+v", m4)
		}
		if gotB := getRedisBucketBytes(t, b, "scheduled"); gotB != int64(len(raw4)) {
			t.Fatalf("expected scheduled bytes=%d, got %d", len(raw4), gotB)
		}
		// Wait until due, promote, and confirm single delivery.
		time.Sleep(200 * time.Millisecond)
		res, err := promoteDueScript.Run(ctx, b.client,
			[]string{b.keys.stream, b.keys.delayed, b.keys.meta, b.keys.bytes},
			time.Now().UTC().UnixMilli(), b.readyCapacity, b.maxStreamBytes, b.promoteBatchSize,
		).Int64Slice()
		if err != nil || len(res) < 1 || res[0] != 1 {
			t.Fatalf("promote recovered scheduled retry: res=%v err=%v", res, err)
		}
		got4, err := b.Dequeue(ctx)
		if err != nil || got4.ID != msg4.ID || len(got4.Text) != 300 {
			t.Fatalf("Dequeue recovered scheduled msg4: %+v err=%v", got4, err)
		}
		if err := b.Ack(ctx, got4.ReceiptID()); err != nil {
			t.Fatalf("Ack msg4: %v", err)
		}
	})

	// ── Rev 4 Blocker 1: Consumer-Side Partial Enqueue Recovery & Byte-Accounting Generation Invariant ──
	t.Run("consumer_partial_enqueue_byte_accounting", func(t *testing.T) {
		t.Run("no_active_sweep", func(t *testing.T) {
			b := newTestRedisBuffer(t, u, uniqueTestNamespace(t, "cons_nosweep"), RedisBufferOptions{
				ClaimMinIdle:    5 * time.Second,
				PromoteInterval: 10 * time.Minute,
			})

			// Seed an in-flight baseline message so stream bytes > 0 and next Dequeue hits our partial entry directly.
			seedMsg := sampleTestMsg("seed_nosweep", 400)
			if err := b.Enqueue(ctx, seedMsg); err != nil {
				t.Fatalf("Enqueue seed: %v", err)
			}
			seedMeta := readMeta(t, b, seedMsg.ID)
			gotSeed, err := b.Dequeue(ctx)
			if err != nil || gotSeed.ID != seedMsg.ID {
				t.Fatalf("Dequeue seed: msg=%+v err=%v", gotSeed, err)
			}

			// Ensure no sweep is active.
			if inProg, _ := b.client.HGet(ctx, b.keys.bytes, "recon_in_progress").Result(); inProg == "1" {
				t.Fatalf("expected no active sweep, got recon_in_progress=1")
			}

			// Simulate partial ready enqueue: payload + XADD succeeded, crashed BEFORE HSET meta and incr_bytes.
			partialMsg := sampleTestMsg("msg_cons_nosweep", 512)
			rawPartial, _ := json.Marshal(&redisContentPayload{
				ID: partialMsg.ID, From: partialMsg.From, To: partialMsg.To,
				Subject: partialMsg.Subject, Text: partialMsg.Text, EnqueuedAt: time.Now().UTC(),
			})
			partialLen := int64(len(rawPartial))
			_ = b.client.HSet(ctx, b.keys.payloads, partialMsg.ID, string(rawPartial)).Err()
			partialSid, err := b.client.XAdd(ctx, &redis.XAddArgs{
				Stream: b.keys.stream,
				Values: map[string]any{"id": partialMsg.ID},
			}).Result()
			if err != nil {
				t.Fatalf("XAdd partial: %v", err)
			}
			// Pre-condition: stream bytes are understated (only seedMeta.PayloadBytes).
			if preB := getRedisBucketBytes(t, b, "stream"); preB != seedMeta.PayloadBytes {
				t.Fatalf("pre-condition mismatch: stream bytes=%d want=%d", preB, seedMeta.PayloadBytes)
			}

			// Recover through Dequeue() and verify EXACT stream bytes BEFORE acknowledging!
			gotPartial, err := b.Dequeue(ctx)
			if err != nil || gotPartial.ID != partialMsg.ID || gotPartial.AckToken != partialSid || len(gotPartial.Text) != 512 {
				t.Fatalf("Dequeue partial failed: msg=%+v err=%v", gotPartial, err)
			}
			mPartial := readMeta(t, b, partialMsg.ID)
			if mPartial.Bucket != "stream" || mPartial.StreamID != partialSid || mPartial.PayloadBytes != partialLen {
				t.Fatalf("unexpected reconstructed meta: %+v", mPartial)
			}
			wantStreamBytes := seedMeta.PayloadBytes + partialLen
			if gotB := getRedisBucketBytes(t, b, "stream"); gotB != wantStreamBytes {
				t.Fatalf("stream bytes BEFORE Ack mismatch (no active sweep): got=%d want=%d", gotB, wantStreamBytes)
			}

			// Acknowledge partial message -> stream bytes drop cleanly to seedMeta.PayloadBytes.
			if err := b.Ack(ctx, gotPartial.ReceiptID()); err != nil {
				t.Fatalf("Ack partial: %v", err)
			}
			if gotB := getRedisBucketBytes(t, b, "stream"); gotB != seedMeta.PayloadBytes {
				t.Fatalf("stream bytes after Ack partial: got=%d want=%d", gotB, seedMeta.PayloadBytes)
			}
			if err := b.Ack(ctx, gotSeed.ReceiptID()); err != nil {
				t.Fatalf("Ack seed: %v", err)
			}
			if gotB := getRedisBucketBytes(t, b, "stream"); gotB != 0 {
				t.Fatalf("stream bytes after Ack all: got=%d want=0", gotB)
			}
			if drifted, err := b.reconcileBytes(ctx, true); err != nil || drifted {
				t.Fatalf("expected zero drift after recovery+Ack: drifted=%v err=%v", drifted, err)
			}
		})

		t.Run("active_sweep_post_barrier_add_no_double_count", func(t *testing.T) {
			b := newTestRedisBuffer(t, u, uniqueTestNamespace(t, "cons_active"), RedisBufferOptions{
				ClaimMinIdle:    5 * time.Second,
				PromoteInterval: 10 * time.Minute,
			})

			// Seed an in-flight baseline message so stream bytes > 0 and next Dequeue reads our partial entry.
			seedMsg := sampleTestMsg("seed_active", 350)
			if err := b.Enqueue(ctx, seedMsg); err != nil {
				t.Fatalf("Enqueue seed: %v", err)
			}
			seedMeta := readMeta(t, b, seedMsg.ID)
			gotSeed, err := b.Dequeue(ctx)
			if err != nil || gotSeed.ID != seedMsg.ID {
				t.Fatalf("Dequeue seed: msg=%+v err=%v", gotSeed, err)
			}

			// 1. Start an active byte reconciliation sweep (generation g) owned by a simulated peer and sweep seed_active.
			peerOwner := "simulated_peer_sweep_owner"
			startRes, err := reconcileBytesScript.Run(ctx, b.client,
				[]string{b.keys.meta, b.keys.bytes},
				"start", peerOwner, int64(15000),
			).Int64Slice()
			if err != nil || len(startRes) < 2 || startRes[0] != 1 || startRes[1] <= 0 {
				t.Fatalf("start active sweep: res=%v err=%v", startRes, err)
			}
			activeGen := startRes[1]
			if swept, err := reconcileBytesScript.Run(ctx, b.client,
				[]string{b.keys.meta, b.keys.bytes},
				"chunk", activeGen, peerOwner, seedMsg.ID,
			).Int64(); err != nil || swept != 1 {
				t.Fatalf("sweep seed_active in activeGen=%d: swept=%d err=%v", activeGen, swept, err)
			}

			// 2. Simulate the exact Blocker 1 enqueue failure during activeGen:
			//    HSET payloads -> XADD stream -> barrier_add (HINCRBY acc_stream +P) -> CRASH before HSET meta & incr_bytes!
			partialMsg := sampleTestMsg("msg_cons_active", 640)
			rawPartial, _ := json.Marshal(&redisContentPayload{
				ID: partialMsg.ID, From: partialMsg.From, To: partialMsg.To,
				Subject: partialMsg.Subject, Text: partialMsg.Text, EnqueuedAt: time.Now().UTC(),
			})
			partialLen := int64(len(rawPartial))
			_ = b.client.HSet(ctx, b.keys.payloads, partialMsg.ID, string(rawPartial)).Err()
			partialSid, err := b.client.XAdd(ctx, &redis.XAddArgs{
				Stream: b.keys.stream,
				Values: map[string]any{"id": partialMsg.ID},
			}).Result()
			if err != nil {
				t.Fatalf("XAdd partial: %v", err)
			}
			// Inject the exact barrier_add side effect into acc_stream for activeGen!
			if err := b.client.HIncrBy(ctx, b.keys.bytes, "acc_stream", partialLen).Err(); err != nil {
				t.Fatalf("inject barrier_add acc_stream: %v", err)
			}
			// Pre-conditions: meta missing, ordinary stream counter understated (seed only),
			// activeGen accumulator already contains seed + partialLen.
			if accPre, _ := b.client.HGet(ctx, b.keys.bytes, "acc_stream").Int64(); accPre != seedMeta.PayloadBytes+partialLen {
				t.Fatalf("pre-condition acc_stream mismatch: got=%d want=%d", accPre, seedMeta.PayloadBytes+partialLen)
			}
			if preB := getRedisBucketBytes(t, b, "stream"); preB != seedMeta.PayloadBytes {
				t.Fatalf("pre-condition stream bytes mismatch: got=%d want=%d", preB, seedMeta.PayloadBytes)
			}

			// 3. Consumer recovers through Dequeue(): must invalidate tainted activeGen, reconstruct meta
			//    WITHOUT a second barrier_add, run a clean forced sweep, and establish EXACT stream bytes!
			gotPartial, err := b.Dequeue(ctx)
			if err != nil || gotPartial.ID != partialMsg.ID || gotPartial.AckToken != partialSid || len(gotPartial.Text) != 640 {
				t.Fatalf("Dequeue partial during active sweep failed: msg=%+v err=%v", gotPartial, err)
			}
			wantStreamBytes := seedMeta.PayloadBytes + partialLen
			if gotB := getRedisBucketBytes(t, b, "stream"); gotB != wantStreamBytes {
				t.Fatalf("stream bytes BEFORE Ack mismatch (active sweep): got=%d want=%d (understated=%d, doubleCount=%d)",
					gotB, wantStreamBytes, seedMeta.PayloadBytes, seedMeta.PayloadBytes+2*partialLen)
			}

			// 4. Prove the old tainted sweep (activeGen) CANNOT advance or commit its tainted accumulator!
			if oldChunk, err := reconcileBytesScript.Run(ctx, b.client,
				[]string{b.keys.meta, b.keys.bytes},
				"chunk", activeGen, peerOwner, partialMsg.ID,
			).Int64(); err != nil || oldChunk != -1 {
				t.Fatalf("expected old tainted sweep chunk(gen=%d) to return -1 (fenced/invalidated), got %d err=%v", activeGen, oldChunk, err)
			}
			if oldFinish, err := reconcileBytesScript.Run(ctx, b.client,
				[]string{b.keys.meta, b.keys.bytes},
				"finish", activeGen, peerOwner,
			).Int64(); err != nil || oldFinish != -1 {
				t.Fatalf("expected old tainted sweep finish(gen=%d) to return -1 (fenced/invalidated), got %d err=%v", activeGen, oldFinish, err)
			}
			if gotB := getRedisBucketBytes(t, b, "stream"); gotB != wantStreamBytes {
				t.Fatalf("stream bytes altered by superseded sweep: got=%d want=%d", gotB, wantStreamBytes)
			}

			// 5. Acknowledge both entries -> exact 0 bytes and zero drift on independent sweep.
			if err := b.Ack(ctx, gotPartial.ReceiptID()); err != nil {
				t.Fatalf("Ack partial: %v", err)
			}
			if gotB := getRedisBucketBytes(t, b, "stream"); gotB != seedMeta.PayloadBytes {
				t.Fatalf("stream bytes after Ack partial: got=%d want=%d", gotB, seedMeta.PayloadBytes)
			}
			if err := b.Ack(ctx, gotSeed.ReceiptID()); err != nil {
				t.Fatalf("Ack seed: %v", err)
			}
			if gotB := getRedisBucketBytes(t, b, "stream"); gotB != 0 {
				t.Fatalf("stream bytes after Ack all: got=%d want=0", gotB)
			}
			if drifted, err := b.reconcileBytes(ctx, true); err != nil || drifted {
				t.Fatalf("expected zero drift after active-sweep recovery+Ack: drifted=%v err=%v", drifted, err)
			}
		})

		t.Run("active_sweep_xautoclaim_peer_recovery", func(t *testing.T) {
			ns := uniqueTestNamespace(t, "cons_autoclaim")
			b1 := newTestRedisBuffer(t, u, ns, RedisBufferOptions{
				ClaimMinIdle:    120 * time.Millisecond,
				PromoteInterval: 10 * time.Minute,
			})
			b2 := newTestRedisBuffer(t, u, ns, RedisBufferOptions{
				ClaimMinIdle:    120 * time.Millisecond,
				PromoteInterval: 10 * time.Minute,
			})

			// Start active sweep on shared namespace.
			peerOwner := "simulated_autoclaim_sweep_owner"
			startRes, err := reconcileBytesScript.Run(ctx, b1.client,
				[]string{b1.keys.meta, b1.keys.bytes},
				"start", peerOwner, int64(15000),
			).Int64Slice()
			if err != nil || len(startRes) < 2 || startRes[0] != 1 || startRes[1] <= 0 {
				t.Fatalf("start sweep: res=%v err=%v", startRes, err)
			}
			activeGen := startRes[1]

			// Simulate partial ready enqueue after barrier_add (no meta), already read by a crashed peer into PEL.
			pMsg := sampleTestMsg("msg_autoclaim_partial", 480)
			rawP, _ := json.Marshal(&redisContentPayload{
				ID: pMsg.ID, From: pMsg.From, To: pMsg.To,
				Subject: pMsg.Subject, Text: pMsg.Text, EnqueuedAt: time.Now().UTC(),
			})
			pLen := int64(len(rawP))
			_ = b1.client.HSet(ctx, b1.keys.payloads, pMsg.ID, string(rawP)).Err()
			pSid, err := b1.client.XAdd(ctx, &redis.XAddArgs{
				Stream: b1.keys.stream,
				Values: map[string]any{"id": pMsg.ID},
			}).Result()
			if err != nil {
				t.Fatalf("XAdd: %v", err)
			}
			_ = b1.client.HIncrBy(ctx, b1.keys.bytes, "acc_stream", pLen).Err()
			// Dead consumer claims entry in PEL via raw XREADGROUP and dies before reconstructing meta.
			if _, err := b1.client.XReadGroup(ctx, &redis.XReadGroupArgs{
				Group:    b1.group,
				Consumer: "crashed_consumer_before_meta",
				Streams:  []string{b1.keys.stream, ">"},
				Count:    1,
			}).Result(); err != nil {
				t.Fatalf("raw XReadGroup: %v", err)
			}
			// Close b1 so b1's background maintenanceLoop does not race b2 to claim the entry.
			_ = b1.Close()

			time.Sleep(180 * time.Millisecond)
			b2.runAutoClaimCycle("0-0")

			dCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			defer cancel()
			got, err := b2.Dequeue(dCtx)
			if err != nil || got.ID != pMsg.ID || got.AckToken != pSid || len(got.Text) != 480 {
				t.Fatalf("expected b2 XAUTOCLAIM recovery of partial ready enqueue, got %+v err=%v", got, err)
			}
			if gotB := getRedisBucketBytes(t, b2, "stream"); gotB != pLen {
				t.Fatalf("expected exact stream bytes=%d after XAUTOCLAIM recovery, got %d", pLen, gotB)
			}
			if oldFinish, err := reconcileBytesScript.Run(ctx, b2.client,
				[]string{b2.keys.meta, b2.keys.bytes},
				"finish", activeGen, peerOwner,
			).Int64(); err != nil || oldFinish != -1 {
				t.Fatalf("expected tainted activeGen=%d to be invalidated (-1), got %d err=%v", activeGen, oldFinish, err)
			}
			if err := b2.Ack(ctx, got.ReceiptID()); err != nil {
				t.Fatalf("Ack reclaimed partial: %v", err)
			}
			if gotB := getRedisBucketBytes(t, b2, "stream"); gotB != 0 {
				t.Fatalf("expected stream bytes=0 after Ack, got %d", gotB)
			}
		})
	})

	// ── Rev 3 Finding 2: Reachable Scheduled Enqueue Prefixes vs. Intentional Cancellation ──
	// Exact enqueueScheduledScript write order: HSET payloads -> ZADD delayed -> HSET meta -> incr_bytes.
	// Exact cancelScheduledScript write order:  HDEL payloads -> ZREM delayed -> HDEL meta -> decr_bytes.
	t.Run("partial_scheduled_enqueue_vs_intentional_cancellation", func(t *testing.T) {
		b := newTestRedisBuffer(t, u, uniqueTestNamespace(t, "sched_enq"), RedisBufferOptions{
			ClaimMinIdle:    100 * time.Millisecond,
			PromoteInterval: 10 * time.Minute,
		})

		// Reachable Prefix 1 (after HSET payloads, BEFORE ZADD delayed): Enqueue() returned an error
		// (message was NOT accepted). Reconcile cleans up the uncommitted orphan payload.
		_ = b.client.HSet(ctx, b.keys.payloads, "msg_sched_uncommitted_payload_only",
			`{"id":"msg_sched_uncommitted_payload_only","from":"a@example.com","to":["b@example.com"],"subject":"Uncommitted","text":"never-accepted"}`).Err()

		// Reachable Prefix 2 (after HSET payloads + ZADD delayed, BEFORE HSET meta):
		// Reconcile MUST reconstruct meta with exact ZSCORE dueMs, repair bytes, and deliver when due!
		dueP2 := time.Now().UTC().Add(150 * time.Millisecond)
		dueP2Ms := dueP2.UnixMilli()
		contentP2 := `{"id":"msg_sched_prefix2_pre_meta","from":"a@example.com","to":["b@example.com"],"subject":"Prefix2","text":"recover-prefix2"}`
		_ = b.client.HSet(ctx, b.keys.payloads, "msg_sched_prefix2_pre_meta", contentP2).Err()
		_ = b.client.ZAdd(ctx, b.keys.delayed, redis.Z{Score: float64(dueP2Ms), Member: "msg_sched_prefix2_pre_meta"}).Err()

		// Reachable Prefix 3 (after HSET payloads + ZADD delayed + HSET meta, BEFORE incr_bytes):
		// bytes["scheduled"] is understated; Reconcile repairs bytes and retry returns ErrDuplicateID.
		dueP3 := time.Now().UTC().Add(time.Hour)
		msgP3 := sampleTestMsg("msg_sched_prefix3_pre_bytes", 240)
		msgP3.SendAt = dueP3
		if err := b.Enqueue(ctx, msgP3); err != nil {
			t.Fatalf("Enqueue msgP3: %v", err)
		}
		mP3 := readMeta(t, b, msgP3.ID)
		_ = b.client.HSet(ctx, b.keys.bytes, "scheduled", "0").Err()

		// Defensive ZSET-loss recovery (explicitly NOT a write-order prefix of current enqueueScheduledScript,
		// but guards against external ZSET loss / older-writer states without resurrecting cancelled entries).
		dueDef := time.Now().UTC().Add(2 * time.Hour).UnixMilli()
		contentDef := `{"id":"msg_sched_defensive_zset_loss","from":"a@example.com","to":["b@example.com"],"subject":"Def","text":"zset-restored"}`
		_ = b.client.HSet(ctx, b.keys.payloads, "msg_sched_defensive_zset_loss", contentDef).Err()
		metaDef, _ := json.Marshal(&redisMessageMeta{
			PayloadBytes: int64(len(contentDef)),
			Bucket:       "scheduled",
			SendAtMs:     dueDef,
			CreatedAtMs:  time.Now().Add(-2 * time.Hour).UnixMilli(),
		})
		_ = b.client.HSet(ctx, b.keys.meta, "msg_sched_defensive_zset_loss", string(metaDef)).Err()

		// Cancel Prefix 1 (after HDEL payloads, BEFORE ZREM delayed + HDEL meta): MUST delete, NEVER resurrect!
		metaCancelled1, _ := json.Marshal(&redisMessageMeta{
			PayloadBytes: 400,
			Bucket:       "scheduled",
			SendAtMs:     dueDef,
			CreatedAtMs:  time.Now().UTC().UnixMilli(),
		})
		_ = b.client.HSet(ctx, b.keys.meta, "msg_cancelled_pre_zrem", string(metaCancelled1)).Err()
		_ = b.client.ZAdd(ctx, b.keys.delayed, redis.Z{Score: float64(dueDef), Member: "msg_cancelled_pre_zrem"}).Err()

		// Cancel Prefix 2 (after HDEL payloads + ZREM delayed, BEFORE HDEL meta): MUST delete, NEVER resurrect!
		metaCancelled2, _ := json.Marshal(&redisMessageMeta{
			PayloadBytes: 500,
			Bucket:       "scheduled",
			SendAtMs:     dueDef,
			CreatedAtMs:  time.Now().UTC().UnixMilli(),
		})
		_ = b.client.HSet(ctx, b.keys.meta, "msg_cancelled_post_zrem", string(metaCancelled2)).Err()

		// Normal cancelScheduledScript execution must remain permanently deleted.
		normalCancel := sampleTestMsg("msg_cancelled_normal", 200)
		normalCancel.SendAt = time.Now().UTC().Add(time.Hour)
		if err := b.Enqueue(ctx, normalCancel); err != nil {
			t.Fatalf("Enqueue normalCancel: %v", err)
		}
		if err := b.Ack(ctx, normalCancel.ID); err != nil {
			t.Fatalf("Cancel normalCancel: %v", err)
		}

		repaired, err := b.Reconcile(ctx)
		if err != nil {
			t.Fatalf("Reconcile: %v", err)
		}
		for wantKey, wantCount := range map[string]int{
			"orphan_payload_deleted":             1,
			"partial_enqueue_repaired":           1,
			"partial_scheduled_enqueue_repaired": 1,
			"orphan_meta_deleted":                1,
			"missing_payload_repaired":           1,
			"bytes_reconciled":                   1,
		} {
			if repaired[wantKey] != wantCount {
				t.Fatalf("expected %s=%d, got %+v", wantKey, wantCount, repaired)
			}
		}

		// Prefix 2 reconstructed meta with exact dueP2Ms & payload bytes!
		mP2 := readMeta(t, b, "msg_sched_prefix2_pre_meta")
		if mP2.Bucket != "scheduled" || mP2.SendAtMs != dueP2Ms || mP2.PayloadBytes != int64(len(contentP2)) {
			t.Fatalf("unexpected reconstructed Prefix 2 meta: %+v", mP2)
		}
		// Prefix 3 duplicate retry MUST return ErrDuplicateID!
		if err := b.Enqueue(ctx, msgP3); !errors.Is(err, ErrDuplicateID) {
			t.Fatalf("expected Prefix 3 retry to return ErrDuplicateID, got %v", err)
		}
		// Defensive ZSET-loss restored!
		if scDef, err := b.client.ZScore(ctx, b.keys.delayed, "msg_sched_defensive_zset_loss").Result(); err != nil || int64(scDef) != dueDef {
			t.Fatalf("expected defensive ZSET restore with score=%d, got %v err=%v", dueDef, scDef, err)
		}
		// Cancelled entries & uncommitted payload MUST NOT exist!
		for _, gone := range []string{"msg_sched_uncommitted_payload_only", "msg_cancelled_pre_zrem", "msg_cancelled_post_zrem", "msg_cancelled_normal"} {
			if _, zErr := b.client.ZScore(ctx, b.keys.delayed, gone).Result(); !errors.Is(zErr, redis.Nil) {
				t.Fatalf("deleted/uncommitted message %s found in delayed ZSET!", gone)
			}
			if ex, _ := b.client.HExists(ctx, b.keys.meta, gone).Result(); ex {
				t.Fatalf("deleted/uncommitted message %s still present in meta", gone)
			}
			if ex, _ := b.client.HExists(ctx, b.keys.payloads, gone).Result(); ex {
				t.Fatalf("deleted/uncommitted message %s still present in payloads", gone)
			}
		}
		wantSchedBytes := int64(len(contentP2)) + mP3.PayloadBytes + int64(len(contentDef))
		if got := getRedisBucketBytes(t, b, "scheduled"); got != wantSchedBytes {
			t.Fatalf("expected exact scheduled bytes=%d, got %d", wantSchedBytes, got)
		}

		// Wait for Prefix 2 to become due, promote, and verify intact delivery!
		time.Sleep(200 * time.Millisecond)
		res, err := promoteDueScript.Run(ctx, b.client,
			[]string{b.keys.stream, b.keys.delayed, b.keys.meta, b.keys.bytes},
			time.Now().UTC().UnixMilli(), b.readyCapacity, b.maxStreamBytes, b.promoteBatchSize,
		).Int64Slice()
		if err != nil || len(res) < 1 || res[0] != 1 {
			t.Fatalf("expected Prefix 2 scheduled message to promote: res=%v err=%v", res, err)
		}
		deliveredP2, err := b.Dequeue(ctx)
		if err != nil || deliveredP2.ID != "msg_sched_prefix2_pre_meta" || deliveredP2.Text != "recover-prefix2" {
			t.Fatalf("expected Prefix 2 recovered message, got %+v err=%v", deliveredP2, err)
		}
		_ = b.Ack(ctx, deliveredP2.ReceiptID())
	})

	// ── Rev 2 Review Finding 2: Independently Verifiable & Strictly Idempotent Byte Accounting ──
	t.Run("byte_accounting_self_repair_admission_and_idempotency", func(t *testing.T) {
		// Case 2A: Ready enqueue completed payload+stream+meta (bucket="stream") but crashed BEFORE incr_bytes.
		// Reconcile MUST repair understated bytes so admission control enforces MaxBufferBytes accurately!
		b := newTestRedisBuffer(t, u, uniqueTestNamespace(t, "bytes_idem"), RedisBufferOptions{
			MaxMessageSize:    1024,
			MaxBufferBytes:    1200,
			MaxScheduledBytes: 1200,
			MaxDLQBytes:       1200,
			ClaimMinIdle:      100 * time.Millisecond,
			PromoteInterval:   10 * time.Minute,
		})
		if err := b.Enqueue(ctx, sampleTestMsg("msg_understated", 700)); err != nil {
			t.Fatalf("Enqueue msg_understated: %v", err)
		}
		m1 := readMeta(t, b, "msg_understated")
		// Simulate crash right before incr_bytes in enqueueReadyScript: bucket=="stream" already, bytes["stream"]==0!
		_ = b.client.HSet(ctx, b.keys.bytes, "stream", "0").Err()

		repaired, err := b.Reconcile(ctx)
		if err != nil {
			t.Fatalf("Reconcile 2A: %v", err)
		}
		if repaired["bytes_reconciled"] != 1 {
			t.Fatalf("expected bytes_reconciled=1 for understated ready enqueue, got %+v", repaired)
		}
		if got := getRedisBucketBytes(t, b, "stream"); got != m1.PayloadBytes {
			t.Fatalf("expected stream bytes=%d after 2A repair, got %d", m1.PayloadBytes, got)
		}
		// Admission check MUST now reject a second 700B message (m1.PayloadBytes + ~850 > 1200)!
		if err := b.Enqueue(ctx, sampleTestMsg("msg_over_cap", 700)); !errors.Is(err, ErrBufferFull) {
			t.Fatalf("expected ErrBufferFull after byte counter repair, got %v", err)
		}

		// Case 2B: Simulate post-move_bytes / pre-final-meta failure (bytes ALREADY moved stream->dlq,
		// while meta still says bucket="stream" and dlq entry exists), PLUS crafted last_error containing
		// fake JSON bucket/payload_bytes substrings. Run Reconcile 5x and prove ZERO double-counting!
		got, err := b.Dequeue(ctx)
		if err != nil {
			t.Fatalf("Dequeue: %v", err)
		}
		mCur := readMeta(t, b, got.ID)
		mCur.LastError = `550 fake "bucket":"scheduled","payload_bytes":99999999 injected`
		rawCrafted, _ := json.Marshal(&mCur)
		_ = b.client.HSet(ctx, b.keys.meta, got.ID, string(rawCrafted)).Err()
		// Add DLQ entry AND pre-move bytes stream->dlq (simulating move_bytes succeeded before meta updated).
		_, _ = b.client.XAdd(ctx, &redis.XAddArgs{
			Stream: b.keys.dlq,
			Values: map[string]any{"id": got.ID, "reason": "permanent_smtp_error", "error": mCur.LastError, "failed_at": fmt.Sprintf("%d", time.Now().UTC().UnixMilli())},
		}).Result()
		_ = b.client.HSet(ctx, b.keys.bytes, "stream", "0", "dlq", fmt.Sprintf("%d", mCur.PayloadBytes)).Err()

		for run := 1; run <= 5; run++ {
			rep, rErr := b.Reconcile(ctx)
			if rErr != nil {
				t.Fatalf("Reconcile run %d: %v", run, rErr)
			}
			if run == 1 && rep["partial_dlq_repaired"] != 1 {
				t.Fatalf("run 1: expected partial_dlq_repaired=1, got %+v", rep)
			}
			if run > 1 && len(rep) != 0 {
				t.Fatalf("run %d: expected strictly idempotent Reconcile (no-op), got %+v", run, rep)
			}
			if sB := getRedisBucketBytes(t, b, "stream"); sB != 0 {
				t.Fatalf("run %d: expected stream bytes=0, got %d", run, sB)
			}
			if scB := getRedisBucketBytes(t, b, "scheduled"); scB != 0 {
				t.Fatalf("run %d: expected scheduled bytes=0 (crafted last_error must not fool parser), got %d", run, scB)
			}
			if dB := getRedisBucketBytes(t, b, "dlq"); dB != mCur.PayloadBytes {
				t.Fatalf("run %d: expected exact dlq bytes=%d (no double-transfer!), got %d", run, mCur.PayloadBytes, dB)
			}
		}
	})

	// ── Rev 2 Review Finding 3: Partial Nack Retry (Post-XACK, Pre-XDEL) Classification ──
	t.Run("partial_nack_retry_post_xack_pre_xdel_preserves_delay", func(t *testing.T) {
		b := newTestRedisBuffer(t, u, uniqueTestNamespace(t, "retry_post_xack"), RedisBufferOptions{
			ClaimMinIdle:    2 * time.Second,
			PromoteInterval: 10 * time.Minute,
		})

		// Case 3A: nackRetryScript executed ZADD delayed + XACK, then crashed BEFORE XDEL stream + HSET meta!
		// State: inStream=true, inPEL=false, inDelayed=true, meta.bucket="stream".
		// Reconciler MUST classify as partial_retry_repaired (NOT promote!), preserve retry delay, and delete stream entry.
		if err := b.Enqueue(ctx, sampleTestMsg("msg_retry_post_xack", 512)); err != nil {
			t.Fatalf("Enqueue: %v", err)
		}
		got, err := b.Dequeue(ctx)
		if err != nil {
			t.Fatalf("Dequeue: %v", err)
		}
		mOrig := readMeta(t, b, got.ID)
		retryAtMs := time.Now().UTC().Add(10 * time.Minute).UnixMilli()

		_ = b.client.ZAdd(ctx, b.keys.delayed, redis.Z{Score: float64(retryAtMs), Member: got.ID}).Err()
		_ = b.client.XAck(ctx, b.keys.stream, b.group, got.AckToken).Err()
		// Sanity check precondition: stream entry still exists, PEL is empty (inPEL == false!), meta still says "stream".
		if pend, _ := b.client.XPending(ctx, b.keys.stream, b.group).Result(); pend.Count != 0 {
			t.Fatalf("expected PEL=0 after XACK, got %d", pend.Count)
		}
		if xlen, _ := b.client.XLen(ctx, b.keys.stream).Result(); xlen != 1 {
			t.Fatalf("expected stream XLEN=1 before XDEL, got %d", xlen)
		}

		repaired, err := b.Reconcile(ctx)
		if err != nil {
			t.Fatalf("Reconcile 3A: %v", err)
		}
		if repaired["partial_retry_repaired"] != 1 || repaired["partial_promote_repaired"] != 0 {
			t.Fatalf("post-XACK partial retry misclassified! got %+v", repaired)
		}
		if xlen, _ := b.client.XLen(ctx, b.keys.stream).Result(); xlen != 0 {
			t.Fatalf("expected old stream entry deleted (not redelivered), got XLEN=%d", xlen)
		}
		sc, err := b.client.ZScore(ctx, b.keys.delayed, got.ID).Result()
		if err != nil || int64(sc) != retryAtMs {
			t.Fatalf("expected retry delay preserved in delayed ZSET (%d), got %v err=%v", retryAtMs, sc, err)
		}
		afterMeta := readMeta(t, b, got.ID)
		if afterMeta.Bucket != "scheduled" || afterMeta.StreamID != "" || afterMeta.SendAtMs != retryAtMs {
			t.Fatalf("unexpected meta after post-XACK retry repair: %+v", afterMeta)
		}
		if getRedisBucketBytes(t, b, "stream") != 0 || getRedisBucketBytes(t, b, "scheduled") != mOrig.PayloadBytes {
			t.Fatalf("unexpected bytes after post-XACK retry repair: stream=%d sched=%d",
				getRedisBucketBytes(t, b, "stream"), getRedisBucketBytes(t, b, "scheduled"))
		}
		// Prove message is NOT immediately redeliverable!
		shortCtx, cancel := context.WithTimeout(ctx, 150*time.Millisecond)
		defer cancel()
		if mImm, dErr := b.Dequeue(shortCtx); mImm != nil || !errors.Is(dErr, context.DeadlineExceeded) {
			t.Fatalf("post-XACK retry message must NOT be immediately redelivered! got msg=%+v err=%v", mImm, dErr)
		}

		// Case 3B: nackRetryScript executed ZADD delayed + XACK + XDEL stream, crashed BEFORE HSET meta!
		// State: inStream=false, inDelayed=true, meta.bucket="stream".
		if err := b.Enqueue(ctx, sampleTestMsg("msg_retry_post_xdel", 400)); err != nil {
			t.Fatalf("Enqueue 3B: %v", err)
		}
		gotB, err := b.Dequeue(ctx)
		if err != nil {
			t.Fatalf("Dequeue 3B: %v", err)
		}
		mBOrig := readMeta(t, b, gotB.ID)
		retryBMs := time.Now().UTC().Add(15 * time.Minute).UnixMilli()
		_ = b.client.ZAdd(ctx, b.keys.delayed, redis.Z{Score: float64(retryBMs), Member: gotB.ID}).Err()
		_ = b.client.XAck(ctx, b.keys.stream, b.group, gotB.AckToken).Err()
		_ = b.client.XDel(ctx, b.keys.stream, gotB.AckToken).Err()

		repB, err := b.Reconcile(ctx)
		if err != nil {
			t.Fatalf("Reconcile 3B: %v", err)
		}
		if repB["partial_retry_repaired"] != 1 {
			t.Fatalf("expected partial_retry_repaired=1 for post-XDEL retry, got %+v", repB)
		}
		afterMetaB := readMeta(t, b, gotB.ID)
		if afterMetaB.Bucket != "scheduled" || afterMetaB.StreamID != "" || afterMetaB.SendAtMs != retryBMs {
			t.Fatalf("unexpected meta after post-XDEL retry repair: %+v", afterMetaB)
		}
		if getRedisBucketBytes(t, b, "stream") != 0 || getRedisBucketBytes(t, b, "scheduled") != mOrig.PayloadBytes+mBOrig.PayloadBytes {
			t.Fatalf("unexpected bytes after 3B repair: stream=%d sched=%d",
				getRedisBucketBytes(t, b, "stream"), getRedisBucketBytes(t, b, "scheduled"))
		}
	})
}

// faultyTCPProxy is a race-free TCP fault-injection proxy placed between one RedisBuffer
// consumer and a real Redis 7 instance to simulate real partitions and half-open ambiguous commits.
type faultyTCPProxy struct {
	target        string
	ln            net.Listener
	cut           atomic.Bool
	dropReplyOnce atomic.Bool

	mu     sync.Mutex
	conns  map[net.Conn]struct{}
	closed bool
	wg     sync.WaitGroup
}

func newFaultyTCPProxy(t *testing.T, redisURL string) (*faultyTCPProxy, string) {
	t.Helper()
	parsed, err := url.Parse(redisURL)
	if err != nil {
		t.Fatalf("parse redisURL: %v", err)
	}
	target := parsed.Host
	if !strings.Contains(target, ":") {
		target += ":6379"
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("proxy listen: %v", err)
	}
	p := &faultyTCPProxy{
		target: target,
		ln:     ln,
		conns:  make(map[net.Conn]struct{}),
	}
	p.wg.Add(1)
	go p.acceptLoop()
	t.Cleanup(p.Close)

	proxyURL := *parsed
	proxyURL.Host = ln.Addr().String()
	return p, proxyURL.String()
}

func (p *faultyTCPProxy) acceptLoop() {
	defer p.wg.Done()
	for {
		c, err := p.ln.Accept()
		if err != nil {
			return
		}
		if p.cut.Load() {
			_ = c.Close()
			continue
		}
		up, err := net.DialTimeout("tcp", p.target, 2*time.Second)
		if err != nil {
			_ = c.Close()
			continue
		}
		p.mu.Lock()
		if p.closed || p.cut.Load() {
			p.mu.Unlock()
			_ = c.Close()
			_ = up.Close()
			continue
		}
		p.conns[c] = struct{}{}
		p.conns[up] = struct{}{}
		p.mu.Unlock()

		p.wg.Add(2)
		go func() {
			defer p.wg.Done()
			_, _ = io.Copy(up, c)
			_ = up.Close()
			_ = c.Close()
			p.untrack(c, up)
		}()
		go func() {
			defer p.wg.Done()
			buf := make([]byte, 32*1024)
			for {
				n, rErr := up.Read(buf)
				if n > 0 {
					if p.dropReplyOnce.CompareAndSwap(true, false) {
						// Redis already executed the command and produced a reply;
						// sever connection AND cut proxy before client receives it.
						p.Cut()
						return
					}
					if _, wErr := c.Write(buf[:n]); wErr != nil {
						break
					}
				}
				if rErr != nil {
					break
				}
			}
			_ = c.Close()
			_ = up.Close()
			p.untrack(c, up)
		}()
	}
}

func (p *faultyTCPProxy) untrack(c1, c2 net.Conn) {
	p.mu.Lock()
	delete(p.conns, c1)
	delete(p.conns, c2)
	p.mu.Unlock()
}

func (p *faultyTCPProxy) Cut() {
	p.cut.Store(true)
	p.mu.Lock()
	for c := range p.conns {
		_ = c.Close()
		delete(p.conns, c)
	}
	p.mu.Unlock()
}

func (p *faultyTCPProxy) Restore() {
	p.cut.Store(false)
}

func (p *faultyTCPProxy) ArmDropReplyOnce() {
	p.dropReplyOnce.Store(true)
}

func (p *faultyTCPProxy) Close() {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.closed = true
	p.mu.Unlock()
	p.Cut()
	_ = p.ln.Close()
	p.wg.Wait()
}

// TestRedisBuffer_AckNackTransientFailureRecovery_RT05e verifies that failed Ack and Nack
// operations NEVER stay protected by an ACTIVE_IN_FLIGHT heartbeat, complete idempotently on
// quick reconnect without duplicates, and allow peer consumer XAUTOCLAIM recovery under partition.
func TestRedisBuffer_AckNackTransientFailureRecovery_RT05e(t *testing.T) {
	u := requireTestRedisURL(t)
	ctx := context.Background()

	t.Run("failed_nack_stops_heartbeat_and_peer_recovers", func(t *testing.T) {
		proxy, proxyURL := newFaultyTCPProxy(t, u)
		ns := uniqueTestNamespace(t, "acknack_nack")

		cA := newTestRedisBuffer(t, proxyURL, ns, RedisBufferOptions{
			ClaimMinIdle:         180 * time.Millisecond,
			PromoteInterval:      10 * time.Minute,
			ParkedReattemptIntvl: 60 * time.Millisecond,
		})
		cB := newTestRedisBuffer(t, u, ns, RedisBufferOptions{
			ClaimMinIdle:         180 * time.Millisecond,
			PromoteInterval:      10 * time.Minute,
			ParkedReattemptIntvl: 60 * time.Millisecond,
		})

		if err := cB.Enqueue(ctx, sampleTestMsg("msg_nack_fail", 256)); err != nil {
			t.Fatalf("Enqueue: %v", err)
		}
		mA, err := cA.Dequeue(ctx)
		if err != nil {
			t.Fatalf("cA Dequeue: %v", err)
		}

		// Sever cA's connection to Redis and trigger failed Nack.
		proxy.Cut()
		if err := cA.Nack(ctx, mA.ReceiptID(), errors.New("451 smtp temp")); err == nil {
			t.Fatalf("expected cA Nack to fail while proxy is cut")
		}
		// Heartbeat MUST stop immediately!
		if active := cA.snapshotActiveStreamIDs(); len(active) != 0 {
			t.Fatalf("failed Nack must stop ACTIVE_IN_FLIGHT heartbeat immediately, got %v", active)
		}

		// Peer cB MUST reclaim msg_nack_fail after ClaimMinIdle and deliver+Ack cleanly.
		dCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		var mB *Message
		for {
			m, dErr := cB.Dequeue(dCtx)
			if errors.Is(dErr, ErrTimeout) {
				continue
			}
			if dErr != nil {
				t.Fatalf("peer cB failed to recover msg after cA Nack failure: %v", dErr)
			}
			mB = m
			break
		}
		if mB.ID != "msg_nack_fail" {
			t.Fatalf("unexpected reclaimed message: %s", mB.ID)
		}
		if err := cB.Ack(ctx, mB.ReceiptID()); err != nil {
			t.Fatalf("cB Ack: %v", err)
		}

		// Restore cA connectivity -> pending Nack retry receives ErrLeaseLost and clears local map.
		proxy.Restore()
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if len(cA.snapshotNonActiveLeases()) == 0 {
				break
			}
			time.Sleep(25 * time.Millisecond)
		}
		if rem := cA.snapshotNonActiveLeases(); len(rem) != 0 {
			t.Fatalf("expected cA pending Nack lease to clear after peer completion, got %d", len(rem))
		}
		if xlen, _ := cB.client.XLen(ctx, cB.keys.stream).Result(); xlen != 0 {
			t.Fatalf("expected stream XLEN=0, got %d", xlen)
		}
		if getRedisBucketBytes(t, cB, "stream") != 0 {
			t.Fatalf("expected stream bytes=0")
		}
	})

	t.Run("failed_ack_brief_blip_retries_idempotently_zero_duplicate", func(t *testing.T) {
		proxy, proxyURL := newFaultyTCPProxy(t, u)
		ns := uniqueTestNamespace(t, "acknack_blip")

		cA := newTestRedisBuffer(t, proxyURL, ns, RedisBufferOptions{
			ClaimMinIdle:         2 * time.Second,
			PromoteInterval:      10 * time.Minute,
			ParkedReattemptIntvl: 60 * time.Millisecond,
		})
		if err := cA.Enqueue(ctx, sampleTestMsg("msg_ack_blip", 256)); err != nil {
			t.Fatalf("Enqueue: %v", err)
		}
		mA, err := cA.Dequeue(ctx)
		if err != nil {
			t.Fatalf("Dequeue: %v", err)
		}

		// Cut Redis briefly right when Ack fires.
		proxy.Cut()
		if err := cA.Ack(ctx, mA.ReceiptID()); err == nil {
			t.Fatalf("expected Ack to fail during TCP cut")
		}
		if active := cA.snapshotActiveStreamIDs(); len(active) != 0 {
			t.Fatalf("failed Ack must NOT remain in ACTIVE_IN_FLIGHT heartbeats, got %v", active)
		}

		// Restore quickly (well before ClaimMinIdle=2s) -> pending Ack loop completes Ack cleanly.
		time.Sleep(80 * time.Millisecond)
		proxy.Restore()

		inspector, _, _ := buildRedisClient(u, false)
		defer inspector.Close()
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			xlen, _ := inspector.XLen(ctx, cA.keys.stream).Result()
			if xlen == 0 && len(cA.snapshotNonActiveLeases()) == 0 {
				break
			}
			time.Sleep(25 * time.Millisecond)
		}
		if xlen, _ := inspector.XLen(ctx, cA.keys.stream).Result(); xlen != 0 {
			t.Fatalf("expected pending Ack retry to remove stream entry, got XLEN=%d", xlen)
		}
		if bStr, _ := inspector.HGet(ctx, cA.keys.bytes, "stream").Result(); bStr != "0" {
			t.Fatalf("expected stream bytes=0 after pending Ack completion, got %q", bStr)
		}
	})

	t.Run("failed_ack_prolonged_partition_peer_recovers_no_wedge", func(t *testing.T) {
		proxy, proxyURL := newFaultyTCPProxy(t, u)
		ns := uniqueTestNamespace(t, "acknack_part")

		cA := newTestRedisBuffer(t, proxyURL, ns, RedisBufferOptions{
			ClaimMinIdle:         180 * time.Millisecond,
			PromoteInterval:      10 * time.Minute,
			ParkedReattemptIntvl: 60 * time.Millisecond,
		})
		cB := newTestRedisBuffer(t, u, ns, RedisBufferOptions{
			ClaimMinIdle:         180 * time.Millisecond,
			PromoteInterval:      10 * time.Minute,
			ParkedReattemptIntvl: 60 * time.Millisecond,
		})

		_ = cB.Enqueue(ctx, sampleTestMsg("msg_ack_part", 200))
		mA, err := cA.Dequeue(ctx)
		if err != nil {
			t.Fatalf("cA Dequeue: %v", err)
		}

		// Permanent partition for cA during Ack.
		proxy.Cut()
		if err := cA.Ack(ctx, mA.ReceiptID()); err == nil {
			t.Fatalf("expected cA Ack to fail under partition")
		}
		if active := cA.snapshotActiveStreamIDs(); len(active) != 0 {
			t.Fatalf("expected 0 active heartbeats after failed Ack")
		}

		// Peer cB MUST recover after ClaimMinIdle (no permanently wedged PEL entry).
		dCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		for {
			m, dErr := cB.Dequeue(dCtx)
			if errors.Is(dErr, ErrTimeout) {
				continue
			}
			if dErr != nil {
				t.Fatalf("peer cB failed to recover after prolonged Ack partition: %v", dErr)
			}
			if err := cB.Ack(ctx, m.ReceiptID()); err != nil {
				t.Fatalf("cB Ack: %v", err)
			}
			break
		}
		if xlen, _ := cB.client.XLen(ctx, cB.keys.stream).Result(); xlen != 0 {
			t.Fatalf("expected stream XLEN=0 after peer recovery, got %d", xlen)
		}
	})

	t.Run("ambiguous_half_open_ack_commit_completes_idempotently", func(t *testing.T) {
		proxy, proxyURL := newFaultyTCPProxy(t, u)
		ns := uniqueTestNamespace(t, "acknack_ambig")

		cA := newTestRedisBuffer(t, proxyURL, ns, RedisBufferOptions{
			ClaimMinIdle:         2 * time.Second,
			PromoteInterval:      10 * time.Minute,
			ParkedReattemptIntvl: 60 * time.Millisecond,
		})
		_ = cA.Enqueue(ctx, sampleTestMsg("msg_ack_ambig", 256))
		mA, err := cA.Dequeue(ctx)
		if err != nil {
			t.Fatalf("Dequeue: %v", err)
		}

		// Forward Ack to Redis so Redis commits XACK+XDEL, then drop reply before client sees it.
		proxy.ArmDropReplyOnce()
		if err := cA.Ack(ctx, mA.ReceiptID()); err == nil {
			t.Fatalf("expected Ack to return transport error on dropped reply")
		}

		inspector, _, _ := buildRedisClient(u, false)
		defer inspector.Close()
		if xlen, _ := inspector.XLen(ctx, cA.keys.stream).Result(); xlen != 0 {
			t.Fatalf("expected Redis server to have already committed Ack (XLEN=0), got %d", xlen)
		}

		// Restore proxy -> pending Ack retry receives 0 (already completed) and clears local state.
		proxy.Restore()
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if len(cA.snapshotNonActiveLeases()) == 0 {
				break
			}
			time.Sleep(25 * time.Millisecond)
		}
		if rem := cA.snapshotNonActiveLeases(); len(rem) != 0 {
			t.Fatalf("expected ambiguous committed Ack lease to clear cleanly, got %d", len(rem))
		}
	})
}

func readPrometheusCounter(t *testing.T, metricName string) float64 {
	t.Helper()
	mfs, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatalf("prometheus Gather: %v", err)
	}
	for _, mf := range mfs {
		if mf.GetName() == metricName {
			var sum float64
			for _, m := range mf.GetMetric() {
				if c := m.GetCounter(); c != nil {
					sum += c.GetValue()
				}
			}
			return sum
		}
	}
	return 0
}

// TestRedisBuffer_StartupAndPeriodicReconcileFailureHandling_RT05f verifies that startup
// reconciliation fails closed when Redis state/types are broken, and periodic reconciliation
// failures increment relay_redis_reconcile_errors_total visibly.
func TestRedisBuffer_StartupAndPeriodicReconcileFailureHandling_RT05f(t *testing.T) {
	u := requireTestRedisURL(t)
	ctx := context.Background()

	// 1. Startup fail-closed when {tag}:dlq has WRONGTYPE.
	nsBadDLQ := uniqueTestNamespace(t, "start_baddlq")
	ksBadDLQ, _ := deriveRedisKeySet(nsBadDLQ)
	rawClient, _, err := buildRedisClient(u, false)
	if err != nil {
		t.Fatalf("buildRedisClient: %v", err)
	}
	defer rawClient.Close()
	cleanupRedisKeySet(t, rawClient, ksBadDLQ)
	if err := rawClient.Set(ctx, ksBadDLQ.dlq, "corrupted_string_type", 0).Err(); err != nil {
		t.Fatalf("inject bad dlq type: %v", err)
	}
	beforeErrs := readPrometheusCounter(t, "relay_redis_reconcile_errors_total")
	if _, err := NewRedisBufferWithOptions(u, nsBadDLQ, "g", RedisBufferOptions{}); err == nil || !strings.Contains(err.Error(), "startup reconciliation failed") {
		t.Fatalf("expected fail-closed startup reconciliation error, got %v", err)
	}
	if afterErrs := readPrometheusCounter(t, "relay_redis_reconcile_errors_total"); afterErrs <= beforeErrs {
		t.Fatalf("expected relay_redis_reconcile_errors_total to increment on startup failure (%v -> %v)", beforeErrs, afterErrs)
	}

	// 2. Startup fail-closed when {tag}:bytes has WRONGTYPE.
	nsBadBytes := uniqueTestNamespace(t, "start_badbytes")
	ksBadBytes, _ := deriveRedisKeySet(nsBadBytes)
	cleanupRedisKeySet(t, rawClient, ksBadBytes)
	_ = rawClient.Set(ctx, ksBadBytes.bytes, "not_a_hash", 0).Err()
	if _, err := NewRedisBufferWithOptions(u, nsBadBytes, "g", RedisBufferOptions{}); err == nil {
		t.Fatalf("expected fail-closed startup error on WRONGTYPE {tag}:bytes")
	}

	// 3. Periodic reconciliation failure increments relay_redis_reconcile_errors_total.
	nsPeriodic := uniqueTestNamespace(t, "periodic_err")
	b := newTestRedisBuffer(t, u, nsPeriodic, RedisBufferOptions{
		ClaimMinIdle:      200 * time.Millisecond,
		PromoteInterval:   10 * time.Minute,
		ReconcileInterval: 60 * time.Millisecond,
	})
	baseMetric := readPrometheusCounter(t, "relay_redis_reconcile_errors_total")
	// Inject WRONGTYPE on {tag}:dlq after startup -> next periodic tick MUST fail and increment counter.
	_ = b.client.Del(ctx, b.keys.dlq).Err()
	if err := b.client.Set(ctx, b.keys.dlq, "corrupted_periodic", 0).Err(); err != nil {
		t.Fatalf("inject periodic bad dlq: %v", err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if readPrometheusCounter(t, "relay_redis_reconcile_errors_total") > baseMetric {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if got := readPrometheusCounter(t, "relay_redis_reconcile_errors_total"); got <= baseMetric {
		t.Fatalf("expected periodic reconciliation failure to increment relay_redis_reconcile_errors_total (%v -> %v)", baseMetric, got)
	}
}

// TestRedisBuffer_ClusterPrimaryFailover_RT04b verifies coordinated primary-to-replica
// failover (CLUSTER FAILOVER) on a 6-node (3 primary + 3 replica) Redis 7 Cluster:
// in-flight PEL ack, delayed promotion, and new enqueue/dequeue/ack all continue cleanly
// on the newly promoted primary after MOVED slot rerouting.
func TestRedisBuffer_ClusterPrimaryFailover_RT04b(t *testing.T) {
	if os.Getenv("TEST_REDIS_CLUSTER_FAILOVER") != "1" {
		t.Skip("skipping live 6-node Redis 7 Cluster failover test (set TEST_REDIS_CLUSTER_FAILOVER=1)")
	}
	clusterURLs := requireTestRedisClusterURL(t)
	ctx := context.Background()
	ns := uniqueTestNamespace(t, "cluster_failover_rt04b")

	b := newTestRedisBuffer(t, clusterURLs, ns, RedisBufferOptions{
		ClusterMode:       true,
		MaxAttempts:       2,
		ClaimMinIdle:      200 * time.Millisecond,
		PromoteInterval:   50 * time.Millisecond,
		MaxMessageSize:    1024 * 1024,
		MaxBufferBytes:    32 * 1024 * 1024,
		MaxScheduledBytes: 32 * 1024 * 1024,
		MaxDLQBytes:       16 * 1024 * 1024,
	})

	// Enqueue one ready message (held in PEL during failover) and one scheduled message.
	if err := b.Enqueue(ctx, sampleTestMsg("fo_inflight_1", 512)); err != nil {
		t.Fatalf("Enqueue fo_inflight_1: %v", err)
	}
	mInFlight, err := b.Dequeue(ctx)
	if err != nil {
		t.Fatalf("Dequeue fo_inflight_1: %v", err)
	}
	sched := sampleTestMsg("fo_sched_2", 512)
	sched.SendAt = time.Now().UTC().Add(250 * time.Millisecond)
	if err := b.Enqueue(ctx, sched); err != nil {
		t.Fatalf("Enqueue fo_sched_2: %v", err)
	}

	// Discover current primary and replica owning b.keys.slot via CLUSTER SLOTS.
	clusterClient, ok := b.client.(*redis.ClusterClient)
	if !ok {
		t.Fatalf("expected *redis.ClusterClient")
	}
	findSlotOwner := func() (primaryAddr, replicaAddr string) {
		slots, err := clusterClient.ClusterSlots(ctx).Result()
		if err != nil {
			t.Fatalf("ClusterSlots: %v", err)
		}
		slot := int(b.keys.slot)
		for _, s := range slots {
			if slot >= s.Start && slot <= s.End {
				if len(s.Nodes) >= 1 {
					primaryAddr = s.Nodes[0].Addr
				}
				if len(s.Nodes) >= 2 {
					replicaAddr = s.Nodes[1].Addr
				}
				return primaryAddr, replicaAddr
			}
		}
		t.Fatalf("slot %d not found in CLUSTER SLOTS", slot)
		return "", ""
	}

	var oldPrimary, replicaAddr string
	repDeadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(repDeadline) {
		clusterClient.ReloadState(ctx)
		oldPrimary, replicaAddr = findSlotOwner()
		if replicaAddr != "" {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if replicaAddr == "" {
		t.Fatalf("Cluster slot %d has no replica after waiting (6-node cluster with --cluster-replicas 1 required)", b.keys.slot)
	}
	t.Logf("Triggering coordinated CLUSTER FAILOVER for slot %d: oldPrimary=%s -> replica=%s", b.keys.slot, oldPrimary, replicaAddr)

	repClient := redis.NewClient(&redis.Options{Addr: replicaAddr})
	defer repClient.Close()
	if err := repClient.ClusterFailover(ctx).Err(); err != nil {
		t.Fatalf("CLUSTER FAILOVER on replica %s failed: %v", replicaAddr, err)
	}

	// Wait for replicaAddr to become the new primary for b.keys.slot.
	promoted := false
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		clusterClient.ReloadState(ctx)
		curPrimary, _ := findSlotOwner()
		if curPrimary == replicaAddr {
			promoted = true
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if !promoted {
		t.Fatalf("replica %s did not take over primary role for slot %d within timeout", replicaAddr, b.keys.slot)
	}
	t.Logf("Failover complete: newPrimary=%s owns slot %d", replicaAddr, b.keys.slot)

	// 1. Ack the pre-failover in-flight PEL entry against the newly promoted primary.
	if err := b.Ack(ctx, mInFlight.ReceiptID()); err != nil {
		t.Fatalf("Ack pre-failover PEL message on new primary failed: %v", err)
	}

	// 2. Wait for pre-failover scheduled message to promote & dequeue on the new primary.
	dCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	for {
		mSched, dErr := b.Dequeue(dCtx)
		if errors.Is(dErr, ErrTimeout) {
			continue
		}
		if dErr != nil {
			t.Fatalf("Dequeue scheduled message after failover failed: %v", dErr)
		}
		if mSched.ID != "fo_sched_2" || len(mSched.Text) != 512 {
			t.Fatalf("unexpected scheduled message after failover: %+v", mSched)
		}
		if err := b.Ack(ctx, mSched.ReceiptID()); err != nil {
			t.Fatalf("Ack scheduled message after failover: %v", err)
		}
		break
	}

	// 3. New post-failover Enqueue -> Dequeue -> Ack succeeds cleanly with zero leaked bytes.
	if err := b.Enqueue(ctx, sampleTestMsg("fo_post_3", 256)); err != nil {
		t.Fatalf("post-failover Enqueue: %v", err)
	}
	mPost, err := b.Dequeue(ctx)
	if err != nil || mPost.ID != "fo_post_3" {
		t.Fatalf("post-failover Dequeue: %+v err=%v", mPost, err)
	}
	if err := b.Ack(ctx, mPost.ReceiptID()); err != nil {
		t.Fatalf("post-failover Ack: %v", err)
	}
	if getRedisBucketBytes(t, b, "stream") != 0 || getRedisBucketBytes(t, b, "scheduled") != 0 {
		t.Fatalf("expected 0 bytes after failover operations")
	}
}

// TestRedisBuffer_ChunkedReconcileBytesUnderConcurrentTraffic_RT05g verifies the generation-tagged
// write barrier in Script #12 (reconcileBytesScript): under simultaneous live Enqueue, Dequeue/Ack,
// Nack-retry, and Nack-DLQ traffic, chunked reconciliation repairs drifted byte counters to exact
// ground truth with zero discrepancy and zero race.
func TestRedisBuffer_ChunkedReconcileBytesUnderConcurrentTraffic_RT05g(t *testing.T) {
	u := requireTestRedisURL(t)
	ctx := context.Background()

	b := newTestRedisBuffer(t, u, uniqueTestNamespace(t, "rt05g_conc"), RedisBufferOptions{
		ReadyCapacity:     2000,
		ScheduledCapacity: 2000,
		DLQMaxEntries:     2000,
		MaxAttempts:       3,
		ClaimMinIdle:      5 * time.Second,
		PromoteInterval:   10 * time.Minute,
	})

	// Seed 200 ready + 100 scheduled messages, then deliberately corrupt {tag}:bytes.
	for i := 0; i < 200; i++ {
		if err := b.Enqueue(ctx, sampleTestMsg(fmt.Sprintf("seed_r_%d", i), 256)); err != nil {
			t.Fatalf("seed ready %d: %v", i, err)
		}
	}
	for i := 0; i < 100; i++ {
		sm := sampleTestMsg(fmt.Sprintf("seed_s_%d", i), 300)
		sm.SendAt = time.Now().UTC().Add(time.Hour)
		if err := b.Enqueue(ctx, sm); err != nil {
			t.Fatalf("seed sched %d: %v", i, err)
		}
	}
	_ = b.client.HSet(ctx, b.keys.bytes, "stream", "9999999", "scheduled", "0", "dlq", "77777").Err()

	stop := make(chan struct{})
	var wg sync.WaitGroup

	// Producer goroutine continuously enqueuing ready + scheduled messages during reconciliation.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			m := sampleTestMsg(fmt.Sprintf("live_p_%d", i), 200+(i%128))
			if i%3 == 0 {
				m.SendAt = time.Now().UTC().Add(time.Hour)
			}
			_ = b.Enqueue(ctx, m)
			if i >= 180 {
				return
			}
		}
	}()

	// Consumer goroutine continuously dequeuing and doing Ack / Nack-retry / Nack-DLQ during reconciliation.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			dCtx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
			m, err := b.Dequeue(dCtx)
			cancel()
			if err != nil {
				continue
			}
			switch i % 4 {
			case 0, 1:
				_ = b.Ack(ctx, m.ReceiptID())
			case 2:
				_ = b.Nack(ctx, m.ReceiptID(), errors.New("451 temp"))
			case 3:
				_ = b.Nack(ctx, m.ReceiptID(), MarkPermanent(errors.New("550 perm")))
			}
		}
	}()

	// Run 3 consecutive chunked byte reconciliations right through the live traffic!
	for r := 0; r < 3; r++ {
		if _, err := b.reconcileBytes(ctx, true); err != nil {
			t.Fatalf("concurrent reconcileBytes run %d: %v", r, err)
		}
		time.Sleep(15 * time.Millisecond)
	}

	close(stop)
	wg.Wait()

	// Run one final idempotency check and compare stored {tag}:bytes against independent Go sum of {tag}:meta!
	repairedAfterStop, err := b.reconcileBytes(ctx, true)
	if err != nil {
		t.Fatalf("final reconcileBytes: %v", err)
	}
	if repairedAfterStop {
		t.Fatalf("expected concurrent write-barrier sweep to ALREADY leave exact ground-truth bytes with zero drift!")
	}

	allMeta, err := b.client.HGetAll(ctx, b.keys.meta).Result()
	if err != nil {
		t.Fatalf("HGetAll meta: %v", err)
	}
	want := map[string]int64{"stream": 0, "scheduled": 0, "dlq": 0}
	for _, raw := range allMeta {
		var m redisMessageMeta
		if err := json.Unmarshal([]byte(raw), &m); err != nil {
			t.Fatalf("unmarshal meta: %v", err)
		}
		want[m.Bucket] += m.PayloadBytes
	}
	for _, bucket := range []string{"stream", "scheduled", "dlq"} {
		got := getRedisBucketBytes(t, b, bucket)
		if got != want[bucket] {
			t.Fatalf("bucket %s byte mismatch after concurrent reconciliation: got=%d want=%d", bucket, got, want[bucket])
		}
	}
}

// TestRedisBuffer_DesignAmendment_MaxCardinality31KBenchmark measures worst-case Script #12
// chunked reconciliation duration, per-chunk Lua latency, Redis Lua memory, and concurrent
// Enqueue / Dequeue+Ack p50/p95/p99 latency at Rev 3.2's maximum default cardinality (31,000 entries:
// 10,000 stream + 11,000 scheduled + 10,000 DLQ). Run with TEST_REDIS_BENCH_31K=1.
func TestRedisBuffer_DesignAmendment_MaxCardinality31KBenchmark(t *testing.T) {
	if os.Getenv("TEST_REDIS_BENCH_31K") != "1" {
		t.Skip("skipping 31,000-entry Script #12 design-amendment benchmark (set TEST_REDIS_BENCH_31K=1)")
	}
	u := requireTestRedisURL(t)
	ctx := context.Background()

	b := newTestRedisBuffer(t, u, uniqueTestNamespace(t, "bench31k"), RedisBufferOptions{
		ReadyCapacity:          20000,
		ScheduledCapacity:      20000,
		DLQMaxEntries:          20000,
		MaxBufferBytes:         256 * 1024 * 1024,
		MaxScheduledBytes:      256 * 1024 * 1024,
		MaxDLQBytes:            256 * 1024 * 1024,
		ClaimMinIdle:           30 * time.Second,
		PromoteInterval:        10 * time.Minute,
		ExternalConfigVerified: true,
	})

	// Seed 31,000 metadata entries (10,000 stream + 11,000 scheduled + 10,000 DLQ) via pipelined HSET.
	const totalEntries = 31000
	const batchSize = 500
	nowMs := time.Now().UTC().UnixMilli()
	for start := 0; start < totalEntries; start += batchSize {
		pipe := b.client.Pipeline()
		for i := start; i < start+batchSize && i < totalEntries; i++ {
			bucket := "stream"
			if i >= 10000 && i < 21000 {
				bucket = "scheduled"
			} else if i >= 21000 {
				bucket = "dlq"
			}
			m := redisMessageMeta{
				Attempts:     1,
				LastError:    "451 temp",
				PayloadBytes: 10240,
				Bucket:       bucket,
				CreatedAtMs:  nowMs,
			}
			raw, _ := json.Marshal(&m)
			pipe.HSet(ctx, b.keys.meta, fmt.Sprintf("seed31k_%06d", i), string(raw))
		}
		if _, err := pipe.Exec(ctx); err != nil {
			t.Fatalf("seed pipeline at %d: %v", start, err)
		}
	}
	// Deliberately zero out {tag}:bytes so reconciliation performs a real full repair.
	_ = b.client.HSet(ctx, b.keys.bytes, "stream", "0", "scheduled", "0", "dlq", "0").Err()

	// Pre-populate 100 real live messages in stream for concurrent Dequeue+Ack workers during the sweep.
	for i := 0; i < 100; i++ {
		if err := b.Enqueue(ctx, sampleTestMsg(fmt.Sprintf("live_pre_%d", i), 10240)); err != nil {
			t.Fatalf("Enqueue live_pre_%d: %v", i, err)
		}
	}

	stopTraffic := make(chan struct{})
	var enqLatMu, deqLatMu sync.Mutex
	var enqLats, deqLats []time.Duration
	var trafficWg sync.WaitGroup

	// Concurrent 10 KB producer during 31K sweep.
	trafficWg.Add(1)
	go func() {
		defer trafficWg.Done()
		for i := 0; ; i++ {
			select {
			case <-stopTraffic:
				return
			default:
			}
			t0 := time.Now()
			err := b.Enqueue(ctx, sampleTestMsg(fmt.Sprintf("live_enq_%d", i), 10240))
			dt := time.Since(t0)
			if err == nil {
				enqLatMu.Lock()
				enqLats = append(enqLats, dt)
				enqLatMu.Unlock()
			}
			time.Sleep(2 * time.Millisecond)
		}
	}()

	// Concurrent Dequeue+Ack consumer during 31K sweep.
	trafficWg.Add(1)
	go func() {
		defer trafficWg.Done()
		for {
			select {
			case <-stopTraffic:
				return
			default:
			}
			dCtx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
			t0 := time.Now()
			m, err := b.Dequeue(dCtx)
			if err == nil {
				_ = b.Ack(ctx, m.ReceiptID())
				dt := time.Since(t0)
				deqLatMu.Lock()
				deqLats = append(deqLats, dt)
				deqLatMu.Unlock()
			}
			cancel()
			time.Sleep(2 * time.Millisecond)
		}
	}()

	// Time the full 31,000-entry chunked reconciliation using the exact production reconcileBytesWithHooks
	// path (enforcing Go's second-stage <=64 ID split + Lua's hard 64-ID guard).
	var chunkLats []time.Duration
	maxBatchSeen := 0
	oversizedScanPages := 0
	maxScanPageIDs := 0
	sweepStart := time.Now()
	repaired, err := b.reconcileBytesWithHooks(ctx, true,
		func(ctx context.Context, cursor uint64, count int64) ([]string, uint64, error) {
			pairs, next, sErr := b.client.HScan(ctx, b.keys.meta, cursor, "*", count).Result()
			pageIDs := len(pairs) / 2
			if pageIDs > maxScanPageIDs {
				maxScanPageIDs = pageIDs
			}
			if pageIDs > redisReconcileBytesChunkSize {
				oversizedScanPages++
			}
			return pairs, next, sErr
		},
		func(batchLen int, dur time.Duration) {
			if batchLen > redisReconcileBytesChunkSize {
				t.Errorf("Lua chunk received %d IDs, exceeding hard limit %d", batchLen, redisReconcileBytesChunkSize)
			}
			if batchLen > maxBatchSeen {
				maxBatchSeen = batchLen
			}
			chunkLats = append(chunkLats, dur)
		},
	)
	sweepElapsed := time.Since(sweepStart)
	if err != nil || !repaired {
		t.Fatalf("31K chunked sweep failed: repaired=%v err=%v", repaired, err)
	}
	if maxBatchSeen > redisReconcileBytesChunkSize {
		t.Fatalf("observed Lua batch >64 IDs: %d", maxBatchSeen)
	}

	close(stopTraffic)
	trafficWg.Wait()

	pct := func(vals []time.Duration, p int) time.Duration {
		if len(vals) == 0 {
			return 0
		}
		cp := append([]time.Duration(nil), vals...)
		sort.Slice(cp, func(i, j int) bool { return cp[i] < cp[j] })
		idx := (len(cp) - 1) * p / 100
		return cp[idx]
	}

	memInfo, _ := b.client.Info(ctx, "memory").Result()
	var usedMem, peakMem, luaMem string
	for _, line := range strings.Split(memInfo, "\n") {
		line = strings.TrimSpace(line)
		switch {
		case strings.HasPrefix(line, "used_memory_human:"):
			usedMem = strings.TrimPrefix(line, "used_memory_human:")
		case strings.HasPrefix(line, "used_memory_peak_human:"):
			peakMem = strings.TrimPrefix(line, "used_memory_peak_human:")
		case strings.HasPrefix(line, "used_memory_lua_human:"):
			luaMem = strings.TrimPrefix(line, "used_memory_lua_human:")
		}
	}

	t.Logf("=== Script #12 Design Amendment Benchmark (N=31,000 meta entries + concurrent 10KB traffic) ===")
	t.Logf("Total sweep duration: %v across %d Lua chunks (hardCap=%d, maxLuaBatch=%d, oversizedHScanPages=%d, maxHScanPageIDs=%d)",
		sweepElapsed, len(chunkLats), redisReconcileBytesChunkSize, maxBatchSeen, oversizedScanPages, maxScanPageIDs)
	t.Logf("Per-chunk Lua latency:  p50=%v  p95=%v  p99=%v  max=%v", pct(chunkLats, 50), pct(chunkLats, 95), pct(chunkLats, 99), pct(chunkLats, 100))
	t.Logf("Concurrent Enqueue (%d ops):     p50=%v  p95=%v  p99=%v  max=%v", len(enqLats), pct(enqLats, 50), pct(enqLats, 95), pct(enqLats, 99), pct(enqLats, 100))
	t.Logf("Concurrent Dequeue+Ack (%d ops): p50=%v  p95=%v  p99=%v  max=%v", len(deqLats), pct(deqLats, 50), pct(deqLats, 95), pct(deqLats, 99), pct(deqLats, 100))
	t.Logf("Redis memory: used=%s peak=%s lua=%s", usedMem, peakMem, luaMem)

	// Verify ZERO byte drift across all 31,000+ entries after stopping concurrent traffic!
	driftedAfter, err := b.reconcileBytes(ctx, true)
	if err != nil {
		t.Fatalf("post-31K verification reconcileBytes: %v", err)
	}
	if driftedAfter {
		t.Fatalf("expected ZERO byte drift after 31K concurrent write-barrier sweep!")
	}
}

// TestSplitHScanIDBatches_EnforcesHard64IDLimit is a unit test (no Redis required) proving
// Go's second-stage splitter always caps batches at <=64 IDs regardless of HSCAN page size.
func TestSplitHScanIDBatches_EnforcesHard64IDLimit(t *testing.T) {
	if got := splitHScanIDBatches(nil, redisReconcileBytesChunkSize); got != nil {
		t.Fatalf("expected nil for empty input, got %v", got)
	}

	makePairs := func(n int) []string {
		p := make([]string, 0, n*2)
		for i := 0; i < n; i++ {
			p = append(p, fmt.Sprintf("id_%04d", i), "{}")
		}
		return p
	}

	cases := []struct {
		total int
		want  []int
	}{
		{1, []int{1}},
		{64, []int{64}},
		{65, []int{64, 1}},
		{128, []int{64, 64}},
		{210, []int{64, 64, 64, 18}},
	}
	for _, tc := range cases {
		batches := splitHScanIDBatches(makePairs(tc.total), redisReconcileBytesChunkSize)
		if len(batches) != len(tc.want) {
			t.Fatalf("total=%d: got %d batches, want %d", tc.total, len(batches), len(tc.want))
		}
		seen := 0
		for i, batch := range batches {
			if len(batch) > redisReconcileBytesChunkSize {
				t.Fatalf("total=%d batch %d exceeded hard 64-ID limit: len=%d", tc.total, i, len(batch))
			}
			if len(batch) != tc.want[i] {
				t.Fatalf("total=%d batch %d len=%d want=%d", tc.total, i, len(batch), tc.want[i])
			}
			for _, id := range batch {
				wantID := fmt.Sprintf("id_%04d", seen)
				if id != wantID {
					t.Fatalf("total=%d idx=%d got=%s want=%s", tc.total, seen, id, wantID)
				}
				seen++
			}
		}
		if seen != tc.total {
			t.Fatalf("total=%d: reconstructed %d IDs", tc.total, seen)
		}
	}
}

// TestRedisBuffer_ReconcileBytesHard64IDChunkBound_RT05h verifies Rev 4 Blocker 2 on live Redis 7:
// 1. Deliberately supplies a single oversized HSCAN page (>64 IDs: all 210 entries at once) and
//    proves Go splits it into <=64-ID batches so NO Lua invocation ever receives >64 IDs.
// 2. Exercises real Redis HSCAN with oversized COUNT=500 and verifies <=64 IDs per Lua call.
// 3. Invokes reconcileBytesScript directly with 65 IDs and proves Lua itself hard-rejects >64 IDs.
func TestRedisBuffer_ReconcileBytesHard64IDChunkBound_RT05h(t *testing.T) {
	u := requireTestRedisURL(t)
	ctx := context.Background()

	b := newTestRedisBuffer(t, u, uniqueTestNamespace(t, "rt05h_chunkcap"), RedisBufferOptions{
		ReadyCapacity:     1000,
		ScheduledCapacity: 1000,
		DLQMaxEntries:     1000,
		ClaimMinIdle:      5 * time.Second,
		PromoteInterval:   10 * time.Minute,
	})

	// Seed 210 real entries across all 3 buckets: 120 stream + 60 scheduled + 30 DLQ.
	for i := 0; i < 120; i++ {
		id := fmt.Sprintf("cap_stream_%03d", i)
		if err := b.Enqueue(ctx, sampleTestMsg(id, 128+(i%32))); err != nil {
			t.Fatalf("Enqueue stream %d: %v", i, err)
		}
	}
	for i := 0; i < 60; i++ {
		id := fmt.Sprintf("cap_sched_%03d", i)
		sm := sampleTestMsg(id, 160+(i%32))
		sm.SendAt = time.Now().UTC().Add(time.Hour)
		if err := b.Enqueue(ctx, sm); err != nil {
			t.Fatalf("Enqueue sched %d: %v", i, err)
		}
	}
	for i := 0; i < 30; i++ {
		id := fmt.Sprintf("cap_dlq_%03d", i)
		if err := b.Enqueue(ctx, sampleTestMsg(id, 192+(i%32))); err != nil {
			t.Fatalf("Enqueue dlq %d: %v", i, err)
		}
		m, err := b.Dequeue(ctx)
		if err != nil {
			t.Fatalf("Dequeue dlq %d: %v", i, err)
		}
		if err := b.Nack(ctx, m.ReceiptID(), MarkPermanent(errors.New("550 perm"))); !IsPermanent(err) {
			t.Fatalf("Nack dlq %d: expected permanent dead-letter error, got %v", i, err)
		}
	}
	// Compute authoritative expected totals from live metadata (since Dequeue consumed first 30 stream entries into DLQ).
	allMeta, err := b.client.HGetAll(ctx, b.keys.meta).Result()
	if err != nil {
		t.Fatalf("HGetAll meta: %v", err)
	}
	if len(allMeta) != 210 {
		t.Fatalf("expected 210 meta entries, got %d", len(allMeta))
	}
	var wantStream, wantSched, wantDLQ int64
	for _, raw := range allMeta {
		var m redisMessageMeta
		if err := json.Unmarshal([]byte(raw), &m); err != nil {
			t.Fatalf("unmarshal meta: %v", err)
		}
		switch m.Bucket {
		case "stream":
			wantStream += m.PayloadBytes
		case "scheduled":
			wantSched += m.PayloadBytes
		case "dlq":
			wantDLQ += m.PayloadBytes
		}
	}

	// Subtest 1: Deliberate single oversized scan page returning ALL 210 IDs at once!
	t.Run("single_oversized_210_id_page_split_to_64_cap", func(t *testing.T) {
		_ = b.client.HSet(ctx, b.keys.bytes, "stream", "9999999", "scheduled", "0", "dlq", "12345").Err()

		var scanCalls int
		var batchSizes []int
		repaired, err := b.reconcileBytesWithHooks(ctx, true,
			func(ctx context.Context, cursor uint64, _ int64) ([]string, uint64, error) {
				scanCalls++
				// Return ALL 210 entries (420 strings) in ONE single scan page!
				fullMap, err := b.client.HGetAll(ctx, b.keys.meta).Result()
				if err != nil {
					return nil, 0, err
				}
				pairs := make([]string, 0, len(fullMap)*2)
				for k, v := range fullMap {
					pairs = append(pairs, k, v)
				}
				return pairs, 0, nil
			},
			func(batchLen int, _ time.Duration) {
				batchSizes = append(batchSizes, batchLen)
			},
		)
		if err != nil {
			t.Fatalf("reconcileBytesWithHooks failed: %v", err)
		}
		if !repaired {
			t.Fatalf("expected repaired=true after corrupting bytes")
		}
		if scanCalls != 1 {
			t.Fatalf("expected exactly 1 oversized scan page, got %d", scanCalls)
		}
		wantSizes := []int{64, 64, 64, 18}
		if len(batchSizes) != len(wantSizes) {
			t.Fatalf("expected %d Lua chunk calls (%v), got %d (%v)", len(wantSizes), wantSizes, len(batchSizes), batchSizes)
		}
		for i, sz := range batchSizes {
			if sz > redisReconcileBytesChunkSize {
				t.Fatalf("Lua chunk #%d received %d IDs, exceeding hard limit %d", i, sz, redisReconcileBytesChunkSize)
			}
			if sz != wantSizes[i] {
				t.Fatalf("Lua chunk #%d size=%d want=%d (all=%v)", i, sz, wantSizes[i], batchSizes)
			}
		}
		if got := getRedisBucketBytes(t, b, "stream"); got != wantStream {
			t.Fatalf("stream bytes mismatch: got=%d want=%d", got, wantStream)
		}
		if got := getRedisBucketBytes(t, b, "scheduled"); got != wantSched {
			t.Fatalf("scheduled bytes mismatch: got=%d want=%d", got, wantSched)
		}
		if got := getRedisBucketBytes(t, b, "dlq"); got != wantDLQ {
			t.Fatalf("dlq bytes mismatch: got=%d want=%d", got, wantDLQ)
		}
	})

	// Subtest 2: Live Redis HSCAN returning >64 IDs via COUNT 500 -> every Lua call still <=64!
	t.Run("real_redis_oversized_hscan_count_500_capped_at_64", func(t *testing.T) {
		_ = b.client.HSet(ctx, b.keys.bytes, "stream", "1", "scheduled", "2", "dlq", "3").Err()

		sawOversizedRedisPage := false
		maxBatchLen := 0
		chunkCalls := 0
		repaired, err := b.reconcileBytesWithHooks(ctx, true,
			func(ctx context.Context, cursor uint64, _ int64) ([]string, uint64, error) {
				pairs, next, sErr := b.client.HScan(ctx, b.keys.meta, cursor, "*", 500).Result()
				if len(pairs)/2 > redisReconcileBytesChunkSize {
					sawOversizedRedisPage = true
				}
				return pairs, next, sErr
			},
			func(batchLen int, _ time.Duration) {
				chunkCalls++
				if batchLen > maxBatchLen {
					maxBatchLen = batchLen
				}
			},
		)
		if err != nil || !repaired {
			t.Fatalf("oversized live HSCAN reconcile failed: repaired=%v err=%v", repaired, err)
		}
		if !sawOversizedRedisPage {
			t.Fatalf("expected live Redis HSCAN COUNT 500 over 210 entries to return a page >64 IDs")
		}
		if maxBatchLen > redisReconcileBytesChunkSize {
			t.Fatalf("Lua invocation exceeded hard 64-ID cap: maxBatchLen=%d", maxBatchLen)
		}
		if chunkCalls < 4 {
			t.Fatalf("expected at least 4 Lua chunks for 210 entries, got %d", chunkCalls)
		}
		if getRedisBucketBytes(t, b, "stream") != wantStream ||
			getRedisBucketBytes(t, b, "scheduled") != wantSched ||
			getRedisBucketBytes(t, b, "dlq") != wantDLQ {
			t.Fatalf("bucket byte totals mismatch after oversized live HSCAN")
		}
	})

	// Subtest 3: Direct Lua invocation with 65 IDs MUST be hard-rejected inside Redis!
	t.Run("lua_script_hard_rejects_65_ids", func(t *testing.T) {
		owner := "direct_lua_65id_test"
		startRes, err := reconcileBytesScript.Run(ctx, b.client,
			[]string{b.keys.meta, b.keys.bytes},
			"start", owner, int64(15000),
		).Int64Slice()
		if err != nil || len(startRes) < 2 || startRes[0] != 1 || startRes[1] <= 0 {
			t.Fatalf("start sweep: res=%v err=%v", startRes, err)
		}
		gen := startRes[1]
		args := make([]any, 0, 3+65)
		args = append(args, "chunk", gen, owner)
		for i := 0; i < 65; i++ {
			args = append(args, fmt.Sprintf("cap_stream_%03d", i))
		}
		_, err = reconcileBytesScript.Run(ctx, b.client,
			[]string{b.keys.meta, b.keys.bytes},
			args...,
		).Int64()
		if err == nil || !strings.Contains(err.Error(), "exceeds hard 64-ID limit") {
			t.Fatalf("expected Lua script to hard-reject 65 IDs, got err=%v", err)
		}
		// Cleanly abort our own sweep so subsequent operations see recon_in_progress=0 immediately.
		aborted, aErr := reconcileBytesScript.Run(ctx, b.client,
			[]string{b.keys.meta, b.keys.bytes},
			"abort", gen, owner,
		).Int64()
		if aErr != nil || aborted != 1 {
			t.Fatalf("expected abort=1, got %d err=%v", aborted, aErr)
		}
	})
}

// TestRedisBuffer_MultiInstanceConcurrentReconcile_RT05i verifies Gate 1 Rev 5 cross-instance
// coordination across multiple independent RedisBuffer instances sharing one Redis namespace:
//  1. Overlapping healthy sweeps NEVER supersede one another (zero livelock / zero wasted scans).
//  2. Four independent instances performing simultaneous fail-closed startups and overlapping
//     periodic reconciliations under live traffic all succeed with zero errors and exact bytes.
//  3. Genuine partial-state recovery still atomically invalidates a tainted active generation,
//     while the interrupted healthy owner cooperatively converges without errors or supersession.
//  4. A crashed owner's expired lease is taken over cleanly after reconLeaseTTL, and any delayed
//     zombie chunk/finish from the dead owner is fenced out (-1).
func TestRedisBuffer_MultiInstanceConcurrentReconcile_RT05i(t *testing.T) {
	u := requireTestRedisURL(t)
	ctx := context.Background()

	// 1. Overlapping healthy sweeps on two independent RedisBuffer instances NEVER supersede each other!
	t.Run("overlapping_healthy_sweeps_never_supersede", func(t *testing.T) {
		ns := uniqueTestNamespace(t, "rt05i_healthy")
		b1 := newTestRedisBuffer(t, u, ns, RedisBufferOptions{
			ReadyCapacity:     1000,
			ScheduledCapacity: 1000,
			DLQMaxEntries:     1000,
			ClaimMinIdle:      5 * time.Second,
			PromoteInterval:   10 * time.Minute,
		})
		b2 := newTestRedisBuffer(t, u, ns, RedisBufferOptions{
			ReadyCapacity:     1000,
			ScheduledCapacity: 1000,
			DLQMaxEntries:     1000,
			ClaimMinIdle:      5 * time.Second,
			PromoteInterval:   10 * time.Minute,
		})

		// Seed 200 stream + 50 scheduled entries so sweep runs multiple <=64-ID chunks.
		for i := 0; i < 200; i++ {
			if err := b1.Enqueue(ctx, sampleTestMsg(fmt.Sprintf("mi_s_%03d", i), 180)); err != nil {
				t.Fatalf("Enqueue stream %d: %v", i, err)
			}
		}
		for i := 0; i < 50; i++ {
			sm := sampleTestMsg(fmt.Sprintf("mi_d_%03d", i), 200)
			sm.SendAt = time.Now().UTC().Add(time.Hour)
			if err := b1.Enqueue(ctx, sm); err != nil {
				t.Fatalf("Enqueue sched %d: %v", i, err)
			}
		}
		// Corrupt byte counters so repair must happen.
		_ = b1.client.HSet(ctx, b1.keys.bytes, "stream", "9999999", "scheduled", "0", "dlq", "777").Err()

		genBefore, _ := b1.client.HGet(ctx, b1.keys.bytes, "recon_gen").Int64()

		b1MidSweep := make(chan struct{})
		releaseB1 := make(chan struct{})
		var b1Chunks, b2Chunks atomic.Int64
		var b1Once sync.Once

		b1Done := make(chan error, 1)
		go func() {
			repaired, err := b1.reconcileBytesWithHooks(ctx, true, nil, func(_ int, _ time.Duration) {
				b1Chunks.Add(1)
				b1Once.Do(func() {
					close(b1MidSweep)
					<-releaseB1
				})
			})
			if err == nil && !repaired {
				err = errors.New("expected owner b1 to observe repaired=true")
			}
			b1Done <- err
		}()

		// Wait until b1 has actively started and processed its first chunk.
		<-b1MidSweep

		// Confirm b1 owns active healthy generation genBefore+1 right now!
		ownerMid, _ := b1.client.HGet(ctx, b1.keys.bytes, "recon_owner").Result()
		genMid, _ := b1.client.HGet(ctx, b1.keys.bytes, "recon_gen").Int64()
		if ownerMid != b1.consumerName || genMid != genBefore+1 {
			t.Fatalf("expected b1 (%s) to own gen=%d mid-sweep, got owner=%q gen=%d", b1.consumerName, genBefore+1, ownerMid, genMid)
		}

		// Launch overlapping forced-wait reconciliations on independent instance b2 WHILE b1 is mid-sweep!
		b2Done := make(chan error, 1)
		go func() {
			_, err := b2.reconcileBytesWithHooks(ctx, true, nil, func(_ int, _ time.Duration) {
				b2Chunks.Add(1)
			})
			b2Done <- err
		}()

		// Give b2 time to hit start and enter cooperative wait; verify b1's healthy generation was NOT superseded!
		time.Sleep(80 * time.Millisecond)
		ownerStill, _ := b1.client.HGet(ctx, b1.keys.bytes, "recon_owner").Result()
		genStill, _ := b1.client.HGet(ctx, b1.keys.bytes, "recon_gen").Int64()
		if ownerStill != b1.consumerName || genStill != genMid {
			close(releaseB1)
			t.Fatalf("healthy sweep owned by b1 (gen=%d) was superseded by peer b2! now owner=%q gen=%d", genMid, ownerStill, genStill)
		}

		// Release b1 so it completes cleanly; both b1 and b2 MUST succeed with exact bytes and zero b2 chunks!
		close(releaseB1)
		if err := <-b1Done; err != nil {
			t.Fatalf("b1 sweep failed: %v", err)
		}
		if err := <-b2Done; err != nil {
			t.Fatalf("b2 cooperative wait failed: %v", err)
		}

		genAfter, _ := b1.client.HGet(ctx, b1.keys.bytes, "recon_gen").Int64()
		completedAfter, _ := b1.client.HGet(ctx, b1.keys.bytes, "recon_completed_gen").Int64()
		if genAfter != genMid || completedAfter != genMid {
			t.Fatalf("expected single uninterrupted generation %d, got gen=%d completed=%d", genMid, genAfter, completedAfter)
		}
		if b1Chunks.Load() < 4 {
			t.Fatalf("expected b1 to run >=4 chunks for 250 entries, got %d", b1Chunks.Load())
		}
		if b2Chunks.Load() != 0 {
			t.Fatalf("expected b2 to wait cooperatively with 0 redundant chunks, got %d", b2Chunks.Load())
		}

		// Verify exact ground-truth byte totals across all buckets.
		allMeta, err := b1.client.HGetAll(ctx, b1.keys.meta).Result()
		if err != nil {
			t.Fatalf("HGetAll meta: %v", err)
		}
		want := map[string]int64{"stream": 0, "scheduled": 0, "dlq": 0}
		for _, raw := range allMeta {
			var m redisMessageMeta
			_ = json.Unmarshal([]byte(raw), &m)
			want[m.Bucket] += m.PayloadBytes
		}
		for _, bucket := range []string{"stream", "scheduled", "dlq"} {
			if got := getRedisBucketBytes(t, b2, bucket); got != want[bucket] {
				t.Fatalf("bucket %s byte mismatch: got=%d want=%d", bucket, got, want[bucket])
			}
		}
	})

	// 2. Four independent RedisBuffer instances performing concurrent fail-closed startups and
	//    repeated overlapping Reconcile() calls under live Enqueue/Dequeue+Ack traffic.
	t.Run("four_instances_concurrent_startup_and_periodic_reconcile", func(t *testing.T) {
		ns := uniqueTestNamespace(t, "rt05i_4inst")
		seeder := newTestRedisBuffer(t, u, ns, RedisBufferOptions{
			ReadyCapacity:     2000,
			ScheduledCapacity: 2000,
			DLQMaxEntries:     2000,
			ClaimMinIdle:      5 * time.Second,
			PromoteInterval:   10 * time.Minute,
		})
		for i := 0; i < 220; i++ {
			if err := seeder.Enqueue(ctx, sampleTestMsg(fmt.Sprintf("s4_r_%03d", i), 192)); err != nil {
				t.Fatalf("seed ready %d: %v", i, err)
			}
		}
		for i := 0; i < 80; i++ {
			sm := sampleTestMsg(fmt.Sprintf("s4_s_%03d", i), 224)
			sm.SendAt = time.Now().UTC().Add(time.Hour)
			if err := seeder.Enqueue(ctx, sm); err != nil {
				t.Fatalf("seed sched %d: %v", i, err)
			}
		}
		// Corrupt counters before concurrent startup of 4 new independent instances.
		_ = seeder.client.HSet(ctx, seeder.keys.bytes, "stream", "123", "scheduled", "99999999", "dlq", "456").Err()

		// Launch 4 independent instances simultaneously (all execute fail-closed startup Reconcile() at once!).
		const numInst = 4
		insts := make([]*RedisBuffer, numInst)
		startErrs := make([]error, numInst)
		var startWg sync.WaitGroup
		startGate := make(chan struct{})
		for i := 0; i < numInst; i++ {
			startWg.Add(1)
			go func(idx int) {
				defer startWg.Done()
				<-startGate
				inst, err := NewRedisBufferWithOptions(u, ns, "relay_workers", RedisBufferOptions{
					ReadyCapacity:     2000,
					ScheduledCapacity: 2000,
					DLQMaxEntries:     2000,
					ClaimMinIdle:      5 * time.Second,
					PromoteInterval:   10 * time.Minute,
				})
				insts[idx] = inst
				startErrs[idx] = err
			}(i)
		}
		close(startGate)
		startWg.Wait()
		for i := 0; i < numInst; i++ {
			if startErrs[i] != nil {
				t.Fatalf("concurrent startup instance %d failed (fail-closed): %v", i, startErrs[i])
			}
			inst := insts[i]
			t.Cleanup(func() { _ = inst.Close() })
		}

		// Now run 3 rounds of simultaneous overlapping periodic Reconcile() across all 4 instances
		// alongside live Enqueue / Dequeue+Ack traffic!
		stopTraffic := make(chan struct{})
		var trafficWg sync.WaitGroup
		trafficWg.Add(1)
		go func() {
			defer trafficWg.Done()
			for i := 0; ; i++ {
				select {
				case <-stopTraffic:
					return
				default:
				}
				_ = seeder.Enqueue(ctx, sampleTestMsg(fmt.Sprintf("live4_%d", i), 160))
				dCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
				if m, err := insts[i%numInst].Dequeue(dCtx); err == nil {
					_ = insts[i%numInst].Ack(ctx, m.ReceiptID())
				}
				cancel()
			}
		}()

		for round := 0; round < 3; round++ {
			_ = seeder.client.HSet(ctx, seeder.keys.bytes, "stream", "0", "scheduled", "0").Err()
			genPre, _ := seeder.client.HGet(ctx, seeder.keys.bytes, "recon_gen").Int64()

			roundErrs := make([]error, numInst)
			var rWg sync.WaitGroup
			rGate := make(chan struct{})
			for i := 0; i < numInst; i++ {
				rWg.Add(1)
				go func(idx int) {
					defer rWg.Done()
					<-rGate
					rCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
					defer cancel()
					_, roundErrs[idx] = insts[idx].Reconcile(rCtx)
				}(i)
			}
			close(rGate)
			rWg.Wait()

			for i := 0; i < numInst; i++ {
				if roundErrs[i] != nil {
					t.Fatalf("round %d instance %d Reconcile failed: %v", round, i, roundErrs[i])
				}
			}
			genPost, _ := seeder.client.HGet(ctx, seeder.keys.bytes, "recon_gen").Int64()
			// Because healthy sweeps never supersede each other, each round should advance recon_gen
			// by at most numInst (typically 1; bounded even if one finishes right before another enters).
			if genPost-genPre > int64(numInst) {
				t.Fatalf("round %d showed excessive generation churn: pre=%d post=%d", round, genPre, genPost)
			}
		}

		close(stopTraffic)
		trafficWg.Wait()

		// Final verification: zero drift vs independent ground-truth HGetAll sum!
		if drifted, err := seeder.reconcileBytes(ctx, true); err != nil || drifted {
			t.Fatalf("expected zero byte drift after multi-instance concurrent traffic: drifted=%v err=%v", drifted, err)
		}
		allMeta, err := seeder.client.HGetAll(ctx, seeder.keys.meta).Result()
		if err != nil {
			t.Fatalf("HGetAll meta: %v", err)
		}
		want := map[string]int64{"stream": 0, "scheduled": 0, "dlq": 0}
		for _, raw := range allMeta {
			var m redisMessageMeta
			_ = json.Unmarshal([]byte(raw), &m)
			want[m.Bucket] += m.PayloadBytes
		}
		for _, bucket := range []string{"stream", "scheduled", "dlq"} {
			if got := getRedisBucketBytes(t, seeder, bucket); got != want[bucket] {
				t.Fatalf("final bucket %s byte mismatch: got=%d want=%d", bucket, got, want[bucket])
			}
		}
	})

	// 3. Genuine partial-state recovery STILL atomically invalidates a tainted active generation,
	//    while the interrupted healthy owner cooperatively converges without failing or superseding!
	t.Run("tainted_generation_invalidated_while_peer_converges", func(t *testing.T) {
		ns := uniqueTestNamespace(t, "rt05i_taint")
		b1 := newTestRedisBuffer(t, u, ns, RedisBufferOptions{
			ReadyCapacity:     1000,
			ScheduledCapacity: 1000,
			ClaimMinIdle:      5 * time.Second,
			PromoteInterval:   10 * time.Minute,
		})
		b2 := newTestRedisBuffer(t, u, ns, RedisBufferOptions{
			ReadyCapacity:     1000,
			ScheduledCapacity: 1000,
			ClaimMinIdle:      5 * time.Second,
			PromoteInterval:   10 * time.Minute,
		})

		// Seed 130 scheduled messages (multiple chunks) so b1 has work to pause mid-sweep.
		var wantSched int64
		for i := 0; i < 130; i++ {
			id := fmt.Sprintf("taint_sched_%03d", i)
			sm := sampleTestMsg(id, 160)
			sm.SendAt = time.Now().UTC().Add(time.Hour)
			if err := b1.Enqueue(ctx, sm); err != nil {
				t.Fatalf("seed sched %d: %v", i, err)
			}
			rawM, _ := b1.client.HGet(ctx, b1.keys.meta, id).Result()
			var m redisMessageMeta
			_ = json.Unmarshal([]byte(rawM), &m)
			wantSched += m.PayloadBytes
		}

		b1Paused := make(chan struct{})
		releaseB1 := make(chan struct{})
		var b1PauseOnce sync.Once
		b1Done := make(chan error, 1)
		go func() {
			_, err := b1.reconcileBytesWithHooks(ctx, true, nil, func(_ int, _ time.Duration) {
				b1PauseOnce.Do(func() {
					close(b1Paused)
					<-releaseB1
				})
			})
			b1Done <- err
		}()

		<-b1Paused
		taintedGen, _ := b1.client.HGet(ctx, b1.keys.bytes, "recon_gen").Int64()

		// Inject a genuinely tainted partial ready enqueue during taintedGen (after barrier_add, before HSET meta)!
		partialMsg := sampleTestMsg("taint_partial_ready", 512)
		rawP, _ := json.Marshal(&redisContentPayload{
			ID: partialMsg.ID, From: partialMsg.From, To: partialMsg.To,
			Subject: partialMsg.Subject, Text: partialMsg.Text, EnqueuedAt: time.Now().UTC(),
		})
		pLen := int64(len(rawP))
		_ = b2.client.HSet(ctx, b2.keys.payloads, partialMsg.ID, string(rawP)).Err()
		_, err := b2.client.XAdd(ctx, &redis.XAddArgs{
			Stream: b2.keys.stream,
			Values: map[string]any{"id": partialMsg.ID},
		}).Result()
		if err != nil {
			close(releaseB1)
			t.Fatalf("XAdd partial: %v", err)
		}
		_ = b2.client.HIncrBy(ctx, b2.keys.bytes, "acc_stream", pLen).Err()

		// b2 recovers partial enqueue via Dequeue() -> MUST invalidate taintedGen and establish exact bytes!
		got, err := b2.Dequeue(ctx)
		if err != nil || got.ID != partialMsg.ID {
			close(releaseB1)
			t.Fatalf("b2 Dequeue partial: msg=%+v err=%v", got, err)
		}
		// Release b1: its next chunk sees -1 (taintedGen invalidated), and b1 cooperatively converges!
		close(releaseB1)
		if err := <-b1Done; err != nil {
			t.Fatalf("b1 failed to converge after tainted generation invalidation: %v", err)
		}

		completedGen, _ := b2.client.HGet(ctx, b2.keys.bytes, "recon_completed_gen").Int64()
		if completedGen <= taintedGen {
			t.Fatalf("expected taintedGen=%d to be invalidated and replaced by clean completed gen > %d, got %d",
				taintedGen, taintedGen, completedGen)
		}
		if gotStream := getRedisBucketBytes(t, b2, "stream"); gotStream != pLen {
			t.Fatalf("expected exact stream bytes=%d (no double-count/undercount), got %d", pLen, gotStream)
		}
		if gotSched := getRedisBucketBytes(t, b2, "scheduled"); gotSched != wantSched {
			t.Fatalf("expected exact scheduled bytes=%d, got %d", wantSched, gotSched)
		}
		_ = b2.Ack(ctx, got.ReceiptID())
	})

	// 4. Crashed sweep owner lease expiry takeover + zombie owner fencing (-1).
	t.Run("crashed_owner_lease_expiry_takeover_and_zombie_fencing", func(t *testing.T) {
		ns := uniqueTestNamespace(t, "rt05i_crash")
		b1 := newTestRedisBuffer(t, u, ns, RedisBufferOptions{
			ClaimMinIdle:    5 * time.Second,
			PromoteInterval: 10 * time.Minute,
		})
		b2 := newTestRedisBuffer(t, u, ns, RedisBufferOptions{
			ClaimMinIdle:    5 * time.Second,
			PromoteInterval: 10 * time.Minute,
		})
		b2.reconLeaseTTL = 250 * time.Millisecond

		msg := sampleTestMsg("crash_takeover_msg", 320)
		if err := b1.Enqueue(ctx, msg); err != nil {
			t.Fatalf("Enqueue: %v", err)
		}
		rawM, _ := b1.client.HGet(ctx, b1.keys.meta, msg.ID).Result()
		var m redisMessageMeta
		_ = json.Unmarshal([]byte(rawM), &m)
		_ = b1.client.HSet(ctx, b1.keys.bytes, "stream", "999999").Err()

		// Simulate b1 acquiring sweep lease (250ms TTL) and abandoning/stalling it (no chunks, no abort).
		startRes, err := reconcileBytesScript.Run(ctx, b1.client,
			[]string{b1.keys.meta, b1.keys.bytes},
			"start", b1.consumerName, int64(250),
		).Int64Slice()
		if err != nil || len(startRes) < 2 || startRes[0] != 1 {
			t.Fatalf("simulated stalled owner start: res=%v err=%v", startRes, err)
		}
		deadGen := startRes[1]

		// b2 waits cleanly for the 250ms lease to expire (does NOT prematurely supersede), takes over, and repairs!
		t0 := time.Now()
		repaired, err := b2.reconcileBytes(ctx, true)
		elapsed := time.Since(t0)
		if err != nil || !repaired {
			t.Fatalf("expected b2 lease-expiry takeover to repair bytes: repaired=%v err=%v", repaired, err)
		}
		if elapsed < 200*time.Millisecond {
			t.Fatalf("b2 superseded crashed owner before leaseTTL elapsed! elapsed=%v", elapsed)
		}
		if gotB := getRedisBucketBytes(t, b2, "stream"); gotB != m.PayloadBytes {
			t.Fatalf("expected stream bytes=%d after takeover, got %d", m.PayloadBytes, gotB)
		}

		// Zombie b1 wakes up and attempts chunk/finish on deadGen -> BOTH MUST be fenced out (-1)!
		if zChunk, err := reconcileBytesScript.Run(ctx, b1.client,
			[]string{b1.keys.meta, b1.keys.bytes},
			"chunk", deadGen, b1.consumerName, msg.ID,
		).Int64(); err != nil || zChunk != -1 {
			t.Fatalf("expected zombie chunk to return -1, got %d err=%v", zChunk, err)
		}
		if zFinish, err := reconcileBytesScript.Run(ctx, b1.client,
			[]string{b1.keys.meta, b1.keys.bytes},
			"finish", deadGen, b1.consumerName,
		).Int64(); err != nil || zFinish != -1 {
			t.Fatalf("expected zombie finish to return -1, got %d err=%v", zFinish, err)
		}
		if gotB := getRedisBucketBytes(t, b2, "stream"); gotB != m.PayloadBytes {
			t.Fatalf("zombie altered stream bytes: got=%d want=%d", gotB, m.PayloadBytes)
		}
	})
}

// TestRedisBuffer_DeletionBarrierFailureRecovery_RT05j verifies Gate 1 Rev 6's failure-safe
// two-phase deletion barrier (barrier_del_begin -> delete -> barrier_del_commit) across all
// three terminal deletion scripts (ackStreamScript, cancelScheduledScript, purgeDLQScript)
// and two independent RedisBuffer instances:
//  1. Real mid-script Redis Lua aborts right at barrier_del_commit AFTER payload, queue ref,
//     and metadata have already been deleted (no rollback in Redis) leave recon_del_dirty > 0
//     so the active sweep refuses to commit (-1) and restarts cleanly.
//  2. Valid-integer stale acc_<bucket> prefixes (simulating abort right before acc_<bucket> -b)
//     are also rejected solely via recon_del_dirty > 0, never committing overstated totals.
//  3. Pre-payload and pre-meta failures (the opposite side of the transition) never understate
//     or overstate totals after recovery and repeated reconciliation across both instances.
func TestRedisBuffer_DeletionBarrierFailureRecovery_RT05j(t *testing.T) {
	u := requireTestRedisURL(t)
	ctx := context.Background()

	readPayloadBytes := func(t *testing.T, b *RedisBuffer, id string) int64 {
		t.Helper()
		raw, err := b.client.HGet(ctx, b.keys.meta, id).Result()
		if err != nil {
			t.Fatalf("HGet meta %s: %v", id, err)
		}
		var m redisMessageMeta
		if err := json.Unmarshal([]byte(raw), &m); err != nil {
			t.Fatalf("unmarshal meta %s: %v", id, err)
		}
		return m.PayloadBytes
	}

	assertRepeatedExact := func(t *testing.T, b1, b2 *RedisBuffer, bucket string, want int64) {
		t.Helper()
		if _, err := b1.Reconcile(ctx); err != nil {
			t.Fatalf("b1.Reconcile: %v", err)
		}
		if got := getRedisBucketBytes(t, b1, bucket); got != want {
			t.Fatalf("after b1.Reconcile bucket %s bytes=%d want=%d", bucket, got, want)
		}
		if dirty, _ := b1.client.HGet(ctx, b1.keys.bytes, "recon_del_dirty").Int64(); dirty != 0 {
			t.Fatalf("expected recon_del_dirty=0 after recovery, got %d", dirty)
		}
		// Repeated reconciliations across BOTH independent instances must remain exact with 0 drift!
		rep2, err := b2.Reconcile(ctx)
		if err != nil {
			t.Fatalf("b2.Reconcile: %v", err)
		}
		if rep2["bytes_reconciled"] != 0 {
			t.Fatalf("expected zero drift on b2 repeat Reconcile, got %+v", rep2)
		}
		rep3, err := b1.Reconcile(ctx)
		if err != nil {
			t.Fatalf("b1 second Reconcile: %v", err)
		}
		if rep3["bytes_reconciled"] != 0 {
			t.Fatalf("expected zero drift on b1 second Reconcile, got %+v", rep3)
		}
		if got := getRedisBucketBytes(t, b2, bucket); got != want {
			t.Fatalf("after repeated Reconcile bucket %s bytes=%d want=%d", bucket, got, want)
		}
	}

	// 1. Ack (ackStreamScript): real mid-script barrier failure + valid-integer stale acc_stream across 2 instances.
	t.Run("ack_stream_barrier_failure_two_instances", func(t *testing.T) {
		ns := uniqueTestNamespace(t, "rt05j_ack")
		b1 := newTestRedisBuffer(t, u, ns, RedisBufferOptions{
			ClaimMinIdle:    5 * time.Second,
			PromoteInterval: 10 * time.Minute,
		})
		b2 := newTestRedisBuffer(t, u, ns, RedisBufferOptions{
			ClaimMinIdle:    5 * time.Second,
			PromoteInterval: 10 * time.Minute,
		})

		// Part A: Trigger REAL unmodified ackStreamScript abort right at barrier_del_commit (acc_stream -b)
		// AFTER barrier_del_begin, HDEL payloads, XACK, XDEL, and HDEL meta have ALL executed!
		mDel := sampleTestMsg("ack_fail_del", 420)
		mKeep := sampleTestMsg("ack_fail_keep", 310)
		if err := b1.Enqueue(ctx, mDel); err != nil {
			t.Fatalf("Enqueue mDel: %v", err)
		}
		if err := b1.Enqueue(ctx, mKeep); err != nil {
			t.Fatalf("Enqueue mKeep: %v", err)
		}
		bDel := readPayloadBytes(t, b1, mDel.ID)
		bKeep := readPayloadBytes(t, b1, mKeep.ID)

		gotDel, err := b2.Dequeue(ctx)
		if err != nil || gotDel.ID != mDel.ID {
			t.Fatalf("b2.Dequeue mDel: msg=%+v err=%v", gotDel, err)
		}

		// b1 starts active sweep and sweeps BOTH messages so rg == gen1 and acc_stream == bDel + bKeep.
		startRes, err := reconcileBytesScript.Run(ctx, b1.client,
			[]string{b1.keys.meta, b1.keys.bytes},
			"start", b1.consumerName, int64(15000),
		).Int64Slice()
		if err != nil || len(startRes) < 2 || startRes[0] != 1 {
			t.Fatalf("start sweep: res=%v err=%v", startRes, err)
		}
		gen1 := startRes[1]
		if swept, err := reconcileBytesScript.Run(ctx, b1.client,
			[]string{b1.keys.meta, b1.keys.bytes},
			"chunk", gen1, b1.consumerName, mDel.ID, mKeep.ID,
		).Int64(); err != nil || swept != 2 {
			t.Fatalf("chunk gen1: swept=%d err=%v", swept, err)
		}

		// Inject a real Redis command fault on acc_stream so ackStreamScript executes Steps 1..5
		// and aborts inside Lua at the exact barrier_del_commit HINCRBY acc_stream -b!
		_ = b1.client.HSet(ctx, b1.keys.bytes, "acc_stream", "corrupt_non_int").Err()

		ackErr := b2.Ack(ctx, gotDel.ReceiptID())
		if ackErr == nil || !strings.Contains(ackErr.Error(), "not an integer") {
			t.Fatalf("expected real mid-script Lua error at barrier_del_commit, got err=%v", ackErr)
		}
		// Prove preceding destructive mutations ALREADY committed without rollback AND recon_del_dirty == 1!
		if ex, _ := b1.client.HExists(ctx, b1.keys.payloads, mDel.ID).Result(); ex {
			t.Fatalf("expected payloads[%s] already deleted before barrier failure", mDel.ID)
		}
		if ex, _ := b1.client.HExists(ctx, b1.keys.meta, mDel.ID).Result(); ex {
			t.Fatalf("expected meta[%s] already deleted before barrier failure", mDel.ID)
		}
		if dirty, _ := b1.client.HGet(ctx, b1.keys.bytes, "recon_del_dirty").Int64(); dirty != 1 {
			t.Fatalf("expected recon_del_dirty=1 after mid-script barrier failure, got %d", dirty)
		}

		// Active sweep gen1 MUST refuse to finish (-2), invalidate itself, and PRESERVE recon_del_dirty=1!
		if fin, err := reconcileBytesScript.Run(ctx, b1.client,
			[]string{b1.keys.meta, b1.keys.bytes},
			"finish", gen1, b1.consumerName,
		).Int64(); err != nil || fin != -2 {
			t.Fatalf("expected tainted gen1 finish to return -2, got %d err=%v", fin, err)
		}
		if dirtyAfter, _ := b1.client.HGet(ctx, b1.keys.bytes, "recon_del_dirty").Int64(); dirtyAfter != 1 {
			t.Fatalf("expected finish(-2) to preserve recon_del_dirty=1 until cleanup, got %d", dirtyAfter)
		}

		// Recover and verify exact bytes across BOTH instances + repeated reconciliations!
		assertRepeatedExact(t, b1, b2, "stream", bKeep)

		// Part B: Valid-integer stale acc_stream (overstated by +bDel2) while b1 is live mid-sweep!
		mDel2 := sampleTestMsg("ack_stale_del2", 500)
		if err := b2.Enqueue(ctx, mDel2); err != nil {
			t.Fatalf("Enqueue mDel2: %v", err)
		}
		bDel2 := readPayloadBytes(t, b2, mDel2.ID)
		// Dequeue mKeep + mDel2 so we have mDel2's stream ID in PEL.
		gotKeep, err := b1.Dequeue(ctx)
		if err != nil || gotKeep.ID != mKeep.ID {
			t.Fatalf("Dequeue mKeep: %+v err=%v", gotKeep, err)
		}
		gotDel2, err := b2.Dequeue(ctx)
		if err != nil || gotDel2.ID != mDel2.ID {
			t.Fatalf("Dequeue mDel2: %+v err=%v", gotDel2, err)
		}

		b1Mid := make(chan struct{})
		releaseB1 := make(chan struct{})
		var once sync.Once
		b1ErrCh := make(chan error, 1)
		// Custom 2-page scanFn ensures mDel2 is swept into valid-integer acc_stream in chunk #1 before pause!
		go func() {
			_, err := b1.reconcileBytesWithHooks(ctx, true,
				func(ctx context.Context, cursor uint64, _ int64) ([]string, uint64, error) {
					if cursor == 0 {
						raw, rErr := b1.client.HGet(ctx, b1.keys.meta, mDel2.ID).Result()
						if rErr != nil {
							return nil, 1, nil
						}
						return []string{mDel2.ID, raw}, 1, nil
					}
					raw, rErr := b1.client.HGet(ctx, b1.keys.meta, mKeep.ID).Result()
					if rErr != nil {
						return nil, 0, nil
					}
					return []string{mKeep.ID, raw}, 0, nil
				},
				func(_ int, _ time.Duration) {
					once.Do(func() {
						close(b1Mid)
						<-releaseB1
					})
				},
			)
			b1ErrCh <- err
		}()

		<-b1Mid
		taintedGen, _ := b1.client.HGet(ctx, b1.keys.bytes, "recon_gen").Int64()
		// Confirm acc_stream is a VALID integer currently containing bDel2!
		if accVal, err := b1.client.HGet(ctx, b1.keys.bytes, "acc_stream").Int64(); err != nil || accVal != bDel2 {
			close(releaseB1)
			t.Fatalf("expected valid-integer acc_stream=%d mid-sweep, got %d err=%v", bDel2, accVal, err)
		}
		// Simulate abort right after HDEL meta, right BEFORE barrier_del_commit decrements valid-integer acc_stream!
		_ = b2.client.HIncrBy(ctx, b2.keys.bytes, "recon_del_dirty", 1).Err()
		_ = b2.client.HDel(ctx, b2.keys.payloads, mDel2.ID).Err()
		_ = b2.client.XAck(ctx, b2.keys.stream, b2.group, gotDel2.AckToken).Err()
		_ = b2.client.XDel(ctx, b2.keys.stream, gotDel2.AckToken).Err()
		_ = b2.client.HDel(ctx, b2.keys.meta, mDel2.ID).Err()
		// Note: bytes["stream"] is still bKeep+bDel2 and valid-integer acc_stream still holds +bDel2!

		// Release b1: chunk #2 sees recon_del_dirty==1, refuses to commit overstated acc_stream,
		// invalidates taintedGen, starts a clean sweep, and commits exact bKeep!
		close(releaseB1)
		if err := <-b1ErrCh; err != nil {
			t.Fatalf("b1 sweep failed to recover from valid-integer stale acc_stream: %v", err)
		}
		if compGen, _ := b1.client.HGet(ctx, b1.keys.bytes, "recon_completed_gen").Int64(); compGen <= taintedGen {
			t.Fatalf("expected taintedGen=%d to be invalidated (completedGen > %d), got %d", taintedGen, taintedGen, compGen)
		}
		if gotB := getRedisBucketBytes(t, b1, "stream"); gotB != bKeep {
			t.Fatalf("expected exact stream bytes=%d (not overstated %d), got %d", bKeep, bKeep+bDel2, gotB)
		}
		assertRepeatedExact(t, b1, b2, "stream", bKeep)
		_ = b1.Ack(ctx, gotKeep.ReceiptID())
		_ = bDel
	})

	// 2. Scheduled cancellation (cancelScheduledScript): real mid-script barrier failure + valid-integer stale acc_scheduled.
	t.Run("cancel_scheduled_barrier_failure_two_instances", func(t *testing.T) {
		ns := uniqueTestNamespace(t, "rt05j_cancel")
		b1 := newTestRedisBuffer(t, u, ns, RedisBufferOptions{
			ClaimMinIdle:    5 * time.Second,
			PromoteInterval: 10 * time.Minute,
		})
		b2 := newTestRedisBuffer(t, u, ns, RedisBufferOptions{
			ClaimMinIdle:    5 * time.Second,
			PromoteInterval: 10 * time.Minute,
		})

		// Part A: Real unmodified cancelScheduledScript abort right at barrier_del_commit!
		sDel := sampleTestMsg("sched_cancel_del", 360)
		sDel.SendAt = time.Now().UTC().Add(time.Hour)
		sKeep := sampleTestMsg("sched_cancel_keep", 280)
		sKeep.SendAt = time.Now().UTC().Add(time.Hour)
		if err := b1.Enqueue(ctx, sDel); err != nil {
			t.Fatalf("Enqueue sDel: %v", err)
		}
		if err := b1.Enqueue(ctx, sKeep); err != nil {
			t.Fatalf("Enqueue sKeep: %v", err)
		}
		bKeep := readPayloadBytes(t, b1, sKeep.ID)

		startRes, err := reconcileBytesScript.Run(ctx, b1.client,
			[]string{b1.keys.meta, b1.keys.bytes},
			"start", b1.consumerName, int64(15000),
		).Int64Slice()
		if err != nil || len(startRes) < 2 || startRes[0] != 1 {
			t.Fatalf("start sweep: res=%v err=%v", startRes, err)
		}
		gen1 := startRes[1]
		if swept, err := reconcileBytesScript.Run(ctx, b1.client,
			[]string{b1.keys.meta, b1.keys.bytes},
			"chunk", gen1, b1.consumerName, sDel.ID, sKeep.ID,
		).Int64(); err != nil || swept != 2 {
			t.Fatalf("chunk gen1: swept=%d err=%v", swept, err)
		}

		// Corrupt acc_scheduled so unmodified cancelScheduledScript deletes payload+delayed+meta then aborts at barrier_del_commit!
		_ = b1.client.HSet(ctx, b1.keys.bytes, "acc_scheduled", "corrupt_non_int").Err()

		cancelErr := b2.Ack(ctx, sDel.ID)
		if cancelErr == nil || !strings.Contains(cancelErr.Error(), "not an integer") {
			t.Fatalf("expected real mid-script Lua error on cancelScheduledScript barrier_del_commit, got err=%v", cancelErr)
		}
		if ex, _ := b1.client.HExists(ctx, b1.keys.payloads, sDel.ID).Result(); ex {
			t.Fatalf("expected payloads[%s] already deleted", sDel.ID)
		}
		if _, zErr := b1.client.ZScore(ctx, b1.keys.delayed, sDel.ID).Result(); !errors.Is(zErr, redis.Nil) {
			t.Fatalf("expected delayed[%s] already removed, zErr=%v", sDel.ID, zErr)
		}
		if ex, _ := b1.client.HExists(ctx, b1.keys.meta, sDel.ID).Result(); ex {
			t.Fatalf("expected meta[%s] already deleted", sDel.ID)
		}
		if dirty, _ := b1.client.HGet(ctx, b1.keys.bytes, "recon_del_dirty").Int64(); dirty != 1 {
			t.Fatalf("expected recon_del_dirty=1, got %d", dirty)
		}
		if fin, err := reconcileBytesScript.Run(ctx, b1.client,
			[]string{b1.keys.meta, b1.keys.bytes},
			"finish", gen1, b1.consumerName,
		).Int64(); err != nil || fin != -2 {
			t.Fatalf("expected tainted gen1 finish to return -2, got %d err=%v", fin, err)
		}
		if dirtyAfter, _ := b1.client.HGet(ctx, b1.keys.bytes, "recon_del_dirty").Int64(); dirtyAfter != 1 {
			t.Fatalf("expected finish(-2) to preserve recon_del_dirty=1, got %d", dirtyAfter)
		}
		assertRepeatedExact(t, b1, b2, "scheduled", bKeep)

		// Part B: Valid-integer stale acc_scheduled prefix (after HDEL meta, before acc_scheduled -b).
		sDel2 := sampleTestMsg("sched_cancel_del2", 440)
		sDel2.SendAt = time.Now().UTC().Add(time.Hour)
		if err := b2.Enqueue(ctx, sDel2); err != nil {
			t.Fatalf("Enqueue sDel2: %v", err)
		}
		startRes2, err := reconcileBytesScript.Run(ctx, b1.client,
			[]string{b1.keys.meta, b1.keys.bytes},
			"start", b1.consumerName, int64(15000),
		).Int64Slice()
		if err != nil || len(startRes2) < 2 || startRes2[0] != 1 {
			t.Fatalf("start sweep 2: res=%v err=%v", startRes2, err)
		}
		gen2 := startRes2[1]
		if swept, err := reconcileBytesScript.Run(ctx, b1.client,
			[]string{b1.keys.meta, b1.keys.bytes},
			"chunk", gen2, b1.consumerName, sKeep.ID, sDel2.ID,
		).Int64(); err != nil || swept != 2 {
			t.Fatalf("chunk gen2: swept=%d err=%v", swept, err)
		}
		// Simulate abort right before acc_scheduled -b (acc_scheduled remains a valid overstated integer!).
		_ = b2.client.HIncrBy(ctx, b2.keys.bytes, "recon_del_dirty", 1).Err()
		_ = b2.client.HDel(ctx, b2.keys.payloads, sDel2.ID).Err()
		_ = b2.client.ZRem(ctx, b2.keys.delayed, sDel2.ID).Err()
		_ = b2.client.HDel(ctx, b2.keys.meta, sDel2.ID).Err()

		if fin2, err := reconcileBytesScript.Run(ctx, b1.client,
			[]string{b1.keys.meta, b1.keys.bytes},
			"finish", gen2, b1.consumerName,
		).Int64(); err != nil || fin2 != -2 {
			t.Fatalf("expected valid-integer stale gen2 finish to return -2, got %d err=%v", fin2, err)
		}
		if dirtyAfter2, _ := b1.client.HGet(ctx, b1.keys.bytes, "recon_del_dirty").Int64(); dirtyAfter2 != 1 {
			t.Fatalf("expected finish(-2) to preserve recon_del_dirty=1, got %d", dirtyAfter2)
		}
		// b2 recovers cleanly and neither sDel nor sDel2 is ever resurrected!
		assertRepeatedExact(t, b2, b1, "scheduled", bKeep)
		if _, zErr := b1.client.ZScore(ctx, b1.keys.delayed, sDel2.ID).Result(); !errors.Is(zErr, redis.Nil) {
			t.Fatalf("cancelled message %s was resurrected!", sDel2.ID)
		}
	})

	// 3. DLQ purge (purgeDLQScript): real mid-script barrier failure + valid-integer stale acc_dlq across 2 instances.
	t.Run("purge_dlq_barrier_failure_two_instances", func(t *testing.T) {
		ns := uniqueTestNamespace(t, "rt05j_purge")
		b1 := newTestRedisBuffer(t, u, ns, RedisBufferOptions{
			ClaimMinIdle:    5 * time.Second,
			PromoteInterval: 10 * time.Minute,
		})
		b2 := newTestRedisBuffer(t, u, ns, RedisBufferOptions{
			ClaimMinIdle:    5 * time.Second,
			PromoteInterval: 10 * time.Minute,
		})

		sendToDLQ := func(id string, size int) (DLQEntry, int64) {
			if err := b1.Enqueue(ctx, sampleTestMsg(id, size)); err != nil {
				t.Fatalf("Enqueue %s: %v", id, err)
			}
			pb := readPayloadBytes(t, b1, id)
			m, err := b1.Dequeue(ctx)
			if err != nil || m.ID != id {
				t.Fatalf("Dequeue %s: msg=%+v err=%v", id, m, err)
			}
			if err := b1.Nack(ctx, m.ReceiptID(), MarkPermanent(errors.New("550 perm"))); !IsPermanent(err) {
				t.Fatalf("Nack perm %s: %v", id, err)
			}
			entries, err := b1.ListDLQ(ctx, 20)
			if err != nil {
				t.Fatalf("ListDLQ: %v", err)
			}
			for _, e := range entries {
				if e.MessageID == id {
					return e, pb
				}
			}
			t.Fatalf("DLQ entry not found for %s", id)
			return DLQEntry{}, 0
		}

		// Part A: Real unmodified purgeDLQScript abort right at barrier_del_commit!
		dDel, _ := sendToDLQ("dlq_purge_del", 380)
		dKeep, bKeep := sendToDLQ("dlq_purge_keep", 290)

		startRes, err := reconcileBytesScript.Run(ctx, b1.client,
			[]string{b1.keys.meta, b1.keys.bytes},
			"start", b1.consumerName, int64(15000),
		).Int64Slice()
		if err != nil || len(startRes) < 2 || startRes[0] != 1 {
			t.Fatalf("start sweep: res=%v err=%v", startRes, err)
		}
		gen1 := startRes[1]
		if swept, err := reconcileBytesScript.Run(ctx, b1.client,
			[]string{b1.keys.meta, b1.keys.bytes},
			"chunk", gen1, b1.consumerName, dDel.MessageID, dKeep.MessageID,
		).Int64(); err != nil || swept != 2 {
			t.Fatalf("chunk gen1: swept=%d err=%v", swept, err)
		}

		// Inject real Redis command fault right at acc_dlq!
		_ = b1.client.HSet(ctx, b1.keys.bytes, "acc_dlq", "corrupt_non_int").Err()

		purgeErr := b2.PurgeDLQEntry(ctx, dDel.DLQStreamID)
		if purgeErr == nil || !strings.Contains(purgeErr.Error(), "not an integer") {
			t.Fatalf("expected real mid-script Lua error on purgeDLQScript barrier_del_commit, got err=%v", purgeErr)
		}
		if ex, _ := b1.client.HExists(ctx, b1.keys.payloads, dDel.MessageID).Result(); ex {
			t.Fatalf("expected payloads[%s] already deleted", dDel.MessageID)
		}
		if ex, _ := b1.client.HExists(ctx, b1.keys.meta, dDel.MessageID).Result(); ex {
			t.Fatalf("expected meta[%s] already deleted", dDel.MessageID)
		}
		if dirty, _ := b1.client.HGet(ctx, b1.keys.bytes, "recon_del_dirty").Int64(); dirty != 1 {
			t.Fatalf("expected recon_del_dirty=1, got %d", dirty)
		}
		if fin, err := reconcileBytesScript.Run(ctx, b1.client,
			[]string{b1.keys.meta, b1.keys.bytes},
			"finish", gen1, b1.consumerName,
		).Int64(); err != nil || fin != -2 {
			t.Fatalf("expected tainted gen1 finish to return -2, got %d err=%v", fin, err)
		}
		if dirtyAfter, _ := b1.client.HGet(ctx, b1.keys.bytes, "recon_del_dirty").Int64(); dirtyAfter != 1 {
			t.Fatalf("expected finish(-2) to preserve recon_del_dirty=1, got %d", dirtyAfter)
		}
		assertRepeatedExact(t, b1, b2, "dlq", bKeep)

		// Part B: Valid-integer stale acc_dlq prefix (after HDEL meta, before acc_dlq -b) across 2 instances.
		dDel2, _ := sendToDLQ("dlq_purge_del2", 460)
		startRes2, err := reconcileBytesScript.Run(ctx, b1.client,
			[]string{b1.keys.meta, b1.keys.bytes},
			"start", b1.consumerName, int64(15000),
		).Int64Slice()
		if err != nil || len(startRes2) < 2 || startRes2[0] != 1 {
			t.Fatalf("start sweep 2: res=%v err=%v", startRes2, err)
		}
		gen2 := startRes2[1]
		if swept, err := reconcileBytesScript.Run(ctx, b1.client,
			[]string{b1.keys.meta, b1.keys.bytes},
			"chunk", gen2, b1.consumerName, dKeep.MessageID, dDel2.MessageID,
		).Int64(); err != nil || swept != 2 {
			t.Fatalf("chunk gen2: swept=%d err=%v", swept, err)
		}
		_ = b2.client.HIncrBy(ctx, b2.keys.bytes, "recon_del_dirty", 1).Err()
		_ = b2.client.HDel(ctx, b2.keys.payloads, dDel2.MessageID).Err()
		_ = b2.client.XDel(ctx, b2.keys.dlq, dDel2.DLQStreamID).Err()
		_ = b2.client.HDel(ctx, b2.keys.meta, dDel2.MessageID).Err()

		// b2 starting a fresh reconciliation sees dirty==1 on gen2 and takes over immediately!
		assertRepeatedExact(t, b2, b1, "dlq", bKeep)
		// Stale owner b1 is fenced out on finish(gen2) (-1) and cannot overwrite exact bytes!
		if fin2, err := reconcileBytesScript.Run(ctx, b1.client,
			[]string{b1.keys.meta, b1.keys.bytes},
			"finish", gen2, b1.consumerName,
		).Int64(); err != nil || fin2 != -1 {
			t.Fatalf("expected stale tainted gen2 finish to return -1, got %d err=%v", fin2, err)
		}
		if got := getRedisBucketBytes(t, b1, "dlq"); got != bKeep {
			t.Fatalf("stale owner altered dlq bytes: got=%d want=%d", got, bKeep)
		}
	})

	// 4. Opposite sides of the deletion transition (abort after recon_del_dirty+1 BEFORE HDEL payloads,
	//    and abort AFTER HDEL payloads + queue removal BEFORE HDEL meta) across two instances.
	t.Run("pre_payload_and_pre_meta_deletion_aborts_never_understate_or_overstate", func(t *testing.T) {
		ns := uniqueTestNamespace(t, "rt05j_bothsides")
		b1 := newTestRedisBuffer(t, u, ns, RedisBufferOptions{
			ClaimMinIdle:    5 * time.Second,
			PromoteInterval: 10 * time.Minute,
		})
		b2 := newTestRedisBuffer(t, u, ns, RedisBufferOptions{
			ClaimMinIdle:    5 * time.Second,
			PromoteInterval: 10 * time.Minute,
		})

		// Case 4A: Abort right after barrier_del_begin (recon_del_dirty=1), BEFORE HDEL payloads!
		// Message is STILL ALIVE -> active sweep MUST invalidate and clean sweep MUST count it (never understated)!
		mAlive := sampleTestMsg("alive_pre_hdel", 330)
		if err := b1.Enqueue(ctx, mAlive); err != nil {
			t.Fatalf("Enqueue mAlive: %v", err)
		}
		bAlive := readPayloadBytes(t, b1, mAlive.ID)

		startRes, err := reconcileBytesScript.Run(ctx, b1.client,
			[]string{b1.keys.meta, b1.keys.bytes},
			"start", b1.consumerName, int64(15000),
		).Int64Slice()
		if err != nil || len(startRes) < 2 || startRes[0] != 1 {
			t.Fatalf("start sweep 4A: res=%v err=%v", startRes, err)
		}
		gen4A := startRes[1]
		if swept, err := reconcileBytesScript.Run(ctx, b1.client,
			[]string{b1.keys.meta, b1.keys.bytes},
			"chunk", gen4A, b1.consumerName, mAlive.ID,
		).Int64(); err != nil || swept != 1 {
			t.Fatalf("chunk 4A: swept=%d err=%v", swept, err)
		}
		// Simulate failure right after barrier_del_begin (recon_del_dirty=1), before any deletion executed.
		_ = b2.client.HIncrBy(ctx, b2.keys.bytes, "recon_del_dirty", 1).Err()

		if fin, err := reconcileBytesScript.Run(ctx, b1.client,
			[]string{b1.keys.meta, b1.keys.bytes},
			"finish", gen4A, b1.consumerName,
		).Int64(); err != nil || fin != -2 {
			t.Fatalf("expected gen4A finish to return -2 on dirty=1, got %d err=%v", fin, err)
		}
		assertRepeatedExact(t, b2, b1, "stream", bAlive)
		// Prove mAlive is still intact and deliverable!
		gotAlive, err := b2.Dequeue(ctx)
		if err != nil || gotAlive.ID != mAlive.ID || len(gotAlive.Text) != 330 {
			t.Fatalf("expected mAlive deliverable, got %+v err=%v", gotAlive, err)
		}
		if err := b2.Ack(ctx, gotAlive.ReceiptID()); err != nil {
			t.Fatalf("Ack mAlive: %v", err)
		}

		// Case 4B: Abort AFTER barrier_del_begin + HDEL payloads + ZREM delayed, BEFORE HDEL meta!
		// Orphan metadata tombstone remains -> gen4B refuses to commit, Reconcile cleans tombstone and commits exact bKeep!
		sKeep := sampleTestMsg("sched_4b_keep", 250)
		sKeep.SendAt = time.Now().UTC().Add(time.Hour)
		sHalf := sampleTestMsg("sched_4b_half", 410)
		sHalf.SendAt = time.Now().UTC().Add(time.Hour)
		if err := b1.Enqueue(ctx, sKeep); err != nil {
			t.Fatalf("Enqueue sKeep: %v", err)
		}
		if err := b1.Enqueue(ctx, sHalf); err != nil {
			t.Fatalf("Enqueue sHalf: %v", err)
		}
		bKeep := readPayloadBytes(t, b1, sKeep.ID)

		startResB, err := reconcileBytesScript.Run(ctx, b1.client,
			[]string{b1.keys.meta, b1.keys.bytes},
			"start", b1.consumerName, int64(15000),
		).Int64Slice()
		if err != nil || len(startResB) < 2 || startResB[0] != 1 {
			t.Fatalf("start sweep 4B: res=%v err=%v", startResB, err)
		}
		gen4B := startResB[1]
		if swept, err := reconcileBytesScript.Run(ctx, b1.client,
			[]string{b1.keys.meta, b1.keys.bytes},
			"chunk", gen4B, b1.consumerName, sKeep.ID, sHalf.ID,
		).Int64(); err != nil || swept != 2 {
			t.Fatalf("chunk 4B: swept=%d err=%v", swept, err)
		}
		// Simulate abort after recon_del_dirty=1, HDEL payloads, ZREM delayed, BEFORE HDEL meta!
		_ = b2.client.HIncrBy(ctx, b2.keys.bytes, "recon_del_dirty", 1).Err()
		_ = b2.client.HDel(ctx, b2.keys.payloads, sHalf.ID).Err()
		_ = b2.client.ZRem(ctx, b2.keys.delayed, sHalf.ID).Err()

		if finB, err := reconcileBytesScript.Run(ctx, b1.client,
			[]string{b1.keys.meta, b1.keys.bytes},
			"finish", gen4B, b1.consumerName,
		).Int64(); err != nil || finB != -2 {
			t.Fatalf("expected gen4B finish to return -2 on dirty=1, got %d err=%v", finB, err)
		}
		assertRepeatedExact(t, b2, b1, "scheduled", bKeep)
		if ex, _ := b1.client.HExists(ctx, b1.keys.meta, sHalf.ID).Result(); ex {
			t.Fatalf("expected orphan meta tombstone %s to be deleted by Reconcile", sHalf.ID)
		}
	})

	// 5. Rev 7 Blocker Regression: Unrelated partial-enqueue repair (consumer Dequeue AND producer Enqueue retry)
	//    MUST NOT clear recon_del_dirty from an unfinished deletion elsewhere in the same namespace, and MUST
	//    escalate to full tombstone cleanup before committing a fresh byte sweep!
	t.Run("unrelated_partial_enqueue_repair_preserves_dirty_marker_two_instances", func(t *testing.T) {
		// 5A: Exact 7-step consumer-side scenario (Instance A partial Ack before HDEL meta; Instance B unrelated
		//     partial ready enqueue repaired via Dequeue() -> repairPartialStreamMeta() -> reconcileBytes()).
		t.Run("consumer_dequeue_repair_path", func(t *testing.T) {
			ns := uniqueTestNamespace(t, "rt05j_rev7_cons")
			b1 := newTestRedisBuffer(t, u, ns, RedisBufferOptions{
				ClaimMinIdle:    5 * time.Second,
				PromoteInterval: 10 * time.Minute,
			})
			b2 := newTestRedisBuffer(t, u, ns, RedisBufferOptions{
				ClaimMinIdle:    5 * time.Second,
				PromoteInterval: 10 * time.Minute,
			})

			// Seed mKeep and mAck, dequeue both so mKeep stays in PEL and the next stream entry is our partial enqueue.
			mKeep := sampleTestMsg("rev7_keep", 310)
			mAck := sampleTestMsg("rev7_half_ack", 470)
			if err := b1.Enqueue(ctx, mKeep); err != nil {
				t.Fatalf("Enqueue mKeep: %v", err)
			}
			if err := b1.Enqueue(ctx, mAck); err != nil {
				t.Fatalf("Enqueue mAck: %v", err)
			}
			bKeep := readPayloadBytes(t, b1, mKeep.ID)
			bAck := readPayloadBytes(t, b1, mAck.ID)

			gotKeep, err := b1.Dequeue(ctx)
			if err != nil || gotKeep.ID != mKeep.ID {
				t.Fatalf("Dequeue mKeep: %+v err=%v", gotKeep, err)
			}
			gotAck, err := b1.Dequeue(ctx)
			if err != nil || gotAck.ID != mAck.ID {
				t.Fatalf("Dequeue mAck: %+v err=%v", gotAck, err)
			}

			// Start active sweep gen1 on b1 and sweep both mKeep and mAck.
			startRes, err := reconcileBytesScript.Run(ctx, b1.client,
				[]string{b1.keys.meta, b1.keys.bytes},
				"start", b1.consumerName, int64(15000),
			).Int64Slice()
			if err != nil || len(startRes) < 2 || startRes[0] != 1 {
				t.Fatalf("start gen1: res=%v err=%v", startRes, err)
			}
			gen1 := startRes[1]
			if swept, err := reconcileBytesScript.Run(ctx, b1.client,
				[]string{b1.keys.meta, b1.keys.bytes},
				"chunk", gen1, b1.consumerName, mKeep.ID, mAck.ID,
			).Int64(); err != nil || swept != 2 {
				t.Fatalf("chunk gen1: swept=%d err=%v", swept, err)
			}

			// Step 1-2: Instance A encounters partial Ack failure AFTER deleting payload + stream entry,
			//           BEFORE deleting meta[mAck] -> recon_del_dirty == 1, orphan meta[mAck] remains!
			_ = b1.client.HIncrBy(ctx, b1.keys.bytes, "recon_del_dirty", 1).Err()
			_ = b1.client.HDel(ctx, b1.keys.payloads, mAck.ID).Err()
			_ = b1.client.XAck(ctx, b1.keys.stream, b1.group, gotAck.AckToken).Err()
			_ = b1.client.XDel(ctx, b1.keys.stream, gotAck.AckToken).Err()

			// Step 3: Instance B encounters an UNRELATED partial ready enqueue (payload + stream, NO meta).
			mEnq := sampleTestMsg("rev7_unrelated_partial_enq", 530)
			rawEnq, _ := json.Marshal(&redisContentPayload{
				ID: mEnq.ID, From: mEnq.From, To: mEnq.To,
				Subject: mEnq.Subject, Text: mEnq.Text, EnqueuedAt: time.Now().UTC(),
			})
			bEnq := int64(len(rawEnq))
			_ = b2.client.HSet(ctx, b2.keys.payloads, mEnq.ID, string(rawEnq)).Err()
			sidEnq, err := b2.client.XAdd(ctx, &redis.XAddArgs{
				Stream: b2.keys.stream,
				Values: map[string]any{"id": mEnq.ID},
			}).Result()
			if err != nil {
				t.Fatalf("XAdd mEnq: %v", err)
			}

			// Step 4-6: b2.Dequeue() repairs mEnq via repairPartialStreamMeta() -> invalidate_active_recon()
			//           MUST preserve recon_del_dirty=1 -> reconcileBytes() escalates to full tombstone
			//           cleanup (removing orphan meta[mAck]) BEFORE starting and committing the clean sweep!
			gotEnq, err := b2.Dequeue(ctx)
			if err != nil || gotEnq.ID != mEnq.ID || gotEnq.AckToken != sidEnq || len(gotEnq.Text) != 530 {
				t.Fatalf("b2.Dequeue unrelated partial enqueue: msg=%+v err=%v", gotEnq, err)
			}

			// IMMEDIATELY after b2.Dequeue() (BEFORE Ack and BEFORE any manual Reconcile!):
			//   - orphan meta[mAck] MUST be gone!
			//   - bytes.stream MUST equal exact bKeep + bEnq (NOT overstated by +bAck)!
			//   - recon_del_dirty MUST now be 0!
			if ex, _ := b2.client.HExists(ctx, b2.keys.meta, mAck.ID).Result(); ex {
				t.Fatalf("orphan meta tombstone %s survived unrelated repair + byte sweep!", mAck.ID)
			}
			wantStream := bKeep + bEnq
			if gotB := getRedisBucketBytes(t, b2, "stream"); gotB != wantStream {
				t.Fatalf("stream bytes immediately after b2.Dequeue mismatch: got=%d want=%d (overstated_with_tombstone=%d)",
					gotB, wantStream, wantStream+bAck)
			}
			if dirty, _ := b2.client.HGet(ctx, b2.keys.bytes, "recon_del_dirty").Int64(); dirty != 0 {
				t.Fatalf("expected recon_del_dirty=0 after escalated cleanup + sweep, got %d", dirty)
			}
			// Old tainted gen1 on b1 MUST be fenced out (-1)!
			if oldFin, err := reconcileBytesScript.Run(ctx, b1.client,
				[]string{b1.keys.meta, b1.keys.bytes},
				"finish", gen1, b1.consumerName,
			).Int64(); err != nil || oldFin != -1 {
				t.Fatalf("expected old gen1 finish to return -1, got %d err=%v", oldFin, err)
			}

			// Step 7: Repeated reconciliations across BOTH instances remain exact with 0 drift!
			assertRepeatedExact(t, b1, b2, "stream", wantStream)
			if err := b2.Ack(ctx, gotEnq.ReceiptID()); err != nil {
				t.Fatalf("Ack mEnq: %v", err)
			}
			if err := b1.Ack(ctx, gotKeep.ReceiptID()); err != nil {
				t.Fatalf("Ack mKeep: %v", err)
			}
			assertRepeatedExact(t, b2, b1, "stream", 0)
		})

		// 5B: Producer-side recoverPartialEnqueue() via Enqueue() retry with unrelated interrupted cancel tombstone!
		t.Run("producer_enqueue_retry_repair_path", func(t *testing.T) {
			ns := uniqueTestNamespace(t, "rt05j_rev7_prod")
			b1 := newTestRedisBuffer(t, u, ns, RedisBufferOptions{
				ClaimMinIdle:    5 * time.Second,
				PromoteInterval: 10 * time.Minute,
			})
			b2 := newTestRedisBuffer(t, u, ns, RedisBufferOptions{
				ClaimMinIdle:    5 * time.Second,
				PromoteInterval: 10 * time.Minute,
			})

			sKeep := sampleTestMsg("rev7_sched_keep", 260)
			sKeep.SendAt = time.Now().UTC().Add(time.Hour)
			sCancel := sampleTestMsg("rev7_sched_half_cancel", 490)
			sCancel.SendAt = time.Now().UTC().Add(time.Hour)
			if err := b1.Enqueue(ctx, sKeep); err != nil {
				t.Fatalf("Enqueue sKeep: %v", err)
			}
			if err := b1.Enqueue(ctx, sCancel); err != nil {
				t.Fatalf("Enqueue sCancel: %v", err)
			}
			bSchedKeep := readPayloadBytes(t, b1, sKeep.ID)
			bSchedCancel := readPayloadBytes(t, b1, sCancel.ID)

			startRes, err := reconcileBytesScript.Run(ctx, b1.client,
				[]string{b1.keys.meta, b1.keys.bytes},
				"start", b1.consumerName, int64(15000),
			).Int64Slice()
			if err != nil || len(startRes) < 2 || startRes[0] != 1 {
				t.Fatalf("start gen1: res=%v err=%v", startRes, err)
			}
			gen1 := startRes[1]
			if swept, err := reconcileBytesScript.Run(ctx, b1.client,
				[]string{b1.keys.meta, b1.keys.bytes},
				"chunk", gen1, b1.consumerName, sKeep.ID, sCancel.ID,
			).Int64(); err != nil || swept != 2 {
				t.Fatalf("chunk gen1: swept=%d err=%v", swept, err)
			}

			// Instance A partial cancel failure BEFORE HDEL meta -> orphan meta[sCancel] + recon_del_dirty=1!
			_ = b1.client.HIncrBy(ctx, b1.keys.bytes, "recon_del_dirty", 1).Err()
			_ = b1.client.HDel(ctx, b1.keys.payloads, sCancel.ID).Err()
			_ = b1.client.ZRem(ctx, b1.keys.delayed, sCancel.ID).Err()

			// Instance B retries Enqueue() on an UNRELATED partial ready enqueue (payload + stream, NO meta).
			mProd := sampleTestMsg("rev7_prod_partial_retry", 390)
			rawProd, _ := json.Marshal(&redisContentPayload{
				ID: mProd.ID, From: mProd.From, To: mProd.To,
				Subject: mProd.Subject, Text: mProd.Text, EnqueuedAt: time.Now().UTC(),
			})
			bProd := int64(len(rawProd))
			_ = b2.client.HSet(ctx, b2.keys.payloads, mProd.ID, string(rawProd)).Err()
			_, err = b2.client.XAdd(ctx, &redis.XAddArgs{
				Stream: b2.keys.stream,
				Values: map[string]any{"id": mProd.ID},
			}).Result()
			if err != nil {
				t.Fatalf("XAdd mProd: %v", err)
			}

			if err := b2.Enqueue(ctx, mProd); err != nil {
				t.Fatalf("b2.Enqueue retry on partial ready state failed: %v", err)
			}
			// IMMEDIATELY after b2.Enqueue():
			if ex, _ := b2.client.HExists(ctx, b2.keys.meta, sCancel.ID).Result(); ex {
				t.Fatalf("orphan cancel tombstone %s survived producer partial-enqueue repair!", sCancel.ID)
			}
			if gotS := getRedisBucketBytes(t, b2, "scheduled"); gotS != bSchedKeep {
				t.Fatalf("scheduled bytes immediately after b2.Enqueue mismatch: got=%d want=%d (overstated=%d)",
					gotS, bSchedKeep, bSchedKeep+bSchedCancel)
			}
			if gotR := getRedisBucketBytes(t, b2, "stream"); gotR != bProd {
				t.Fatalf("stream bytes immediately after b2.Enqueue mismatch: got=%d want=%d", gotR, bProd)
			}
			assertRepeatedExact(t, b1, b2, "scheduled", bSchedKeep)
			assertRepeatedExact(t, b2, b1, "stream", bProd)
		})
	})

	// 6. Rev 7 Abort & Direct-Start Guard: abort() NEVER erases recon_del_dirty, blind/mismatched start()
	//    refuses to commit (-2), and direct reconcileBytes() escalates cleanly across two instances.
	t.Run("abort_and_direct_start_preserve_dirty_marker_until_cleanup", func(t *testing.T) {
		ns := uniqueTestNamespace(t, "rt05j_rev7_abort")
		b1 := newTestRedisBuffer(t, u, ns, RedisBufferOptions{
			ClaimMinIdle:    5 * time.Second,
			PromoteInterval: 10 * time.Minute,
		})
		b2 := newTestRedisBuffer(t, u, ns, RedisBufferOptions{
			ClaimMinIdle:    5 * time.Second,
			PromoteInterval: 10 * time.Minute,
		})

		mKeep := sampleTestMsg("abort_keep", 270)
		mHalf := sampleTestMsg("abort_half_del", 430)
		if err := b1.Enqueue(ctx, mKeep); err != nil {
			t.Fatalf("Enqueue mKeep: %v", err)
		}
		if err := b1.Enqueue(ctx, mHalf); err != nil {
			t.Fatalf("Enqueue mHalf: %v", err)
		}
		bKeep := readPayloadBytes(t, b1, mKeep.ID)
		_, _ = b1.Dequeue(ctx) // mKeep
		gotHalf, err := b1.Dequeue(ctx)
		if err != nil || gotHalf.ID != mHalf.ID {
			t.Fatalf("Dequeue mHalf: %+v err=%v", gotHalf, err)
		}

		startRes, err := reconcileBytesScript.Run(ctx, b1.client,
			[]string{b1.keys.meta, b1.keys.bytes},
			"start", b1.consumerName, int64(15000),
		).Int64Slice()
		if err != nil || len(startRes) < 2 || startRes[0] != 1 {
			t.Fatalf("start gen1: res=%v err=%v", startRes, err)
		}
		gen1 := startRes[1]
		if swept, err := reconcileBytesScript.Run(ctx, b1.client,
			[]string{b1.keys.meta, b1.keys.bytes},
			"chunk", gen1, b1.consumerName, mKeep.ID, mHalf.ID,
		).Int64(); err != nil || swept != 2 {
			t.Fatalf("chunk gen1: swept=%d err=%v", swept, err)
		}

		// Interrupted deletion leaves recon_del_dirty=1 and orphan meta[mHalf].
		_ = b1.client.HIncrBy(ctx, b1.keys.bytes, "recon_del_dirty", 1).Err()
		_ = b1.client.HDel(ctx, b1.keys.payloads, mHalf.ID).Err()
		_ = b1.client.XAck(ctx, b1.keys.stream, b1.group, gotHalf.AckToken).Err()
		_ = b1.client.XDel(ctx, b1.keys.stream, gotHalf.AckToken).Err()

		// 1. abort() releases ownership WITHOUT clearing recon_del_dirty!
		aborted, err := reconcileBytesScript.Run(ctx, b1.client,
			[]string{b1.keys.meta, b1.keys.bytes},
			"abort", gen1, b1.consumerName,
		).Int64()
		if err != nil || aborted != 1 {
			t.Fatalf("expected abort=1, got %d err=%v", aborted, err)
		}
		if dirty, _ := b1.client.HGet(ctx, b1.keys.bytes, "recon_del_dirty").Int64(); dirty != 1 {
			t.Fatalf("abort() MUST NOT clear recon_del_dirty! got %d", dirty)
		}

		// 2. Blind start (-1,-1), stale-dirty start (0,0), and stale-epoch start (1,999) MUST all refuse (-2)
		//    and preserve recon_del_dirty=1!
		for _, casPair := range [][2]int64{{-1, -1}, {0, 0}, {1, 999}} {
			res, err := reconcileBytesScript.Run(ctx, b2.client,
				[]string{b2.keys.meta, b2.keys.bytes},
				"start", b2.consumerName, int64(15000), casPair[0], casPair[1],
			).Int64Slice()
			if err != nil || len(res) < 4 || res[0] != -2 || res[2] != 1 || res[3] != 0 {
				t.Fatalf("start(cas=%v) must refuse with {-2, _, 1, 0}, got %v err=%v", casPair, res, err)
			}
			if dirty, _ := b2.client.HGet(ctx, b2.keys.bytes, "recon_del_dirty").Int64(); dirty != 1 {
				t.Fatalf("refused start(cas=%v) cleared recon_del_dirty! got %d", casPair, dirty)
			}
		}

		// 3. b2.reconcileBytes(ctx, true) automatically escalates to reconcileEntriesOnly, removes orphan
		//    meta[mHalf], clears recon_del_dirty via matching CAS (dirty=1, epoch=0), and commits exact bKeep!
		if _, err := b2.reconcileBytes(ctx, true); err != nil {
			t.Fatalf("b2.reconcileBytes escalated cleanup failed: %v", err)
		}
		if ex, _ := b2.client.HExists(ctx, b2.keys.meta, mHalf.ID).Result(); ex {
			t.Fatalf("expected escalated cleanup to remove orphan tombstone %s", mHalf.ID)
		}
		if gotB := getRedisBucketBytes(t, b2, "stream"); gotB != bKeep {
			t.Fatalf("expected exact stream bytes=%d after abort+escalated sweep, got %d", bKeep, gotB)
		}
		if ep, _ := b2.client.HGet(ctx, b2.keys.bytes, "recon_del_clear_epoch").Int64(); ep < 1 {
			t.Fatalf("expected recon_del_clear_epoch >= 1 after clearing dirty=1, got %d", ep)
		}
		assertRepeatedExact(t, b1, b2, "stream", bKeep)
	})

	// 7. Rev 8 Pre-Sweep Entry-Discovery Window, Healthy Deletion Invisibility, and ABA Epoch CAS:
	//    Proves terminal deletions are unconditionally observable during Reconcile's pre-sweep entry-discovery
	//    phase (when recon_in_progress == '0'), healthy deletions never leave dirty markers or cause CAS
	//    starvation, and (recon_del_dirty, recon_del_clear_epoch) CAS rejects ABA (1 -> 0 -> 1) races.
	t.Run("pre_sweep_entry_discovery_deletion_and_aba_two_instances", func(t *testing.T) {
		// 7A: Instance A pauses in reconcileEntriesOnly right AFTER processing mTarget's metadata (no byte
		//     sweep active yet!). Instance B performs a partially failed deletion on mTarget leaving orphan
		//     meta[mTarget] behind, while also executing healthy Acks (proving zero dirty leakage / starvation).
		t.Run("pre_sweep_discovery_partial_deletion_detected_and_converged", func(t *testing.T) {
			ns := uniqueTestNamespace(t, "rt05j_rev8_presweep")
			b1 := newTestRedisBuffer(t, u, ns, RedisBufferOptions{
				ClaimMinIdle:    5 * time.Second,
				PromoteInterval: 10 * time.Minute,
			})
			b2 := newTestRedisBuffer(t, u, ns, RedisBufferOptions{
				ClaimMinIdle:    5 * time.Second,
				PromoteInterval: 10 * time.Minute,
			})

			mKeep := sampleTestMsg("rev8_keep", 320)
			mTarget := sampleTestMsg("rev8_target_presweep", 540)
			mHealthy1 := sampleTestMsg("rev8_healthy1", 210)
			mHealthy2 := sampleTestMsg("rev8_healthy2", 220)
			for _, m := range []*Message{mKeep, mTarget, mHealthy1, mHealthy2} {
				if err := b1.Enqueue(ctx, m); err != nil {
					t.Fatalf("Enqueue %s: %v", m.ID, err)
				}
			}
			bKeep := readPayloadBytes(t, b1, mKeep.ID)
			bTarget := readPayloadBytes(t, b1, mTarget.ID)

			// Dequeue all 4 so mTarget, mHealthy1, mHealthy2 are in b2's PEL and mKeep stays in b1's PEL.
			gotKeep, err := b1.Dequeue(ctx)
			if err != nil || gotKeep.ID != mKeep.ID {
				t.Fatalf("b1.Dequeue mKeep: %+v err=%v", gotKeep, err)
			}
			gotTarget, err := b2.Dequeue(ctx)
			if err != nil || gotTarget.ID != mTarget.ID {
				t.Fatalf("b2.Dequeue mTarget: %+v err=%v", gotTarget, err)
			}
			gotH1, err := b2.Dequeue(ctx)
			if err != nil || gotH1.ID != mHealthy1.ID {
				t.Fatalf("b2.Dequeue mHealthy1: %+v err=%v", gotH1, err)
			}
			gotH2, err := b2.Dequeue(ctx)
			if err != nil || gotH2.ID != mHealthy2.ID {
				t.Fatalf("b2.Dequeue mHealthy2: %+v err=%v", gotH2, err)
			}

			// Pre-condition: NO byte sweep active!
			if inProg, _ := b1.client.HGet(ctx, b1.keys.bytes, "recon_in_progress").Result(); inProg == "1" {
				t.Fatalf("expected no active sweep before pre-sweep test")
			}

			targetScanned := make(chan struct{})
			releaseB1 := make(chan struct{})
			var pauseOnce sync.Once
			b1Done := make(chan error, 1)

			// Instance A starts Reconcile() and pauses IMMEDIATELY after scanning mTarget (still pre-sweep!).
			go func() {
				_, rErr := b1.reconcileWithHooks(ctx, func(msgID, action string) {
					if msgID == mTarget.ID && action == "ok" {
						pauseOnce.Do(func() {
							close(targetScanned)
							<-releaseB1
						})
					}
				})
				b1Done <- rErr
			}()

			<-targetScanned
			// Confirm NO byte sweep has started yet!
			if inProg, _ := b1.client.HGet(ctx, b1.keys.bytes, "recon_in_progress").Result(); inProg == "1" {
				close(releaseB1)
				t.Fatalf("byte sweep unexpectedly active during entry-discovery pause!")
			}

			// 1. Healthy Ack on mHealthy1 while recon_in_progress=='0' MUST leave recon_del_dirty == 0!
			if err := b2.Ack(ctx, gotH1.ReceiptID()); err != nil {
				close(releaseB1)
				t.Fatalf("healthy b2.Ack mHealthy1: %v", err)
			}
			if dirty, _ := b2.client.HGet(ctx, b2.keys.bytes, "recon_del_dirty").Int64(); dirty != 0 {
				close(releaseB1)
				t.Fatalf("healthy Ack without active sweep left recon_del_dirty=%d, want 0", dirty)
			}

			// 2. Instance B performs a partially failed deletion on mTarget WHILE recon_in_progress=='0':
			//    barrier_del_begin unconditionally increments recon_del_dirty (0 -> 1), payload & stream
			//    entry are deleted, and script aborts BEFORE HDEL meta[mTarget] and barrier_del_commit!
			_ = b2.client.HIncrBy(ctx, b2.keys.bytes, "recon_del_dirty", 1).Err()
			_ = b2.client.HDel(ctx, b2.keys.payloads, mTarget.ID).Err()
			_ = b2.client.XAck(ctx, b2.keys.stream, b2.group, gotTarget.AckToken).Err()
			_ = b2.client.XDel(ctx, b2.keys.stream, gotTarget.AckToken).Err()

			// 3. Another healthy Ack (mHealthy2) while recon_del_dirty==1 MUST transition 1 -> 2 -> 1
			//    atomically (no net bump, zero CAS starvation!).
			if err := b2.Ack(ctx, gotH2.ReceiptID()); err != nil {
				close(releaseB1)
				t.Fatalf("healthy b2.Ack mHealthy2 during dirty=1: %v", err)
			}
			if dirty, _ := b2.client.HGet(ctx, b2.keys.bytes, "recon_del_dirty").Int64(); dirty != 1 {
				close(releaseB1)
				t.Fatalf("healthy Ack during dirty=1 altered recon_del_dirty to %d, want 1", dirty)
			}

			// Release Instance A: its first start(clearDirty=0, clearEpoch=0) MUST be rejected (-2) because
			// curDirty==1 != 0, escalating to a second entry-cleanup pass that removes orphan meta[mTarget]
			// BEFORE clearing recon_del_dirty via CAS (1, 0) and committing exact bKeep!
			close(releaseB1)
			if err := <-b1Done; err != nil {
				t.Fatalf("b1.reconcileWithHooks failed: %v", err)
			}

			if ex, _ := b1.client.HExists(ctx, b1.keys.meta, mTarget.ID).Result(); ex {
				t.Fatalf("orphan meta tombstone %s survived pre-sweep deletion detection!", mTarget.ID)
			}
			if gotB := getRedisBucketBytes(t, b1, "stream"); gotB != bKeep {
				t.Fatalf("stream bytes after pre-sweep deletion recovery mismatch: got=%d want=%d (overstated=%d)",
					gotB, bKeep, bKeep+bTarget)
			}
			if dirty, _ := b1.client.HGet(ctx, b1.keys.bytes, "recon_del_dirty").Int64(); dirty != 0 {
				t.Fatalf("expected recon_del_dirty=0 after convergence, got %d", dirty)
			}
			if ep, _ := b1.client.HGet(ctx, b1.keys.bytes, "recon_del_clear_epoch").Int64(); ep < 1 {
				t.Fatalf("expected recon_del_clear_epoch >= 1 after clearing pre-sweep dirty failure, got %d", ep)
			}

			// Repeated reconciliations across BOTH instances verify 0 drift!
			assertRepeatedExact(t, b2, b1, "stream", bKeep)
			if err := b1.Ack(ctx, gotKeep.ReceiptID()); err != nil {
				t.Fatalf("Ack mKeep: %v", err)
			}
			assertRepeatedExact(t, b1, b2, "stream", 0)
		})

		// 7B: Unmodified healthy Ack, CancelScheduled, and PurgeDLQ with NO active sweep all leave recon_del_dirty==0!
		t.Run("healthy_deletions_without_active_sweep_leave_zero_dirty_marker", func(t *testing.T) {
			b := newTestRedisBuffer(t, u, uniqueTestNamespace(t, "rt05j_rev8_clean"), RedisBufferOptions{
				ClaimMinIdle:    5 * time.Second,
				PromoteInterval: 10 * time.Minute,
			})
			// Healthy Ack
			m1 := sampleTestMsg("clean_ack", 128)
			if err := b.Enqueue(ctx, m1); err != nil {
				t.Fatalf("Enqueue m1: %v", err)
			}
			g1, err := b.Dequeue(ctx)
			if err != nil {
				t.Fatalf("Dequeue m1: %v", err)
			}
			if err := b.Ack(ctx, g1.ReceiptID()); err != nil {
				t.Fatalf("Ack m1: %v", err)
			}
			if d, _ := b.client.HGet(ctx, b.keys.bytes, "recon_del_dirty").Int64(); d != 0 {
				t.Fatalf("healthy Ack left recon_del_dirty=%d", d)
			}
			// Healthy CancelScheduled
			m2 := sampleTestMsg("clean_cancel", 128)
			m2.SendAt = time.Now().UTC().Add(time.Hour)
			if err := b.Enqueue(ctx, m2); err != nil {
				t.Fatalf("Enqueue m2: %v", err)
			}
			if err := b.Ack(ctx, m2.ID); err != nil {
				t.Fatalf("Cancel m2: %v", err)
			}
			if d, _ := b.client.HGet(ctx, b.keys.bytes, "recon_del_dirty").Int64(); d != 0 {
				t.Fatalf("healthy CancelScheduled left recon_del_dirty=%d", d)
			}
			// Healthy PurgeDLQ
			m3 := sampleTestMsg("clean_purge", 128)
			if err := b.Enqueue(ctx, m3); err != nil {
				t.Fatalf("Enqueue m3: %v", err)
			}
			g3, err := b.Dequeue(ctx)
			if err != nil {
				t.Fatalf("Dequeue m3: %v", err)
			}
			if err := b.Nack(ctx, g3.ReceiptID(), MarkPermanent(errors.New("550 perm"))); !IsPermanent(err) {
				t.Fatalf("Nack perm m3: %v", err)
			}
			dlq, err := b.ListDLQ(ctx, 10)
			if err != nil || len(dlq) != 1 {
				t.Fatalf("ListDLQ: %+v err=%v", dlq, err)
			}
			if err := b.PurgeDLQEntry(ctx, dlq[0].DLQStreamID); err != nil {
				t.Fatalf("PurgeDLQEntry: %v", err)
			}
			if d, _ := b.client.HGet(ctx, b.keys.bytes, "recon_del_dirty").Int64(); d != 0 {
				t.Fatalf("healthy PurgeDLQ left recon_del_dirty=%d", d)
			}
		})

		// 7C: ABA cycle (dirty: 1 -> 0 -> 1 while epoch: 0 -> 1) MUST be caught by recon_del_clear_epoch CAS!
		t.Run("aba_epoch_cas_rejects_stale_cleanup_after_peer_clear_and_new_failure", func(t *testing.T) {
			ns := uniqueTestNamespace(t, "rt05j_rev8_aba")
			b1 := newTestRedisBuffer(t, u, ns, RedisBufferOptions{
				ClaimMinIdle:    5 * time.Second,
				PromoteInterval: 10 * time.Minute,
			})
			b2 := newTestRedisBuffer(t, u, ns, RedisBufferOptions{
				ClaimMinIdle:    5 * time.Second,
				PromoteInterval: 10 * time.Minute,
			})

			sKeep := sampleTestMsg("aba_keep", 240)
			sKeep.SendAt = time.Now().UTC().Add(time.Hour)
			sFail1 := sampleTestMsg("aba_fail1", 300)
			sFail1.SendAt = time.Now().UTC().Add(time.Hour)
			sFail2 := sampleTestMsg("aba_fail2", 350)
			sFail2.SendAt = time.Now().UTC().Add(time.Hour)
			for _, m := range []*Message{sKeep, sFail1, sFail2} {
				if err := b1.Enqueue(ctx, m); err != nil {
					t.Fatalf("Enqueue %s: %v", m.ID, err)
				}
			}
			bKeep := readPayloadBytes(t, b1, sKeep.ID)

			// Failure #1 -> (dirty=1, epoch=0).
			_ = b1.client.HIncrBy(ctx, b1.keys.bytes, "recon_del_dirty", 1).Err()
			_ = b1.client.HDel(ctx, b1.keys.payloads, sFail1.ID).Err()
			_ = b1.client.ZRem(ctx, b1.keys.delayed, sFail1.ID).Err()

			// Instance A snapshots (dirty=1, epoch=0) before Instance B finishes cleaning Failure #1.
			snapDirtyA, snapEpochA, err := b1.readDeletionDirtyState(ctx)
			if err != nil || snapDirtyA != 1 || snapEpochA != 0 {
				t.Fatalf("unexpected A snapshot: dirty=%d epoch=%d err=%v", snapDirtyA, snapEpochA, err)
			}

			// Instance B runs full Reconcile(), cleans sFail1, clears dirty -> 0, and advances epoch 0 -> 1!
			if _, err := b2.Reconcile(ctx); err != nil {
				t.Fatalf("b2.Reconcile Failure #1: %v", err)
			}
			if d, ep, _ := b2.readDeletionDirtyState(ctx); d != 0 || ep != 1 {
				t.Fatalf("expected (dirty=0, epoch=1) after b2 cleaned Failure #1, got (%d, %d)", d, ep)
			}

			// Failure #2 now occurs on sFail2 -> (dirty=1, epoch=1) (ABA: dirty is 1 again!).
			_ = b2.client.HIncrBy(ctx, b2.keys.bytes, "recon_del_dirty", 1).Err()
			_ = b2.client.HDel(ctx, b2.keys.payloads, sFail2.ID).Err()
			_ = b2.client.ZRem(ctx, b2.keys.delayed, sFail2.ID).Err()

			// Instance A attempts start with stale ABA snapshot (clearDirty=1, clearEpoch=0):
			// MUST be rejected with {-2, _, 1, 1} because epoch 0 != 1!
			abaRes, err := reconcileBytesScript.Run(ctx, b1.client,
				[]string{b1.keys.meta, b1.keys.bytes},
				"start", b1.consumerName, int64(15000), snapDirtyA, snapEpochA,
			).Int64Slice()
			if err != nil || len(abaRes) < 4 || abaRes[0] != -2 || abaRes[2] != 1 || abaRes[3] != 1 {
				t.Fatalf("expected ABA start(1,0) rejection {-2, _, 1, 1}, got %v err=%v", abaRes, err)
			}
			if d, _ := b1.client.HGet(ctx, b1.keys.bytes, "recon_del_dirty").Int64(); d != 1 {
				t.Fatalf("ABA rejection MUST preserve recon_del_dirty=1, got %d", d)
			}

			// Now Instance A runs reconcileBytes(ctx, true) -> escalates, deletes sFail2 tombstone,
			// clears via matching CAS (1, 1) -> epoch=2, and commits exact bKeep!
			if _, err := b1.reconcileBytes(ctx, true); err != nil {
				t.Fatalf("b1.reconcileBytes after ABA failed: %v", err)
			}
			if ex, _ := b1.client.HExists(ctx, b1.keys.meta, sFail2.ID).Result(); ex {
				t.Fatalf("expected sFail2 orphan tombstone deleted after ABA escalation")
			}
			if d, ep, _ := b1.readDeletionDirtyState(ctx); d != 0 || ep != 2 {
				t.Fatalf("expected (dirty=0, epoch=2) after ABA recovery, got (%d, %d)", d, ep)
			}
			assertRepeatedExact(t, b1, b2, "scheduled", bKeep)
		})
	})
}

// TestParseNonNegCoordinationField_StrictValidation is a unit test (no Redis required) proving
// Go strictly validates non-negative base-10 integer coordination fields within [0, 2^53 - 1]
// (exact IEEE-754 integer parity with Redis Lua 5.1) and fails closed on empty, negative, float,
// whitespace, signed, hex, >= 2^53, overflow, or non-string values.
func TestParseNonNegCoordinationField_StrictValidation(t *testing.T) {
	valid := []struct {
		raw  any
		want int64
	}{
		{nil, 0},
		{"0", 0},
		{"1", 1},
		{"42", 42},
		{[]byte("9001"), 9001},
		{"9007199254740990", maxSafeCoordInt - 1}, // 2^53 - 2
		{"9007199254740991", maxSafeCoordInt},     // 2^53 - 1 (exact IEEE-754 safe ceiling)
	}
	for _, tc := range valid {
		got, err := parseNonNegCoordinationField("recon_del_dirty", tc.raw)
		if err != nil || got != tc.want {
			t.Fatalf("raw=%#v: got=(%d, %v), want=(%d, nil)", tc.raw, got, err, tc.want)
		}
	}

	invalid := []any{
		"",
		"invalid",
		"-1",
		"-0",
		"+1",
		" 1",
		"1 ",
		"1.5",
		"1e2",
		"0x10",
		"9007199254740992", // 2^53 (Lua float64 loses +1 exactness here)
		"9007199254740993", // 2^53 + 1 (collides with 2^53 in Lua float64)
		"9223372036854775807",
		"9223372036854775808",
		"99999999999999999999999999999",
		struct{}{},
	}
	for _, raw := range invalid {
		got, err := parseNonNegCoordinationField("recon_del_dirty", raw)
		if err == nil {
			t.Fatalf("expected error for malformed/out-of-range coordination value %#v, got (%d, nil)", raw, got)
		}
		if !strings.Contains(err.Error(), "corrupt coordination field") {
			t.Fatalf("expected descriptive error for %#v, got %v", raw, err)
		}
	}

	// Verify reconGenInt accepts ONLY canonical decimal strings and canonical legacy integer
	// tokens in [0, 2^53 - 1] (plus null), and rejects decimal/exponent/out-of-range/escaped forms
	// identically to Lua's parse_meta_rg_strict.
	for _, tc := range []struct {
		jsonIn string
		want   reconGenInt
	}{
		{`{"rg":0}`, 0},
		{`{"rg":2}`, 2},
		{`{"rg":"2"}`, 2},
		{`{"rg":42}`, 42},
		{`{"rg":"9007199254740991"}`, reconGenInt(maxSafeCoordInt)},
		{`{"rg":9007199254740991}`, reconGenInt(maxSafeCoordInt)},
		{`{"rg":null}`, 0},
	} {
		var m redisMessageMeta
		if err := json.Unmarshal([]byte(tc.jsonIn), &m); err != nil {
			t.Fatalf("Unmarshal %s failed: %v", tc.jsonIn, err)
		}
		if m.ReconGen != tc.want {
			t.Fatalf("Unmarshal %s: got=%d want=%d", tc.jsonIn, m.ReconGen, tc.want)
		}
	}
	for _, badJSON := range []string{
		`{"rg":2.0}`,
		`{"rg":2e0}`,
		`{"rg":2E+0}`,
		`{"rg":2.5}`,
		`{"rg":9.007199254740991e15}`,
		`{"rg":9.007199254740992e15}`,
		`{"rg":9007199254740990.5}`,
		`{"rg":9007199254740991.0}`,
		`{"rg":"9007199254740992"}`,
		`{"rg":9007199254740992}`,
		`{"rg":"9007199254740993"}`,
		`{"rg":9007199254740993}`,
		`{"rg":"-1"}`,
		`{"rg":-1}`,
		`{"rg":"invalid"}`,
		`{"rg":""}`,
		`{"rg":"\u0032"}`,
		`{"rg":true}`,
		`{"\u0072g":2.0}`,
		`{"rg":2.0,"rg":2}`,
		`{"RG":"2"}`,
		`{"RG":2.0}`,
		`{"RG":null}`,
		`{"Rg":2}`,
		`{"rG":"2"}`,
		`{"\u0052\u0047":"2"}`,
		`{"\u0052g":2}`,
		`{"r\u0047":2.0}`,
		`{"rg":2,"RG":2.0}`,
		`{"RG":2.0,"rg":2}`,
		`{"rg":2,"RG":2}`,
		`{"rg":2,"\u0052G":2.0}`,
		`{"Bucket":"stream"}`,
		`{"buc\u212aet":"stream"}`,
		`{"ſtream_id":"123-0"}`,
		`{"\u017Ftream_id":"123-0"}`,
		`[]`,
	} {
		var m redisMessageMeta
		if err := json.Unmarshal([]byte(badJSON), &m); err == nil {
			t.Fatalf("expected Unmarshal %s to fail closed, got rg=%d", badJSON, m.ReconGen)
		}
	}
}

// TestRedisBuffer_MalformedCoordinationFieldsFailClosed_RT05k verifies fail-closed validation
// of recon_del_dirty and recon_del_clear_epoch in both Go and Lua across direct Reconcile(),
// direct reconcileBytes() (Lua start), mid-sweep chunk/finish, startup NewRedisBufferWithOptions,
// and terminal deletion (Ack) — proving corrupted fields are NEVER treated as 0 or overwritten.
func TestRedisBuffer_MalformedCoordinationFieldsFailClosed_RT05k(t *testing.T) {
	u := requireTestRedisURL(t)
	ctx := context.Background()

	malformedCases := []struct {
		name  string
		field string
		value string
	}{
		{"dirty_non_numeric", "recon_del_dirty", "invalid"},
		{"dirty_negative", "recon_del_dirty", "-1"},
		{"dirty_empty", "recon_del_dirty", ""},
		{"dirty_float", "recon_del_dirty", "1.5"},
		{"dirty_whitespace", "recon_del_dirty", " 1"},
		{"epoch_non_numeric", "recon_del_clear_epoch", "corrupt"},
		{"epoch_negative", "recon_del_clear_epoch", "-3"},
		{"epoch_empty", "recon_del_clear_epoch", ""},
		{"epoch_float", "recon_del_clear_epoch", "2.5"},
		{"epoch_signed", "recon_del_clear_epoch", "+1"},
	}

	// 1. Direct Reconcile() (Go) and direct reconcileBytes() (Lua start) fail closed without overwriting.
	t.Run("direct_reconcile_and_lua_start_fail_closed_preserving_corrupt_state", func(t *testing.T) {
		for _, tc := range malformedCases {
			t.Run(tc.name, func(t *testing.T) {
				b := newTestRedisBuffer(t, u, uniqueTestNamespace(t, "rt05k_dir_"+tc.name), RedisBufferOptions{
					ClaimMinIdle:    5 * time.Second,
					PromoteInterval: 10 * time.Minute,
				})
				msg := sampleTestMsg("m_corrupt_dir", 256)
				if err := b.Enqueue(ctx, msg); err != nil {
					t.Fatalf("Enqueue: %v", err)
				}
				// Deliberately set bogus stream bytes to confirm reconciliation refuses to overwrite while corrupt.
				_ = b.client.HSet(ctx, b.keys.bytes, "stream", "77777", tc.field, tc.value).Err()

				// 1A. Direct Reconcile(ctx) fails closed in Go readDeletionDirtyState without mutating state.
				if _, err := b.Reconcile(ctx); err == nil || !strings.Contains(err.Error(), "corrupt coordination field") {
					t.Fatalf("expected Reconcile() to fail closed on %s=%q, got err=%v", tc.field, tc.value, err)
				}
				if got, err := b.client.HGet(ctx, b.keys.bytes, tc.field).Result(); err != nil || got != tc.value {
					t.Fatalf("Reconcile() altered corrupted %s: got=%q (err=%v) want=%q", tc.field, got, err, tc.value)
				}

				// 1B. Direct reconcileBytes(ctx, true) hits Lua reconcileBytesScript('start') directly and fails closed!
				if _, err := b.reconcileBytes(ctx, true); err == nil || !strings.Contains(err.Error(), "corrupt coordination field") {
					t.Fatalf("expected reconcileBytes() Lua start to fail closed on %s=%q, got err=%v", tc.field, tc.value, err)
				}
				if got, err := b.client.HGet(ctx, b.keys.bytes, tc.field).Result(); err != nil || got != tc.value {
					t.Fatalf("Lua start altered corrupted %s: got=%q (err=%v) want=%q", tc.field, got, err, tc.value)
				}
				if gotBytes := getRedisBucketBytes(t, b, "stream"); gotBytes != 77777 {
					t.Fatalf("expected stream bytes untouched (77777) while coordination corrupt, got %d", gotBytes)
				}
			})
		}
	})

	// 2. Mid-sweep chunk() and finish() fail closed without committing bytes or overwriting corrupted fields.
	t.Run("mid_sweep_chunk_and_finish_fail_closed_preserving_corrupt_state", func(t *testing.T) {
		for _, tc := range []struct {
			field string
			value string
		}{
			{"recon_del_dirty", "invalid"},
			{"recon_del_dirty", "-2"},
			{"recon_del_clear_epoch", "bad_epoch"},
			{"recon_del_clear_epoch", "-1"},
		} {
			t.Run(tc.field+"_"+tc.value, func(t *testing.T) {
				b := newTestRedisBuffer(t, u, uniqueTestNamespace(t, "rt05k_mid"), RedisBufferOptions{
					ClaimMinIdle:    5 * time.Second,
					PromoteInterval: 10 * time.Minute,
				})
				msg := sampleTestMsg("m_mid_corrupt", 300)
				if err := b.Enqueue(ctx, msg); err != nil {
					t.Fatalf("Enqueue: %v", err)
				}
				_ = b.client.HSet(ctx, b.keys.bytes, "stream", "88888").Err()

				startRes, err := reconcileBytesScript.Run(ctx, b.client,
					[]string{b.keys.meta, b.keys.bytes},
					"start", b.consumerName, int64(15000),
				).Int64Slice()
				if err != nil || len(startRes) < 2 || startRes[0] != 1 {
					t.Fatalf("start healthy sweep: res=%v err=%v", startRes, err)
				}
				gen := startRes[1]

				// Corrupt field mid-sweep!
				_ = b.client.HSet(ctx, b.keys.bytes, tc.field, tc.value).Err()

				// chunk MUST fail closed and preserve corrupted value.
				if _, err := reconcileBytesScript.Run(ctx, b.client,
					[]string{b.keys.meta, b.keys.bytes},
					"chunk", gen, b.consumerName, msg.ID,
				).Int64(); err == nil || !strings.Contains(err.Error(), "corrupt coordination field") {
					t.Fatalf("expected chunk to fail closed on %s=%q, got err=%v", tc.field, tc.value, err)
				}
				if got, _ := b.client.HGet(ctx, b.keys.bytes, tc.field).Result(); got != tc.value {
					t.Fatalf("chunk altered corrupted %s: got=%q want=%q", tc.field, got, tc.value)
				}

				// finish MUST fail closed without committing bytes and preserve corrupted value.
				if _, err := reconcileBytesScript.Run(ctx, b.client,
					[]string{b.keys.meta, b.keys.bytes},
					"finish", gen, b.consumerName,
				).Int64(); err == nil || !strings.Contains(err.Error(), "corrupt coordination field") {
					t.Fatalf("expected finish to fail closed on %s=%q, got err=%v", tc.field, tc.value, err)
				}
				if got, _ := b.client.HGet(ctx, b.keys.bytes, tc.field).Result(); got != tc.value {
					t.Fatalf("finish altered corrupted %s: got=%q want=%q", tc.field, got, tc.value)
				}
				if gotBytes := getRedisBucketBytes(t, b, "stream"); gotBytes != 88888 {
					t.Fatalf("finish committed bytes despite corrupt coordination field: got=%d want=88888", gotBytes)
				}
			})
		}
	})

	// 3. Startup fail-closed (NewRedisBufferWithOptions) refuses to boot on malformed dirty or epoch fields,
	//    preserves the corrupted state verbatim, and recovers cleanly once an operator repairs the field.
	t.Run("startup_reconciliation_fails_closed_and_preserves_corrupt_fields", func(t *testing.T) {
		for _, tc := range []struct {
			name  string
			field string
			value string
		}{
			{"startup_dirty_invalid", "recon_del_dirty", "invalid"},
			{"startup_dirty_negative", "recon_del_dirty", "-4"},
			{"startup_epoch_invalid", "recon_del_clear_epoch", "not_a_number"},
			{"startup_epoch_negative", "recon_del_clear_epoch", "-2"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				ns := uniqueTestNamespace(t, "rt05k_boot_"+tc.name)
				seed := newTestRedisBuffer(t, u, ns, RedisBufferOptions{
					ClaimMinIdle:    5 * time.Second,
					PromoteInterval: 10 * time.Minute,
				})
				msg := sampleTestMsg("m_boot_corrupt", 320)
				if err := seed.Enqueue(ctx, msg); err != nil {
					t.Fatalf("Enqueue: %v", err)
				}
				rawMeta, _ := seed.client.HGet(ctx, seed.keys.meta, msg.ID).Result()
				var m redisMessageMeta
				_ = json.Unmarshal([]byte(rawMeta), &m)

				// Corrupt coordination field before a new instance attempts startup.
				_ = seed.client.HSet(ctx, seed.keys.bytes, tc.field, tc.value).Err()

				badInst, err := NewRedisBufferWithOptions(u, ns, "relay_workers", RedisBufferOptions{
					ClaimMinIdle:    5 * time.Second,
					PromoteInterval: 10 * time.Minute,
				})
				if err == nil {
					_ = badInst.Close()
					t.Fatalf("expected NewRedisBufferWithOptions to fail closed on %s=%q", tc.field, tc.value)
				}
				if !strings.Contains(err.Error(), "corrupt coordination field") {
					t.Fatalf("expected corrupt coordination field error on startup, got %v", err)
				}
				// Verify corrupted field was NOT cleared or overwritten during failed startup!
				if got, hErr := seed.client.HGet(ctx, seed.keys.bytes, tc.field).Result(); hErr != nil || got != tc.value {
					t.Fatalf("failed startup altered corrupted %s: got=%q (err=%v) want=%q", tc.field, got, hErr, tc.value)
				}

				// Operator repairs the field -> startup now succeeds with exact ground-truth bytes!
				_ = seed.client.HSet(ctx, seed.keys.bytes, tc.field, "0").Err()
				okInst, err := NewRedisBufferWithOptions(u, ns, "relay_workers", RedisBufferOptions{
					ClaimMinIdle:    5 * time.Second,
					PromoteInterval: 10 * time.Minute,
				})
				if err != nil {
					t.Fatalf("expected startup to succeed after operator repaired %s: %v", tc.field, err)
				}
				defer func() { _ = okInst.Close() }()
				if gotB := getRedisBucketBytes(t, okInst, "stream"); gotB != m.PayloadBytes {
					t.Fatalf("expected exact stream bytes=%d after operator repair, got %d", m.PayloadBytes, gotB)
				}
			})
		}
	})

	// 4. Terminal deletion (Ack) fails closed BEFORE deleting payload/meta when recon_del_dirty is negative/malformed.
	t.Run("terminal_deletion_fails_closed_before_mutation_on_corrupt_dirty_field", func(t *testing.T) {
		b := newTestRedisBuffer(t, u, uniqueTestNamespace(t, "rt05k_del"), RedisBufferOptions{
			ClaimMinIdle:    5 * time.Second,
			PromoteInterval: 10 * time.Minute,
		})
		msg := sampleTestMsg("m_del_corrupt", 240)
		if err := b.Enqueue(ctx, msg); err != nil {
			t.Fatalf("Enqueue: %v", err)
		}
		got, err := b.Dequeue(ctx)
		if err != nil || got.ID != msg.ID {
			t.Fatalf("Dequeue: %+v err=%v", got, err)
		}
		_ = b.client.HSet(ctx, b.keys.bytes, "recon_del_dirty", "-1").Err()

		if err := b.Ack(ctx, got.ReceiptID()); err == nil || !strings.Contains(err.Error(), "corrupt coordination field") {
			t.Fatalf("expected Ack to fail closed on negative recon_del_dirty=-1, got err=%v", err)
		}
		if ex, _ := b.client.HExists(ctx, b.keys.payloads, msg.ID).Result(); !ex {
			t.Fatalf("Ack deleted payload despite failing closed on corrupt recon_del_dirty!")
		}
		if ex, _ := b.client.HExists(ctx, b.keys.meta, msg.ID).Result(); !ex {
			t.Fatalf("Ack deleted meta despite failing closed on corrupt recon_del_dirty!")
		}
		if val, _ := b.client.HGet(ctx, b.keys.bytes, "recon_del_dirty").Result(); val != "-1" {
			t.Fatalf("Ack altered corrupted recon_del_dirty: got=%q want=\"-1\"", val)
		}
	})

	// 5. Rev 10 Finding 1: Shared IEEE-754 2^53 - 1 (9007199254740991) precision ceiling in Go & Lua,
	//    lossless decimal serialization at 2^53 - 1, and fail-closed pre-increment overflow checks.
	t.Run("ieee754_2pow53_precision_boundary_and_increment_overflow", func(t *testing.T) {
		const (
			safeMaxMinus1 = "9007199254740990" // 2^53 - 2
			safeMaxStr    = "9007199254740991" // 2^53 - 1
			pow53Str      = "9007199254740992" // 2^53
			pow53Plus1Str = "9007199254740993" // 2^53 + 1
		)

		// 5A. Both Go and Lua MUST reject 2^53 (9007199254740992) and 2^53+1 (9007199254740993)
		//     identically across recon_del_dirty, recon_del_clear_epoch, and recon_gen.
		for _, field := range []string{"recon_del_dirty", "recon_del_clear_epoch", "recon_gen"} {
			for _, badVal := range []string{pow53Str, pow53Plus1Str, "9223372036854775807"} {
				t.Run("reject_"+field+"_"+badVal, func(t *testing.T) {
					b := newTestRedisBuffer(t, u, uniqueTestNamespace(t, "rt05k_p53"), RedisBufferOptions{
						ClaimMinIdle:    5 * time.Second,
						PromoteInterval: 10 * time.Minute,
					})
					if err := b.Enqueue(ctx, sampleTestMsg("m_p53_rej", 200)); err != nil {
						t.Fatalf("Enqueue: %v", err)
					}
					_ = b.client.HSet(ctx, b.keys.bytes, "stream", "65432", field, badVal).Err()

					if _, err := b.Reconcile(ctx); err == nil || !strings.Contains(err.Error(), "corrupt coordination field") {
						t.Fatalf("Reconcile() must reject %s=%s, got err=%v", field, badVal, err)
					}
					if _, err := b.reconcileBytes(ctx, true); err == nil || !strings.Contains(err.Error(), "corrupt coordination field") {
						t.Fatalf("reconcileBytes() Lua start must reject %s=%s, got err=%v", field, badVal, err)
					}
					if got, err := b.client.HGet(ctx, b.keys.bytes, field).Result(); err != nil || got != badVal {
						t.Fatalf("corrupt %s=%s was altered to %q (err=%v)", field, badVal, got, err)
					}
					if gotB := getRedisBucketBytes(t, b, "stream"); gotB != 65432 {
						t.Fatalf("expected stream bytes untouched (65432), got %d", gotB)
					}
				})
			}
		}

		// Direct Lua ARGV boundary: 2^53 / 2^53+1 passed as CAS clearDirty/clearEpoch MUST fail closed.
		t.Run("reject_lua_argv_2pow53", func(t *testing.T) {
			b := newTestRedisBuffer(t, u, uniqueTestNamespace(t, "rt05k_p53_arg"), RedisBufferOptions{
				ClaimMinIdle:    5 * time.Second,
				PromoteInterval: 10 * time.Minute,
			})
			for _, badArg := range []string{pow53Str, pow53Plus1Str} {
				if _, err := reconcileBytesScript.Run(ctx, b.client,
					[]string{b.keys.meta, b.keys.bytes},
					"start", b.consumerName, int64(15000), badArg, "0",
				).Int64Slice(); err == nil || !strings.Contains(err.Error(), "corrupt coordination arg") {
					t.Fatalf("expected Lua start to reject clearDirty=%s, got err=%v", badArg, err)
				}
				if _, err := reconcileBytesScript.Run(ctx, b.client,
					[]string{b.keys.meta, b.keys.bytes},
					"start", b.consumerName, int64(15000), "0", badArg,
				).Int64Slice(); err == nil || !strings.Contains(err.Error(), "corrupt coordination arg") {
					t.Fatalf("expected Lua start to reject clearEpoch=%s, got err=%v", badArg, err)
				}
			}
		})

		// 5B. Exact valid boundary transition: 2^53 - 2 -> 2^53 - 1 formats losslessly (NO scientific notation!)
		//     in recon_gen, recon_completed_gen, recon_del_clear_epoch, AND meta.rg!
		t.Run("valid_2pow53_minus_2_to_minus_1_lossless_roundtrip", func(t *testing.T) {
			b := newTestRedisBuffer(t, u, uniqueTestNamespace(t, "rt05k_p53_ok"), RedisBufferOptions{
				ClaimMinIdle:    5 * time.Second,
				PromoteInterval: 10 * time.Minute,
			})
			msg := sampleTestMsg("m_p53_exact", 280)
			if err := b.Enqueue(ctx, msg); err != nil {
				t.Fatalf("Enqueue: %v", err)
			}
			rawBefore, err := b.client.HGet(ctx, b.keys.meta, msg.ID).Result()
			if err != nil {
				t.Fatalf("HGet meta before: %v", err)
			}
			var mBefore redisMessageMeta
			if err := json.Unmarshal([]byte(rawBefore), &mBefore); err != nil {
				t.Fatalf("Unmarshal meta before: %v", err)
			}
			wantBytes := mBefore.PayloadBytes
			_ = b.client.HSet(ctx, b.keys.bytes,
				"stream", "99999",
				"recon_gen", safeMaxMinus1,
				"recon_del_dirty", "1",
				"recon_del_clear_epoch", safeMaxMinus1,
			).Err()

			if _, err := b.Reconcile(ctx); err != nil {
				t.Fatalf("Reconcile at 2^53 - 2 -> 2^53 - 1 failed: %v", err)
			}
			for _, field := range []string{"recon_gen", "recon_completed_gen", "recon_del_clear_epoch"} {
				got, err := b.client.HGet(ctx, b.keys.bytes, field).Result()
				if err != nil || got != safeMaxStr {
					t.Fatalf("field %s expected exact decimal %q (no scientific notation), got %q (err=%v)",
						field, safeMaxStr, got, err)
				}
			}
			if dirty, _ := b.client.HGet(ctx, b.keys.bytes, "recon_del_dirty").Result(); dirty != "0" {
				t.Fatalf("expected recon_del_dirty=\"0\", got %q", dirty)
			}
			rawMeta, err := b.client.HGet(ctx, b.keys.meta, msg.ID).Result()
			if err != nil || !strings.Contains(rawMeta, safeMaxStr) {
				t.Fatalf("expected raw meta JSON to preserve exact decimal rg=%s, got %s (err=%v)", safeMaxStr, rawMeta, err)
			}
			var mAfter redisMessageMeta
			if err := json.Unmarshal([]byte(rawMeta), &mAfter); err != nil {
				t.Fatalf("Unmarshal meta after: %v", err)
			}
			if mAfter.ReconGen != reconGenInt(maxSafeCoordInt) {
				t.Fatalf("expected meta.ReconGen=%d, got %d", maxSafeCoordInt, mAfter.ReconGen)
			}
			if gotB := getRedisBucketBytes(t, b, "stream"); gotB != wantBytes {
				t.Fatalf("expected stream bytes=%d after 2^53-1 sweep, got %d", wantBytes, gotB)
			}
		})

		// 5C. Pre-increment overflow fail-closed at exact 2^53 - 1 across start, epoch clear, Ack dirty++, and entry invalidation.
		t.Run("pre_increment_overflow_at_2pow53_minus_1_fails_closed", func(t *testing.T) {
			b := newTestRedisBuffer(t, u, uniqueTestNamespace(t, "rt05k_p53_ovf"), RedisBufferOptions{
				ClaimMinIdle:    5 * time.Second,
				PromoteInterval: 10 * time.Minute,
			})
			msg := sampleTestMsg("m_p53_ovf", 240)
			if err := b.Enqueue(ctx, msg); err != nil {
				t.Fatalf("Enqueue: %v", err)
			}
			got, err := b.Dequeue(ctx)
			if err != nil {
				t.Fatalf("Dequeue: %v", err)
			}

			// 1. recon_gen == 2^53 - 1: start() MUST fail closed with recon_gen overflow and preserve field.
			_ = b.client.HSet(ctx, b.keys.bytes, "recon_gen", safeMaxStr, "recon_in_progress", "0").Err()
			if _, err := reconcileBytesScript.Run(ctx, b.client,
				[]string{b.keys.meta, b.keys.bytes},
				"start", b.consumerName, int64(15000), int64(-1), int64(-1),
			).Int64Slice(); err == nil || !strings.Contains(err.Error(), "recon_gen overflow") {
				t.Fatalf("expected recon_gen overflow on start at 2^53-1, got err=%v", err)
			}
			if v, _ := b.client.HGet(ctx, b.keys.bytes, "recon_gen").Result(); v != safeMaxStr {
				t.Fatalf("recon_gen altered on overflow: got=%q want=%q", v, safeMaxStr)
			}

			// 2. recon_del_clear_epoch == 2^53 - 1 with dirty=1: matching CAS start MUST fail closed with epoch overflow
			//    without clearing recon_del_dirty!
			_ = b.client.HSet(ctx, b.keys.bytes,
				"recon_gen", "5",
				"recon_in_progress", "0",
				"recon_del_dirty", "1",
				"recon_del_clear_epoch", safeMaxStr,
			).Err()
			if _, err := reconcileBytesScript.Run(ctx, b.client,
				[]string{b.keys.meta, b.keys.bytes},
				"start", b.consumerName, int64(15000), int64(1), maxSafeCoordInt,
			).Int64Slice(); err == nil || !strings.Contains(err.Error(), "recon_del_clear_epoch overflow") {
				t.Fatalf("expected recon_del_clear_epoch overflow at 2^53-1, got err=%v", err)
			}
			if d, _ := b.client.HGet(ctx, b.keys.bytes, "recon_del_dirty").Result(); d != "1" {
				t.Fatalf("epoch overflow cleared recon_del_dirty: got=%q want=\"1\"", d)
			}
			if ep, _ := b.client.HGet(ctx, b.keys.bytes, "recon_del_clear_epoch").Result(); ep != safeMaxStr {
				t.Fatalf("epoch overflow altered recon_del_clear_epoch: got=%q want=%q", ep, safeMaxStr)
			}

			// 3. recon_del_dirty == 2^53 - 1: Ack() MUST fail closed BEFORE deleting payload/meta or incrementing dirty!
			_ = b.client.HSet(ctx, b.keys.bytes,
				"recon_gen", "5",
				"recon_in_progress", "0",
				"recon_del_dirty", safeMaxStr,
				"recon_del_clear_epoch", "0",
			).Err()
			if err := b.Ack(ctx, got.ReceiptID()); err == nil || !strings.Contains(err.Error(), "recon_del_dirty overflow") {
				t.Fatalf("expected Ack to fail closed with recon_del_dirty overflow at 2^53-1, got err=%v", err)
			}
			if ex, _ := b.client.HExists(ctx, b.keys.payloads, msg.ID).Result(); !ex {
				t.Fatalf("Ack deleted payload despite recon_del_dirty overflow!")
			}
			if ex, _ := b.client.HExists(ctx, b.keys.meta, msg.ID).Result(); !ex {
				t.Fatalf("Ack deleted meta despite recon_del_dirty overflow!")
			}
			if d, _ := b.client.HGet(ctx, b.keys.bytes, "recon_del_dirty").Result(); d != safeMaxStr {
				t.Fatalf("Ack altered recon_del_dirty on overflow: got=%q want=%q", d, safeMaxStr)
			}

			// 4. Active sweep at valid recon_gen == 2^53 - 1: healthy reconcileEntryScript returns "ok",
			//    while an entry needing invalidation (partial enqueue missing meta) fails closed BEFORE writing meta!
			_ = b.client.HSet(ctx, b.keys.bytes,
				"recon_in_progress", "1",
				"recon_gen", safeMaxStr,
				"recon_owner", b.consumerName,
				"recon_del_dirty", "0",
			).Err()
			actOK, err := reconcileEntryScript.Run(ctx, b.client,
				[]string{b.keys.stream, b.keys.delayed, b.keys.dlq, b.keys.payloads, b.keys.meta, b.keys.bytes},
				b.group, msg.ID, int64(10000), time.Now().UTC().UnixMilli(), got.AckToken, "",
			).Text()
			if err != nil || actOK != "ok" {
				t.Fatalf("expected healthy reconcileEntry during gen=2^53-1 to return ok, got %q err=%v", actOK, err)
			}
			// Inject partial enqueue (payload + stream, no meta) -> must fail with recon_gen overflow BEFORE HSET meta!
			rawP, _ := json.Marshal(&redisContentPayload{ID: "m_p53_partial", From: "a@b.com", To: []string{"c@d.com"}, Subject: "S", Text: "T"})
			_ = b.client.HSet(ctx, b.keys.payloads, "m_p53_partial", string(rawP)).Err()
			partSID, err := b.client.XAdd(ctx, &redis.XAddArgs{Stream: b.keys.stream, Values: map[string]any{"id": "m_p53_partial"}}).Result()
			if err != nil {
				t.Fatalf("XAdd partial: %v", err)
			}
			if _, err := reconcileEntryScript.Run(ctx, b.client,
				[]string{b.keys.stream, b.keys.delayed, b.keys.dlq, b.keys.payloads, b.keys.meta, b.keys.bytes},
				b.group, "m_p53_partial", int64(10000), time.Now().UTC().UnixMilli(), partSID, "",
			).Text(); err == nil || !strings.Contains(err.Error(), "recon_gen overflow") {
				t.Fatalf("expected reconcileEntry partial repair at activeGen=2^53-1 to fail with recon_gen overflow, got err=%v", err)
			}
			if ex, _ := b.client.HExists(ctx, b.keys.meta, "m_p53_partial").Result(); ex {
				t.Fatalf("reconcileEntry wrote meta despite recon_gen overflow!")
			}
		})
	})

	// 6. Rev 10 Finding 2: Corrupt recon_gen (or recon_in_progress) during an active sweep MUST fail closed
	//    BEFORE any mutation across ALL write-barrier Lua scripts: ready Enqueue, scheduled Enqueue, Ack,
	//    CancelScheduled, Nack-retry, Nack-DLQ, promoteDue, ReplayDLQ, PurgeDLQ, reconcileEntry, and abort.
	t.Run("corrupt_recon_gen_during_active_sweep_fails_closed_all_mutations", func(t *testing.T) {
		corruptActiveCases := []struct {
			name   string
			inProg string
			gen    string
		}{
			{"active_gen_invalid", "1", "invalid"},
			{"active_gen_zero", "1", "0"},
			{"active_gen_2pow53", "1", "9007199254740992"},
			{"in_progress_corrupt", "corrupt", "5"},
		}

		for _, tc := range corruptActiveCases {
			t.Run(tc.name, func(t *testing.T) {
				b := newTestRedisBuffer(t, u, uniqueTestNamespace(t, "rt05k_wb_"+tc.name), RedisBufferOptions{
					MaxAttempts:     3,
					ClaimMinIdle:    5 * time.Second,
					PromoteInterval: 10 * time.Minute,
				})

				// Seed healthy fixture items BEFORE corrupting active sweep state:
				// 1. In-flight stream item (for Ack, Nack-retry, Nack-DLQ)
				mInFlight := sampleTestMsg("wb_inflight", 240)
				if err := b.Enqueue(ctx, mInFlight); err != nil {
					t.Fatalf("Enqueue mInFlight: %v", err)
				}
				gotInFlight, err := b.Dequeue(ctx)
				if err != nil {
					t.Fatalf("Dequeue mInFlight: %v", err)
				}

				// 2. Due scheduled item (for CancelScheduled & promoteDue)
				mSched := sampleTestMsg("wb_sched", 220)
				mSched.SendAt = time.Now().UTC().Add(100 * time.Millisecond)
				if err := b.Enqueue(ctx, mSched); err != nil {
					t.Fatalf("Enqueue mSched: %v", err)
				}
				time.Sleep(130 * time.Millisecond) // now due for promoteDueScript

				// 3. DLQ item (for ReplayDLQ & PurgeDLQEntry)
				mDLQ := sampleTestMsg("wb_dlq", 230)
				if err := b.Enqueue(ctx, mDLQ); err != nil {
					t.Fatalf("Enqueue mDLQ: %v", err)
				}
				gotDLQ, err := b.Dequeue(ctx)
				if err != nil {
					t.Fatalf("Dequeue mDLQ: %v", err)
				}
				if err := b.Nack(ctx, gotDLQ.ReceiptID(), MarkPermanent(errors.New("550 perm"))); !IsPermanent(err) {
					t.Fatalf("Nack perm mDLQ: %v", err)
				}
				dlqList, err := b.ListDLQ(ctx, 10)
				if err != nil || len(dlqList) != 1 {
					t.Fatalf("ListDLQ: %+v err=%v", dlqList, err)
				}
				dlqStreamID := dlqList[0].DLQStreamID

				// 4. Partial ready enqueue (payload + stream, missing meta) for reconcileEntryScript repair test
				rawPart, _ := json.Marshal(&redisContentPayload{ID: "wb_partial", From: "a@b.com", To: []string{"c@d.com"}, Subject: "S", Text: "partial"})
				_ = b.client.HSet(ctx, b.keys.payloads, "wb_partial", string(rawPart)).Err()
				partSID, err := b.client.XAdd(ctx, &redis.XAddArgs{Stream: b.keys.stream, Values: map[string]any{"id": "wb_partial"}}).Result()
				if err != nil {
					t.Fatalf("XAdd wb_partial: %v", err)
				}

				streamLenBefore, _ := b.client.XLen(ctx, b.keys.stream).Result()
				delayedCardBefore, _ := b.client.ZCard(ctx, b.keys.delayed).Result()
				dlqLenBefore, _ := b.client.XLen(ctx, b.keys.dlq).Result()

				// Start an active sweep, then inject the corrupt coordination state!
				startRes, err := reconcileBytesScript.Run(ctx, b.client,
					[]string{b.keys.meta, b.keys.bytes},
					"start", b.consumerName, int64(15000),
				).Int64Slice()
				if err != nil || len(startRes) < 2 || startRes[0] != 1 {
					t.Fatalf("start sweep: res=%v err=%v", startRes, err)
				}
				activeGen := startRes[1]
				_ = b.client.HSet(ctx, b.keys.bytes,
					"recon_in_progress", tc.inProg,
					"recon_gen", tc.gen,
					"recon_del_dirty", "0",
				).Err()

				assertCorruptErr := func(op string, err error) {
					t.Helper()
					if err == nil || !strings.Contains(err.Error(), "corrupt coordination field") {
						t.Fatalf("%s must fail closed with corrupt coordination field error, got err=%v", op, err)
					}
				}

				// 1. Ready Enqueue MUST fail closed BEFORE writing payload, stream entry, or meta.
				assertCorruptErr("Ready Enqueue", b.Enqueue(ctx, sampleTestMsg("wb_new_ready", 180)))
				if ex, _ := b.client.HExists(ctx, b.keys.payloads, "wb_new_ready").Result(); ex {
					t.Fatalf("Ready Enqueue wrote payload despite corrupt active sweep!")
				}
				if ex, _ := b.client.HExists(ctx, b.keys.meta, "wb_new_ready").Result(); ex {
					t.Fatalf("Ready Enqueue wrote meta despite corrupt active sweep!")
				}

				// 2. Scheduled Enqueue MUST fail closed BEFORE writing payload, delayed ZSET, or meta.
				mNewSched := sampleTestMsg("wb_new_sched", 180)
				mNewSched.SendAt = time.Now().UTC().Add(time.Hour)
				assertCorruptErr("Scheduled Enqueue", b.Enqueue(ctx, mNewSched))
				if ex, _ := b.client.HExists(ctx, b.keys.payloads, mNewSched.ID).Result(); ex {
					t.Fatalf("Scheduled Enqueue wrote payload despite corrupt active sweep!")
				}
				if _, zErr := b.client.ZScore(ctx, b.keys.delayed, mNewSched.ID).Result(); !errors.Is(zErr, redis.Nil) {
					t.Fatalf("Scheduled Enqueue added delayed member despite corrupt active sweep!")
				}

				// 3. Ack (stream deletion) MUST fail closed BEFORE arming recon_del_dirty or deleting payload/stream/meta.
				assertCorruptErr("Ack(stream)", b.Ack(ctx, gotInFlight.ReceiptID()))
				if d, _ := b.client.HGet(ctx, b.keys.bytes, "recon_del_dirty").Result(); d != "0" {
					t.Fatalf("Ack(stream) mutated recon_del_dirty=%q despite failing closed!", d)
				}
				if ex, _ := b.client.HExists(ctx, b.keys.payloads, mInFlight.ID).Result(); !ex {
					t.Fatalf("Ack(stream) deleted payload despite corrupt active sweep!")
				}
				if ex, _ := b.client.HExists(ctx, b.keys.meta, mInFlight.ID).Result(); !ex {
					t.Fatalf("Ack(stream) deleted meta despite corrupt active sweep!")
				}

				// 4. CancelScheduled (Ack by scheduled msgID) MUST fail closed BEFORE arming dirty or deleting payload/delayed/meta.
				assertCorruptErr("CancelScheduled", b.Ack(ctx, mSched.ID))
				if d, _ := b.client.HGet(ctx, b.keys.bytes, "recon_del_dirty").Result(); d != "0" {
					t.Fatalf("CancelScheduled mutated recon_del_dirty=%q despite failing closed!", d)
				}
				if ex, _ := b.client.HExists(ctx, b.keys.payloads, mSched.ID).Result(); !ex {
					t.Fatalf("CancelScheduled deleted payload despite corrupt active sweep!")
				}
				if _, zErr := b.client.ZScore(ctx, b.keys.delayed, mSched.ID).Result(); zErr != nil {
					t.Fatalf("CancelScheduled removed delayed member despite corrupt active sweep: %v", zErr)
				}

				// 5. Nack transient retry MUST fail closed BEFORE moving entry to delayed or mutating PEL.
				assertCorruptErr("Nack(retry)", b.Nack(ctx, gotInFlight.ReceiptID(), errors.New("451 temp")))
				if _, zErr := b.client.ZScore(ctx, b.keys.delayed, mInFlight.ID).Result(); !errors.Is(zErr, redis.Nil) {
					t.Fatalf("Nack(retry) moved entry to delayed despite corrupt active sweep!")
				}

				// 6. Nack permanent DLQ MUST fail closed BEFORE adding to DLQ or mutating PEL.
				assertCorruptErr("Nack(DLQ)", b.Nack(ctx, gotInFlight.ReceiptID(), MarkPermanent(errors.New("550 perm"))))
				if dlqNow, _ := b.client.XLen(ctx, b.keys.dlq).Result(); dlqNow != dlqLenBefore {
					t.Fatalf("Nack(DLQ) mutated DLQ length (%d -> %d) despite corrupt active sweep!", dlqLenBefore, dlqNow)
				}

				// 7. promoteDueScript MUST fail closed BEFORE moving due scheduled message to stream.
				_, pErr := promoteDueScript.Run(ctx, b.client,
					[]string{b.keys.stream, b.keys.delayed, b.keys.meta, b.keys.bytes},
					time.Now().UTC().UnixMilli(), b.readyCapacity, b.maxStreamBytes, b.promoteBatchSize,
				).Int64Slice()
				assertCorruptErr("promoteDueScript", pErr)
				if _, zErr := b.client.ZScore(ctx, b.keys.delayed, mSched.ID).Result(); zErr != nil {
					t.Fatalf("promoteDueScript removed mSched from delayed despite corrupt active sweep!")
				}

				// 8. ReplayDLQ MUST fail closed BEFORE moving DLQ entry to stream.
				assertCorruptErr("ReplayDLQ", b.ReplayDLQ(ctx, dlqStreamID))
				if dlqNow, _ := b.client.XLen(ctx, b.keys.dlq).Result(); dlqNow != dlqLenBefore {
					t.Fatalf("ReplayDLQ mutated DLQ despite corrupt active sweep!")
				}

				// 9. PurgeDLQEntry MUST fail closed BEFORE arming dirty or deleting DLQ/payload/meta.
				assertCorruptErr("PurgeDLQEntry", b.PurgeDLQEntry(ctx, dlqStreamID))
				if d, _ := b.client.HGet(ctx, b.keys.bytes, "recon_del_dirty").Result(); d != "0" {
					t.Fatalf("PurgeDLQEntry mutated recon_del_dirty=%q despite failing closed!", d)
				}
				if ex, _ := b.client.HExists(ctx, b.keys.payloads, mDLQ.ID).Result(); !ex {
					t.Fatalf("PurgeDLQEntry deleted payload despite corrupt active sweep!")
				}

				// 10. reconcileEntryScript repair MUST fail closed BEFORE writing meta or overwriting recon_gen.
				_, rErr := reconcileEntryScript.Run(ctx, b.client,
					[]string{b.keys.stream, b.keys.delayed, b.keys.dlq, b.keys.payloads, b.keys.meta, b.keys.bytes},
					b.group, "wb_partial", int64(10000), time.Now().UTC().UnixMilli(), partSID, "",
				).Text()
				assertCorruptErr("reconcileEntryScript", rErr)
				if ex, _ := b.client.HExists(ctx, b.keys.meta, "wb_partial").Result(); ex {
					t.Fatalf("reconcileEntryScript wrote meta despite corrupt active sweep!")
				}

				// 11. reconcileBytesScript('abort') MUST fail closed without clearing corrupt state.
				_, aErr := reconcileBytesScript.Run(ctx, b.client,
					[]string{b.keys.meta, b.keys.bytes},
					"abort", activeGen, b.consumerName,
				).Int64()
				assertCorruptErr("reconcileBytesScript(abort)", aErr)

				// Global post-check: queue cardinalities and corrupted fields remain completely untouched!
				if gotSL, _ := b.client.XLen(ctx, b.keys.stream).Result(); gotSL != streamLenBefore {
					t.Fatalf("stream XLEN mutated during failed operations: before=%d after=%d", streamLenBefore, gotSL)
				}
				if gotDC, _ := b.client.ZCard(ctx, b.keys.delayed).Result(); gotDC != delayedCardBefore {
					t.Fatalf("delayed ZCARD mutated during failed operations: before=%d after=%d", delayedCardBefore, gotDC)
				}
				if gotDL, _ := b.client.XLen(ctx, b.keys.dlq).Result(); gotDL != dlqLenBefore {
					t.Fatalf("dlq XLEN mutated during failed operations: before=%d after=%d", dlqLenBefore, gotDL)
				}
				if gotIP, _ := b.client.HGet(ctx, b.keys.bytes, "recon_in_progress").Result(); gotIP != tc.inProg {
					t.Fatalf("corrupted recon_in_progress altered: got=%q want=%q", gotIP, tc.inProg)
				}
				if gotG, _ := b.client.HGet(ctx, b.keys.bytes, "recon_gen").Result(); gotG != tc.gen {
					t.Fatalf("corrupted recon_gen altered: got=%q want=%q", gotG, tc.gen)
				}
			})
		}
	})

	// 7. Rev 11 Finding: Strict per-message meta.rg validation in Lua across reconcileBytesScript('chunk'),
	//    barrier_move_gen (promoteDue, nackRetry, nackDLQ, replayDLQ), and barrier_del_begin/commit
	//    (ackStream, cancelScheduled, purgeDLQ) — invalid/out-of-range/future rg MUST NEVER silently
	//    skip a live message or understate aggregate bytes.
	t.Run("meta_rg_strict_validation_sweep_and_barriers", func(t *testing.T) {
		setMetaRawRG := func(t *testing.T, b *RedisBuffer, msgID string, rawRG string, includeRG bool) {
			t.Helper()
			curRaw, err := b.client.HGet(ctx, b.keys.meta, msgID).Result()
			if err != nil {
				t.Fatalf("HGet meta %s: %v", msgID, err)
			}
			var obj map[string]json.RawMessage
			if err := json.Unmarshal([]byte(curRaw), &obj); err != nil {
				t.Fatalf("Unmarshal meta map %s: %v", msgID, err)
			}
			if includeRG {
				obj["rg"] = json.RawMessage(rawRG)
			} else {
				delete(obj, "rg")
			}
			updated, err := json.Marshal(obj)
			if err != nil {
				t.Fatalf("Marshal meta map %s: %v", msgID, err)
			}
			if err := b.client.HSet(ctx, b.keys.meta, msgID, string(updated)).Err(); err != nil {
				t.Fatalf("HSet meta %s: %v", msgID, err)
			}
		}

		// 7A. Valid meta.rg representations (missing, null, decimal string, legacy JSON number)
		//     all process cleanly during chunked sweep AND active-gen write barriers.
		t.Run("valid_missing_string_and_legacy_numeric_rg_processed_accurately", func(t *testing.T) {
			b := newTestRedisBuffer(t, u, uniqueTestNamespace(t, "rt05k_rg_valid"), RedisBufferOptions{
				MaxAttempts:     3,
				ClaimMinIdle:    5 * time.Second,
				PromoteInterval: 10 * time.Minute,
			})

			mMissing := sampleTestMsg("rg_missing", 210)
			mNull := sampleTestMsg("rg_null", 220)
			mStr := sampleTestMsg("rg_valid_str", 230)
			mLegacy := sampleTestMsg("rg_valid_legacy_num", 240)
			for _, m := range []*Message{mMissing, mNull, mStr, mLegacy} {
				if err := b.Enqueue(ctx, m); err != nil {
					t.Fatalf("Enqueue %s: %v", m.ID, err)
				}
			}

			var wantTotal int64
			for _, m := range []*Message{mMissing, mNull, mStr, mLegacy} {
				rawM, _ := b.client.HGet(ctx, b.keys.meta, m.ID).Result()
				var mm redisMessageMeta
				if err := json.Unmarshal([]byte(rawM), &mm); err != nil {
					t.Fatalf("Unmarshal %s: %v", m.ID, err)
				}
				wantTotal += mm.PayloadBytes
			}

			setMetaRawRG(t, b, mMissing.ID, "", false)
			setMetaRawRG(t, b, mNull.ID, `null`, true)
			setMetaRawRG(t, b, mStr.ID, `"2"`, true)
			setMetaRawRG(t, b, mLegacy.ID, `2`, true)
			// Inject a crafted last_error containing fake non-canonical "rg": 2.0 / "rg": 2e0 substrings
			// into mLegacy to prove Lua's raw top-level JSON scanner ignores string values cleanly!
			rawLegacy, _ := b.client.HGet(ctx, b.keys.meta, mLegacy.ID).Result()
			var legacyMap map[string]json.RawMessage
			_ = json.Unmarshal([]byte(rawLegacy), &legacyMap)
			craftedErrJSON, _ := json.Marshal(`550 fake "rg": 2.0, "RG": 2.0, and "rg": 2e0 inside last_error`)
			legacyMap["last_error"] = craftedErrJSON
			rawLegacyUpdated, _ := json.Marshal(legacyMap)
			_ = b.client.HSet(ctx, b.keys.meta, mLegacy.ID, string(rawLegacyUpdated)).Err()
			_ = b.client.HSet(ctx, b.keys.bytes, "stream", "99999", "recon_gen", "4").Err()

			if _, err := b.Reconcile(ctx); err != nil {
				t.Fatalf("Reconcile with valid missing/null/string/legacy-num rg failed: %v", err)
			}
			if got := getRedisBucketBytes(t, b, "stream"); got != wantTotal {
				t.Fatalf("expected exact sum of all 4 live messages (%d), got %d", wantTotal, got)
			}
			for _, id := range []string{mMissing.ID, mNull.ID, mStr.ID, mLegacy.ID} {
				rawM, _ := b.client.HGet(ctx, b.keys.meta, id).Result()
				var mm redisMessageMeta
				if err := json.Unmarshal([]byte(rawM), &mm); err != nil {
					t.Fatalf("Unmarshal post-sweep %s: %v", id, err)
				}
				if mm.ReconGen != 5 {
					t.Fatalf("expected %s rg upgraded to 5, got %d", id, mm.ReconGen)
				}
			}

			// Verify BOTH valid decimal string AND legacy numeric active-gen equality in barrier_del_commit
			// and barrier_move_gen during an active sweep (gen=6): Ack mMissing (string "6") and
			// Nack-retry mNull (legacy numeric 6), then finish sweep -> exact remaining bytes!
			g1, err := b.Dequeue(ctx)
			if err != nil {
				t.Fatalf("Dequeue g1: %v", err)
			}
			g2, err := b.Dequeue(ctx)
			if err != nil {
				t.Fatalf("Dequeue g2: %v", err)
			}
			startRes, err := reconcileBytesScript.Run(ctx, b.client,
				[]string{b.keys.meta, b.keys.bytes},
				"start", b.consumerName, int64(15000),
			).Int64Slice()
			if err != nil || len(startRes) < 2 || startRes[0] != 1 || startRes[1] != 6 {
				t.Fatalf("start gen=6: res=%v err=%v", startRes, err)
			}
			swept, err := reconcileBytesScript.Run(ctx, b.client,
				[]string{b.keys.meta, b.keys.bytes},
				"chunk", int64(6), b.consumerName, mMissing.ID, mNull.ID, mStr.ID, mLegacy.ID,
			).Int64()
			if err != nil || swept != 4 {
				t.Fatalf("chunk gen=6: swept=%d err=%v", swept, err)
			}
			// Set g2's rg to legacy numeric 6 while g1 keeps decimal string "6".
			setMetaRawRG(t, b, g2.ID, `6`, true)
			var bG1, bG2 int64
			for _, pair := range []struct {
				id  string
				dst *int64
			}{{g1.ID, &bG1}, {g2.ID, &bG2}} {
				rawM, _ := b.client.HGet(ctx, b.keys.meta, pair.id).Result()
				var mm redisMessageMeta
				_ = json.Unmarshal([]byte(rawM), &mm)
				*pair.dst = mm.PayloadBytes
			}

			if err := b.Ack(ctx, g1.ReceiptID()); err != nil {
				t.Fatalf("Ack g1 during gen=6: %v", err)
			}
			if err := b.Nack(ctx, g2.ReceiptID(), errors.New("451 temp")); err != nil {
				t.Fatalf("Nack retry g2 (legacy numeric rg=6) during gen=6: %v", err)
			}
			if _, err := reconcileBytesScript.Run(ctx, b.client,
				[]string{b.keys.meta, b.keys.bytes},
				"finish", int64(6), b.consumerName,
			).Int64(); err != nil {
				t.Fatalf("finish gen=6: %v", err)
			}
			if gotS := getRedisBucketBytes(t, b, "stream"); gotS != wantTotal-bG1-bG2 {
				t.Fatalf("stream bytes mismatch after active-gen string+legacy barriers: got=%d want=%d", gotS, wantTotal-bG1-bG2)
			}
			if gotSc := getRedisBucketBytes(t, b, "scheduled"); gotSc != bG2 {
				t.Fatalf("scheduled bytes mismatch after legacy numeric barrier_move_gen: got=%d want=%d", gotSc, bG2)
			}
		})

		// 7B. Invalid, non-canonical numeric (2.0, 2e0, 2E+0, exponent near 2^53), out-of-range (>= 2^53),
		//     negative, malformed, escaped, duplicate, or future meta.rg MUST NEVER silently skip a live
		//     message during a byte sweep — and Go & Lua MUST agree identically on rejection.
		invalidRGCases := []struct {
			name           string
			rawRG          string
			customInject   func(curRaw string) string // optional raw JSON override for key-escape/duplicate tests
			expectGoReject bool
		}{
			{"num_2_point_0", `2.0`, nil, true},
			{"num_2e0", `2e0`, nil, true},
			{"num_2E_plus_0", `2E+0`, nil, true},
			{"num_exp_near_safe_max", `9.007199254740991e15`, nil, true},
			{"num_exp_2pow53", `9.007199254740992e15`, nil, true},
			{"num_float_rounds_to_safe_int", `9007199254740990.5`, nil, true},
			{"num_safe_max_point_0", `9007199254740991.0`, nil, true},
			{"str_unicode_escape", `"\u0032"`, nil, true},
			{"escaped_key_2_point_0", "", func(curRaw string) string {
				return strings.TrimSuffix(curRaw, "}") + `,"\u0072g":2.0}`
			}, true},
			{"duplicate_key_noncanonical_then_canonical", "", func(curRaw string) string {
				return strings.TrimSuffix(curRaw, "}") + `,"rg":2.0,"rg":2}`
			}, true},
			{"case_variant_RG_str_2", "", func(curRaw string) string {
				return strings.TrimSuffix(curRaw, "}") + `,"RG":"2"}`
			}, true},
			{"case_variant_RG_num_2_point_0", "", func(curRaw string) string {
				return strings.TrimSuffix(curRaw, "}") + `,"RG":2.0}`
			}, true},
			{"case_variant_RG_null", "", func(curRaw string) string {
				return strings.TrimSuffix(curRaw, "}") + `,"RG":null}`
			}, true},
			{"case_variant_Rg_num_2", "", func(curRaw string) string {
				return strings.TrimSuffix(curRaw, "}") + `,"Rg":2}`
			}, true},
			{"case_variant_rG_str_2", "", func(curRaw string) string {
				return strings.TrimSuffix(curRaw, "}") + `,"rG":"2"}`
			}, true},
			{"case_variant_escaped_RG", "", func(curRaw string) string {
				return strings.TrimSuffix(curRaw, "}") + `,"\u0052\u0047":"2"}`
			}, true},
			{"case_variant_escaped_Rg", "", func(curRaw string) string {
				return strings.TrimSuffix(curRaw, "}") + `,"\u0052g":2}`
			}, true},
			{"case_variant_escaped_rG", "", func(curRaw string) string {
				return strings.TrimSuffix(curRaw, "}") + `,"r\u0047":2.0}`
			}, true},
			{"case_variant_duplicate_rg_2_and_RG_2_point_0", "", func(curRaw string) string {
				return strings.TrimSuffix(curRaw, "}") + `,"rg":2,"RG":2.0}`
			}, true},
			{"case_variant_duplicate_RG_2_point_0_and_rg_2", "", func(curRaw string) string {
				return strings.TrimSuffix(curRaw, "}") + `,"RG":2.0,"rg":2}`
			}, true},
			{"case_variant_duplicate_rg_2_and_escaped_RG", "", func(curRaw string) string {
				return strings.TrimSuffix(curRaw, "}") + `,"rg":2,"\u0052G":2.0}`
			}, true},
			{"case_variant_Bucket_field", "", func(curRaw string) string {
				return strings.TrimSuffix(curRaw, "}") + `,"Bucket":"stream"}`
			}, true},
			{"case_variant_unicode_kelvin_bucket", "", func(curRaw string) string {
				return strings.TrimSuffix(curRaw, "}") + `,"buc\u212aet":"stream"}`
			}, true},
			{"case_variant_unicode_long_s_stream_id", "", func(curRaw string) string {
				return strings.TrimSuffix(curRaw, "}") + `,"ſtream_id":"123-0"}`
			}, true},
			{"case_variant_unicode_escaped_long_s_stream_id", "", func(curRaw string) string {
				return strings.TrimSuffix(curRaw, "}") + `,"\u017Ftream_id":"123-0"}`
			}, true},
			{"str_2pow53", `"9007199254740992"`, nil, true},
			{"num_2pow53", `9007199254740992`, nil, true},
			{"str_2pow53_plus_1", `"9007199254740993"`, nil, true},
			{"num_2pow53_plus_1", `9007199254740993`, nil, true},
			{"str_invalid", `"invalid"`, nil, true},
			{"str_negative_1", `"-1"`, nil, true},
			{"num_negative_1", `-1`, nil, true},
			{"str_empty", `""`, nil, true},
			{"num_float", `1.5`, nil, true},
			{"bool_true", `true`, nil, true},
			{"future_gen_gt_active", `"9007199254740991"`, nil, false},
		}

		for _, tc := range invalidRGCases {
			t.Run("sweep_rejects_"+tc.name, func(t *testing.T) {
				ns := uniqueTestNamespace(t, "rt05k_rg_bad_"+tc.name)
				b := newTestRedisBuffer(t, u, ns, RedisBufferOptions{
					ClaimMinIdle:    5 * time.Second,
					PromoteInterval: 10 * time.Minute,
				})
				mHealthy := sampleTestMsg("rg_healthy_peer", 260)
				mBad := sampleTestMsg("rg_corrupt_target", 520)
				if err := b.Enqueue(ctx, mHealthy); err != nil {
					t.Fatalf("Enqueue mHealthy: %v", err)
				}
				if err := b.Enqueue(ctx, mBad); err != nil {
					t.Fatalf("Enqueue mBad: %v", err)
				}
				var bHealthy, bBad int64
				for _, pair := range []struct {
					id  string
					dst *int64
				}{{mHealthy.ID, &bHealthy}, {mBad.ID, &bBad}} {
					rawM, _ := b.client.HGet(ctx, b.keys.meta, pair.id).Result()
					var mm redisMessageMeta
					_ = json.Unmarshal([]byte(rawM), &mm)
					*pair.dst = mm.PayloadBytes
				}

				if tc.customInject != nil {
					curRaw, err := b.client.HGet(ctx, b.keys.meta, mBad.ID).Result()
					if err != nil {
						t.Fatalf("HGet curRaw: %v", err)
					}
					if err := b.client.HSet(ctx, b.keys.meta, mBad.ID, tc.customInject(curRaw)).Err(); err != nil {
						t.Fatalf("HSet customInject: %v", err)
					}
				} else {
					setMetaRawRG(t, b, mBad.ID, tc.rawRG, true)
				}
				badMetaSnapshot, _ := b.client.HGet(ctx, b.keys.meta, mBad.ID).Result()
				_ = b.client.HSet(ctx, b.keys.bytes, "stream", "77777").Err()

				// 0. Assert Go/Lua contract parity: Go json.Unmarshal MUST agree on syntax/representation rejection!
				var goCheck redisMessageMeta
				goErr := json.Unmarshal([]byte(badMetaSnapshot), &goCheck)
				if tc.expectGoReject && goErr == nil {
					t.Fatalf("Go json.Unmarshal accepted non-canonical/invalid meta %s (rg=%d) that Lua rejects!", badMetaSnapshot, goCheck.ReconGen)
				}
				if !tc.expectGoReject && goErr != nil {
					t.Fatalf("Go json.Unmarshal unexpectedly rejected syntactically valid meta %s: %v", badMetaSnapshot, goErr)
				}

				// 1. Direct Reconcile() MUST fail closed (never silently skipping mBad or committing bHealthy only!).
				if _, err := b.Reconcile(ctx); err == nil || !strings.Contains(err.Error(), "corrupt metadata field ") {
					t.Fatalf("Reconcile() must fail closed on case=%s (%s), got err=%v", tc.name, badMetaSnapshot, err)
				}
				if gotB := getRedisBucketBytes(t, b, "stream"); gotB != 77777 {
					t.Fatalf("Reconcile() overwrote stream bytes despite corrupt case=%s: got=%d (understated=%d) want=77777",
						tc.name, gotB, bHealthy)
				}
				if inProg, _ := b.client.HGet(ctx, b.keys.bytes, "recon_in_progress").Result(); inProg != "0" {
					t.Fatalf("expected failed chunk sweep to abort cleanly (recon_in_progress=0), got %q", inProg)
				}
				if curBadMeta, _ := b.client.HGet(ctx, b.keys.meta, mBad.ID).Result(); curBadMeta != badMetaSnapshot {
					t.Fatalf("corrupt mBad metadata was altered: got=%s want=%s", curBadMeta, badMetaSnapshot)
				}

				// 2. Direct reconcileBytes() MUST also fail closed and leave healthy peer untagged in the aborted chunk.
				if _, err := b.reconcileBytes(ctx, true); err == nil || !strings.Contains(err.Error(), "corrupt metadata field ") {
					t.Fatalf("reconcileBytes() must fail closed on case=%s, got err=%v", tc.name, err)
				}
				if gotB := getRedisBucketBytes(t, b, "stream"); gotB != 77777 {
					t.Fatalf("reconcileBytes() committed bytes despite corrupt case=%s: got=%d want=77777", tc.name, gotB)
				}

				// 3. Startup NewRedisBufferWithOptions MUST fail closed on corrupt meta.rg!
				if badInst, err := NewRedisBufferWithOptions(u, ns, "relay_workers", RedisBufferOptions{
					ClaimMinIdle:    5 * time.Second,
					PromoteInterval: 10 * time.Minute,
				}); err == nil {
					_ = badInst.Close()
					t.Fatalf("expected startup NewRedisBufferWithOptions to fail closed on case=%s", tc.name)
				} else if !strings.Contains(err.Error(), "corrupt metadata field ") {
					t.Fatalf("expected corrupt metadata field error on startup, got %v", err)
				}

				// 4. Operator strips corrupt rg -> Reconcile() succeeds and commits EXACT bHealthy + bBad!
				if tc.customInject != nil {
					cleanMeta := redisMessageMeta{
						PayloadBytes: bBad,
						Bucket:       "stream",
						CreatedAtMs:  time.Now().UTC().UnixMilli(),
					}
					rawClean, _ := json.Marshal(&cleanMeta)
					_ = b.client.HSet(ctx, b.keys.meta, mBad.ID, string(rawClean)).Err()
				} else {
					setMetaRawRG(t, b, mBad.ID, "", false)
				}
				if _, err := b.Reconcile(ctx); err != nil {
					t.Fatalf("Reconcile after repairing case=%s failed: %v", tc.name, err)
				}
				if gotB := getRedisBucketBytes(t, b, "stream"); gotB != bHealthy+bBad {
					t.Fatalf("expected exact total bytes=%d after operator repair, got %d", bHealthy+bBad, gotB)
				}
			})
		}

		// 7C. Invalid/non-canonical/case-variant/out-of-range/future meta.rg across barrier_del_begin/commit
		//     and barrier_move_gen (Ack, CancelScheduled, PurgeDLQ, Nack-retry, Nack-DLQ, ReplayDLQ, and
		//     batched promoteDue) MUST fail closed BEFORE mutating payloads, queues, metadata, or recon_del_dirty!
		barrierRGCases := []struct {
			name         string
			rawRG        string
			customInject func(curRaw string) string
		}{
			{"num_2_point_0", `2.0`, nil},
			{"num_2e0", `2e0`, nil},
			{"num_2E_plus_0", `2E+0`, nil},
			{"num_exp_near_safe_max", `9.007199254740991e15`, nil},
			{"case_variant_RG_str_2", "", func(curRaw string) string {
				return strings.TrimSuffix(curRaw, "}") + `,"RG":"2"}`
			}},
			{"case_variant_RG_2_point_0", "", func(curRaw string) string {
				return strings.TrimSuffix(curRaw, "}") + `,"RG":2.0}`
			}},
			{"case_variant_escaped_rG", "", func(curRaw string) string {
				return strings.TrimSuffix(curRaw, "}") + `,"r\u0047":2}`
			}},
			{"case_variant_dup_rg_2_RG_2_point_0", "", func(curRaw string) string {
				return strings.TrimSuffix(curRaw, "}") + `,"rg":2,"RG":2.0}`
			}},
			{"case_variant_unicode_long_s_stream_id", "", func(curRaw string) string {
				return strings.TrimSuffix(curRaw, "}") + `,"ſtream_id":"123-0"}`
			}},
			{"case_variant_unicode_escaped_long_s_stream_id", "", func(curRaw string) string {
				return strings.TrimSuffix(curRaw, "}") + `,"\u017Ftream_id":"123-0"}`
			}},
			{"str_2pow53", `"9007199254740992"`, nil},
			{"num_2pow53_plus_1", `9007199254740993`, nil},
			{"str_invalid", `"invalid"`, nil},
			{"num_negative_1", `-1`, nil},
			{"future_gen_gt_active", `"9007199254740991"`, nil},
		}

		for _, tc := range barrierRGCases {
			t.Run("barriers_reject_"+tc.name, func(t *testing.T) {
				b := newTestRedisBuffer(t, u, uniqueTestNamespace(t, "rt05k_rg_bar_"+tc.name), RedisBufferOptions{
					MaxAttempts:     3,
					ClaimMinIdle:    5 * time.Second,
					PromoteInterval: 10 * time.Minute,
				})

				// Seed: in-flight stream item, 2 due scheduled items (1 healthy + 1 corrupt rg), and 1 DLQ item.
				mInFlight := sampleTestMsg("bar_inflight", 240)
				if err := b.Enqueue(ctx, mInFlight); err != nil {
					t.Fatalf("Enqueue mInFlight: %v", err)
				}
				gotInFlight, err := b.Dequeue(ctx)
				if err != nil {
					t.Fatalf("Dequeue mInFlight: %v", err)
				}

				mSchedOK := sampleTestMsg("bar_sched_ok", 200)
				mSchedOK.SendAt = time.Now().UTC().Add(80 * time.Millisecond)
				mSchedBad := sampleTestMsg("bar_sched_bad", 210)
				mSchedBad.SendAt = time.Now().UTC().Add(90 * time.Millisecond)
				if err := b.Enqueue(ctx, mSchedOK); err != nil {
					t.Fatalf("Enqueue mSchedOK: %v", err)
				}
				if err := b.Enqueue(ctx, mSchedBad); err != nil {
					t.Fatalf("Enqueue mSchedBad: %v", err)
				}
				time.Sleep(120 * time.Millisecond)

				mDLQ := sampleTestMsg("bar_dlq", 230)
				if err := b.Enqueue(ctx, mDLQ); err != nil {
					t.Fatalf("Enqueue mDLQ: %v", err)
				}
				gotDLQ, err := b.Dequeue(ctx)
				if err != nil {
					t.Fatalf("Dequeue mDLQ: %v", err)
				}
				if err := b.Nack(ctx, gotDLQ.ReceiptID(), MarkPermanent(errors.New("550 perm"))); !IsPermanent(err) {
					t.Fatalf("Nack perm mDLQ: %v", err)
				}
				dlqList, err := b.ListDLQ(ctx, 10)
				if err != nil || len(dlqList) != 1 {
					t.Fatalf("ListDLQ: %+v err=%v", dlqList, err)
				}
				dlqStreamID := dlqList[0].DLQStreamID

				streamLenBefore, _ := b.client.XLen(ctx, b.keys.stream).Result()
				delayedCardBefore, _ := b.client.ZCard(ctx, b.keys.delayed).Result()
				dlqLenBefore, _ := b.client.XLen(ctx, b.keys.dlq).Result()

				// Start a healthy active sweep (gen=1), then corrupt meta.rg on the target entries!
				startRes, err := reconcileBytesScript.Run(ctx, b.client,
					[]string{b.keys.meta, b.keys.bytes},
					"start", b.consumerName, int64(15000),
				).Int64Slice()
				if err != nil || len(startRes) < 2 || startRes[0] != 1 {
					t.Fatalf("start sweep: res=%v err=%v", startRes, err)
				}
				injectBarrierMeta := func(id string) {
					t.Helper()
					if tc.customInject != nil {
						curRaw, err := b.client.HGet(ctx, b.keys.meta, id).Result()
						if err != nil {
							t.Fatalf("HGet %s: %v", id, err)
						}
						if err := b.client.HSet(ctx, b.keys.meta, id, tc.customInject(curRaw)).Err(); err != nil {
							t.Fatalf("HSet %s: %v", id, err)
						}
					} else {
						setMetaRawRG(t, b, id, tc.rawRG, true)
					}
				}
				injectBarrierMeta(mInFlight.ID)
				injectBarrierMeta(mSchedBad.ID)
				injectBarrierMeta(mDLQ.ID)

				assertCorruptRG := func(op string, err error) {
					t.Helper()
					if err == nil || !strings.Contains(err.Error(), "corrupt metadata field ") {
						t.Fatalf("%s must fail closed with corrupt metadata field error on case=%s, got err=%v", op, tc.name, err)
					}
				}

				// 1. Ack (barrier_del_begin/commit) fails BEFORE dirty++ or deleting payload/meta.
				assertCorruptRG("Ack(stream)", b.Ack(ctx, gotInFlight.ReceiptID()))
				if d, _ := b.client.HGet(ctx, b.keys.bytes, "recon_del_dirty").Result(); d != "0" {
					t.Fatalf("Ack mutated recon_del_dirty=%q despite corrupt rg=%s", d, tc.rawRG)
				}
				if ex, _ := b.client.HExists(ctx, b.keys.payloads, mInFlight.ID).Result(); !ex {
					t.Fatalf("Ack deleted payload despite corrupt rg=%s", tc.rawRG)
				}

				// 2. CancelScheduled (barrier_del_begin/commit) fails BEFORE dirty++ or deleting payload/delayed/meta.
				assertCorruptRG("CancelScheduled", b.Ack(ctx, mSchedBad.ID))
				if d, _ := b.client.HGet(ctx, b.keys.bytes, "recon_del_dirty").Result(); d != "0" {
					t.Fatalf("CancelScheduled mutated recon_del_dirty=%q despite corrupt rg=%s", d, tc.rawRG)
				}
				if ex, _ := b.client.HExists(ctx, b.keys.payloads, mSchedBad.ID).Result(); !ex {
					t.Fatalf("CancelScheduled deleted payload despite corrupt rg=%s", tc.rawRG)
				}

				// 3. PurgeDLQEntry (barrier_del_begin/commit) fails BEFORE dirty++ or deleting DLQ/payload/meta.
				assertCorruptRG("PurgeDLQEntry", b.PurgeDLQEntry(ctx, dlqStreamID))
				if d, _ := b.client.HGet(ctx, b.keys.bytes, "recon_del_dirty").Result(); d != "0" {
					t.Fatalf("PurgeDLQEntry mutated recon_del_dirty=%q despite corrupt rg=%s", d, tc.rawRG)
				}
				if ex, _ := b.client.HExists(ctx, b.keys.payloads, mDLQ.ID).Result(); !ex {
					t.Fatalf("PurgeDLQEntry deleted payload despite corrupt rg=%s", tc.rawRG)
				}

				// 4. Nack retry (barrier_move_gen) fails BEFORE moving to delayed or modifying PEL.
				assertCorruptRG("Nack(retry)", b.Nack(ctx, gotInFlight.ReceiptID(), errors.New("451 temp")))
				if _, zErr := b.client.ZScore(ctx, b.keys.delayed, mInFlight.ID).Result(); !errors.Is(zErr, redis.Nil) {
					t.Fatalf("Nack(retry) moved entry to delayed despite corrupt rg=%s", tc.rawRG)
				}

				// 5. Nack DLQ (barrier_move_gen) fails BEFORE adding to DLQ or modifying PEL.
				assertCorruptRG("Nack(DLQ)", b.Nack(ctx, gotInFlight.ReceiptID(), MarkPermanent(errors.New("550 perm"))))

				// 6. ReplayDLQ (barrier_move_gen) fails BEFORE adding to stream or removing from DLQ.
				assertCorruptRG("ReplayDLQ", b.ReplayDLQ(ctx, dlqStreamID))

				// 7. promoteDueScript (two-phase batch with 1 healthy + 1 corrupt rg) fails with ZERO items promoted!
				_, pErr := promoteDueScript.Run(ctx, b.client,
					[]string{b.keys.stream, b.keys.delayed, b.keys.meta, b.keys.bytes},
					time.Now().UTC().UnixMilli(), b.readyCapacity, b.maxStreamBytes, b.promoteBatchSize,
				).Int64Slice()
				assertCorruptRG("promoteDueScript", pErr)

				// Global invariant: NOT A SINGLE queue cardinality changed across all 7 failed barrier calls!
				if gotSL, _ := b.client.XLen(ctx, b.keys.stream).Result(); gotSL != streamLenBefore {
					t.Fatalf("stream XLEN mutated on corrupt rg=%s: before=%d after=%d", tc.rawRG, streamLenBefore, gotSL)
				}
				if gotDC, _ := b.client.ZCard(ctx, b.keys.delayed).Result(); gotDC != delayedCardBefore {
					t.Fatalf("delayed ZCARD mutated on corrupt rg=%s (healthy mSchedOK must not partially promote!): before=%d after=%d",
						tc.rawRG, delayedCardBefore, gotDC)
				}
				if gotDL, _ := b.client.XLen(ctx, b.keys.dlq).Result(); gotDL != dlqLenBefore {
					t.Fatalf("dlq XLEN mutated on corrupt rg=%s: before=%d after=%d", tc.rawRG, dlqLenBefore, gotDL)
				}
			})
		}
	})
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
