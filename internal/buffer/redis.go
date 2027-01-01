package buffer

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dropin-labs/drop-relay/internal/metrics"
	"github.com/redis/go-redis/v9"
)

const (
	redisDepthCacheTTL         = 5 * time.Second
	redisDepthRefreshTimeout   = 2 * time.Second
	defaultRedisMaxBufferBytes = 134217728 // 128 MiB (bucket "stream")
	defaultRedisMaxSchedBytes  = 134217728 // 128 MiB (bucket "scheduled")
	defaultRedisMaxDLQBytes    = 67108864  // 64 MiB  (bucket "dlq")
	defaultRedisMaxMsgSize     = 26214400  // 25 MiB
	defaultRedisDLQMaxEntries  = 10000
	defaultRedisClaimMinIdle   = 90 * time.Second
	defaultRedisPromoteIntvl   = 500 * time.Millisecond
	defaultRedisPromoteBatch   = 16
	defaultRedisParkedRetryInt = 2 * time.Second
	defaultRedisReconcileInt   = 5 * time.Minute
	defaultRedisConsumerGCInt  = 5 * time.Minute
	redisReclaimedQueueSize    = 32
)

// RedisBufferOptions tunes capacity, byte ceilings, recovery leases, and topology for RedisBuffer.
//
// Supported topologies in v0.3.0: Standalone and Redis Cluster. Redis Sentinel is out of scope.
//
// Durability note: Lua scripts provide atomic command isolation, NOT SQL-style rollback on mid-script
// errors. Production Redis deployments should run with AOF enabled (`--appendonly yes`),
// `--maxmemory > 0`, and `--maxmemory-policy noeviction`. `appendfsync everysec` carries an ~1s
// disaster loss window; `appendfsync always` increases durability at significant write IOPS cost.
// Async primary-replica failover also carries a replication-lag loss window. For single-node
// per-message fsync durability, DiskBuffer remains the recommended default.
type RedisBufferOptions struct {
	ReadyCapacity          int
	ScheduledCapacity      int
	MaxAttempts            int
	MaxMessageSize         int64
	MaxBufferBytes         int64 // logical payload byte ceiling for bucket "stream"
	MaxScheduledBytes      int64 // logical payload byte ceiling for bucket "scheduled"
	MaxDLQBytes            int64 // logical payload byte ceiling for bucket "dlq"
	DLQMaxEntries          int
	ClaimMinIdle           time.Duration
	PromoteInterval        time.Duration
	PromoteBatchSize       int
	ParkedReattemptIntvl   time.Duration
	ReconcileInterval      time.Duration
	MaxDeliveries          int // 0 => auto: max(MaxAttempts*2, 10)
	ClusterMode            bool
	ExternalConfigVerified bool // opt-in when CONFIG GET is ACL-blocked and verified externally
}

// DLQEntry represents an inspectable dead-letter entry stored in the Redis DLQ stream.
type DLQEntry struct {
	DLQStreamID string    `json:"dlq_stream_id"`
	MessageID   string    `json:"message_id"`
	Reason      string    `json:"reason"`
	Error       string    `json:"error,omitempty"`
	FailedAt    time.Time `json:"failed_at"`
	Attempts    int       `json:"attempts"`
	Bytes       int64     `json:"payload_bytes"`
}

// redisKeySet holds the six hash-slot co-located keys for a single logical spool namespace.
//
// Single-slot Cluster note: All six keys share one CRC-16/XMODEM hash tag so multi-key Lua
// scripts execute atomically in Redis Cluster with primary/replica failover. A single logical
// REDIS_STREAM does not shard across multiple Cluster primaries.
type redisKeySet struct {
	stream   string // {tag}:stream   — lightweight {id} refs (authoritative ready + PEL)
	delayed  string // {tag}:delayed  — ZSET score=due_ms member=msgID
	dlq      string // {tag}:dlq      — lightweight {id,reason,error,failed_at} refs
	payloads string // {tag}:payloads — Hash msgID -> immutable content JSON
	meta     string // {tag}:meta     — Hash msgID -> mutable delivery metadata & reservation index
	bytes    string // {tag}:bytes    — Hash "stream"|"scheduled"|"dlq" -> atomic payload byte totals
	slot     uint16
}

// redisContentPayload stores immutable message content written once on Enqueue.
type redisContentPayload struct {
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
	EnqueuedAt time.Time         `json:"enqueued_at"`
}

// redisMessageMeta stores small mutable metadata (~180 B) and authoritative byte-accounting bucket.
// Redis PEL is the sole authoritative source of in-flight ownership; no "in_flight" field is kept here.
type redisMessageMeta struct {
	Attempts        int    `json:"attempts"`
	LastError       string `json:"last_error,omitempty"`
	SendAtMs        int64  `json:"send_at_ms,omitempty"`
	PayloadBytes    int64  `json:"payload_bytes"`
	Bucket          string `json:"bucket"` // "stream" | "scheduled" | "dlq"
	StreamID        string `json:"stream_id,omitempty"`
	DLQID           string `json:"dlq_id,omitempty"`
	ParkedReason    string `json:"parked_reason,omitempty"` // "" | "retry_full" | "dlq_full"
	ParkedDLQReason string `json:"parked_dlq_reason,omitempty"`
	ParkedAtMs      int64  `json:"parked_at_ms,omitempty"`
	CreatedAtMs     int64  `json:"created_at_ms"`
}

type leaseState uint8

const (
	leaseActiveInFlight leaseState = iota
	leaseParkedRetryFull
	leaseParkedDLQFull
)

type localLease struct {
	streamID        string
	msgID           string
	attempts        int
	state           leaseState
	parkedAttempts  int
	parkedLastErr   string
	parkedDLQReason string
	parkedNextMs    int64
}

// RedisBuffer implements Buffer backed by Redis Streams with payload indirection,
// atomic byte-budget accounting, fenced PEL ownership, ZSET scheduling, non-destructive DLQ,
// lease heartbeats, and atomic per-message reconciliation.
type RedisBuffer struct {
	client       redis.UniversalClient
	keys         redisKeySet
	group        string
	consumerName string
	clusterMode  bool

	readyCapacity     int
	scheduledCapacity int
	retryReserveCount int
	maxAttempts       int
	maxDeliveries     int
	maxStreamBytes    int64
	maxScheduledBytes int64
	retryReserveBytes int64
	maxDLQBytes       int64
	dlqMaxEntries     int

	claimMinIdle         time.Duration
	promoteInterval      time.Duration
	promoteBatchSize     int
	parkedReattemptIntvl time.Duration
	reconcileInterval    time.Duration

	leasesMu      sync.Mutex
	leases        map[string]*localLease // streamID -> lease
	msgIDToStream map[string]string      // msgID -> streamID fallback

	reclaimedCh chan *Message

	readyCache       atomic.Int64 // XLEN(stream) = waiting + in-flight (matches QueueStats.Ready)
	scheduledCache   atomic.Int64 // ZCARD(delayed)
	inFlightCache    atomic.Int64 // XPENDING summary count
	dlqCache         atomic.Int64 // XLEN(dlq)
	depthUpdatedAt   atomic.Int64
	depthAttemptedAt atomic.Int64
	refreshing       atomic.Bool

	closed    atomic.Bool
	bgMu      sync.Mutex
	bgCtx     context.Context
	bgCancel  context.CancelFunc
	bgWg      sync.WaitGroup
	dequeueWg sync.WaitGroup
}

// ── 11 Atomic Redis Lua Scripts ───────────────────────────────────────────────

const luaHelpers = `
local function check_type(k, expected)
	local t = redis.call('TYPE', k)['ok']
	if t ~= 'none' and t ~= expected then
		return redis.error_reply('WRONGTYPE expected ' .. expected .. ' for ' .. k .. ', got ' .. t)
	end
	return nil
end

local function get_bytes(bytes_key, bucket)
	return tonumber(redis.call('HGET', bytes_key, bucket) or '0') or 0
end

local function decr_bytes(bytes_key, bucket, delta)
	if not delta or delta <= 0 or not bucket or bucket == '' then
		return
	end
	local cur = get_bytes(bytes_key, bucket)
	local nextv = cur - delta
	if nextv < 0 then
		nextv = 0
	end
	redis.call('HSET', bytes_key, bucket, tostring(nextv))
end

local function incr_bytes(bytes_key, bucket, delta)
	if not delta or delta <= 0 or not bucket or bucket == '' then
		return
	end
	redis.call('HINCRBY', bytes_key, bucket, delta)
end
`

// 1. enqueueReadyScript
// KEYS: [stream, payloads, meta, bytes]
// ARGV: [readyCap, maxStreamBytes, msgID, payloadBytes, contentJSON, metaJSON]
// Returns: 1 ok, 0 ErrBufferFull, -1 ErrDuplicateID
var enqueueReadyScript = redis.NewScript(luaHelpers + `
local err = check_type(KEYS[1], 'stream') or check_type(KEYS[2], 'hash') or check_type(KEYS[3], 'hash') or check_type(KEYS[4], 'hash')
if err then return err end

local readyCap = tonumber(ARGV[1])
local maxStreamBytes = tonumber(ARGV[2])
local msgID = ARGV[3]
local payloadBytes = tonumber(ARGV[4])
local contentJSON = ARGV[5]
local metaJSON = ARGV[6]

if redis.call('HEXISTS', KEYS[3], msgID) == 1 then
	return -1
end
if redis.call('XLEN', KEYS[1]) >= readyCap then
	return 0
end
if get_bytes(KEYS[4], 'stream') + payloadBytes > maxStreamBytes then
	return 0
end

-- Write largest value first so maxmemory OOM fails before mutating queue membership.
redis.call('HSET', KEYS[2], msgID, contentJSON)
local sid = redis.call('XADD', KEYS[1], '*', 'id', msgID)
local m = cjson.decode(metaJSON)
m['stream_id'] = sid
m['bucket'] = 'stream'
redis.call('HSET', KEYS[3], msgID, cjson.encode(m))
incr_bytes(KEYS[4], 'stream', payloadBytes)
return 1
`)

// 2. enqueueScheduledScript
// KEYS: [delayed, payloads, meta, bytes]
// ARGV: [schedCap, maxSchedBytes, msgID, dueMs, payloadBytes, contentJSON, metaJSON]
// Returns: 1 ok, 0 ErrBufferFull, -1 ErrDuplicateID
var enqueueScheduledScript = redis.NewScript(luaHelpers + `
local err = check_type(KEYS[1], 'zset') or check_type(KEYS[2], 'hash') or check_type(KEYS[3], 'hash') or check_type(KEYS[4], 'hash')
if err then return err end

local schedCap = tonumber(ARGV[1])
local maxSchedBytes = tonumber(ARGV[2])
local msgID = ARGV[3]
local dueMs = tonumber(ARGV[4])
local payloadBytes = tonumber(ARGV[5])
local contentJSON = ARGV[6]
local metaJSON = ARGV[7]

if redis.call('HEXISTS', KEYS[3], msgID) == 1 then
	return -1
end
if redis.call('ZCARD', KEYS[1]) >= schedCap then
	return 0
end
if get_bytes(KEYS[4], 'scheduled') + payloadBytes > maxSchedBytes then
	return 0
end

redis.call('HSET', KEYS[2], msgID, contentJSON)
redis.call('HSET', KEYS[3], msgID, metaJSON)
incr_bytes(KEYS[4], 'scheduled', payloadBytes)
redis.call('ZADD', KEYS[1], dueMs, msgID)
return 1
`)

// 3. promoteDueScript — O(K) payload-size-independent promotion (NEVER accesses payloads hash)
// KEYS: [stream, delayed, meta, bytes]
// ARGV: [nowMs, readyCap, maxStreamBytes, batchSize]
// Returns: {promotedCount, promotedBytes}
var promoteDueScript = redis.NewScript(luaHelpers + `
local err = check_type(KEYS[1], 'stream') or check_type(KEYS[2], 'zset') or check_type(KEYS[3], 'hash') or check_type(KEYS[4], 'hash')
if err then return err end

local nowMs = tonumber(ARGV[1])
local readyCap = tonumber(ARGV[2])
local maxStreamBytes = tonumber(ARGV[3])
local batchSize = tonumber(ARGV[4])

local curLen = redis.call('XLEN', KEYS[1])
local avail = readyCap - curLen
if avail <= 0 then
	return {0, 0}
end
local limit = batchSize
if avail < limit then
	limit = avail
end

local ids = redis.call('ZRANGEBYSCORE', KEYS[2], '-inf', nowMs, 'LIMIT', 0, limit)
if #ids == 0 then
	return {0, 0}
end

local curStreamBytes = get_bytes(KEYS[4], 'stream')
local promoted = 0
local promotedBytes = 0

for _, id in ipairs(ids) do
	local rawMeta = redis.call('HGET', KEYS[3], id)
	if not rawMeta then
		-- Orphan delayed member without metadata; remove cleanly.
		redis.call('ZREM', KEYS[2], id)
	else
		local m = cjson.decode(rawMeta)
		local b = tonumber(m['payload_bytes']) or 0
		if curStreamBytes + b > maxStreamBytes then
			break
		end
		local sid = redis.call('XADD', KEYS[1], '*', 'id', id)
		redis.call('ZREM', KEYS[2], id)
		m['bucket'] = 'stream'
		m['stream_id'] = sid
		m['parked_reason'] = ''
		m['parked_at_ms'] = 0
		redis.call('HSET', KEYS[3], id, cjson.encode(m))
		decr_bytes(KEYS[4], 'scheduled', b)
		incr_bytes(KEYS[4], 'stream', b)
		curStreamBytes = curStreamBytes + b
		promoted = promoted + 1
		promotedBytes = promotedBytes + b
	end
end

return {promoted, promotedBytes}
`)

// 4. ackStreamScript — PEL-owner fenced atomic XACK + XDEL + payload/meta cleanup + byte release
// KEYS: [stream, payloads, meta, bytes]
// ARGV: [group, streamID, consumerName, msgID]
// Returns: 1 acked, 0 already completed (idempotent), -1 ErrLeaseLost
var ackStreamScript = redis.NewScript(luaHelpers + `
local err = check_type(KEYS[1], 'stream') or check_type(KEYS[2], 'hash') or check_type(KEYS[3], 'hash') or check_type(KEYS[4], 'hash')
if err then return err end

local group = ARGV[1]
local sid = ARGV[2]
local consumer = ARGV[3]
local msgID = ARGV[4]

local p = redis.call('XPENDING', KEYS[1], group, sid, sid, 1)
if #p == 0 then
	return 0
end
if p[1][2] ~= consumer then
	return -1
end

if msgID == '' then
	local entries = redis.call('XRANGE', KEYS[1], sid, sid)
	if #entries > 0 then
		local fields = entries[1][2]
		for i = 1, #fields, 2 do
			if fields[i] == 'id' then
				msgID = fields[i + 1]
				break
			end
		end
	end
end

local b = 0
local bucket = 'stream'
if msgID ~= '' then
	local rawMeta = redis.call('HGET', KEYS[3], msgID)
	if rawMeta then
		local m = cjson.decode(rawMeta)
		b = tonumber(m['payload_bytes']) or 0
		if m['bucket'] and m['bucket'] ~= '' then
			bucket = m['bucket']
		end
	end
end

redis.call('XACK', KEYS[1], group, sid)
redis.call('XDEL', KEYS[1], sid)
if msgID ~= '' then
	redis.call('HDEL', KEYS[2], msgID)
	redis.call('HDEL', KEYS[3], msgID)
	decr_bytes(KEYS[4], bucket, b)
end
return 1
`)

// 5. cancelScheduledScript — cancels a message strictly in the scheduled bucket
// KEYS: [delayed, payloads, meta, bytes]
// ARGV: [msgID]
// Returns: 1 cancelled, 0 not found, -1 not in scheduled bucket
var cancelScheduledScript = redis.NewScript(luaHelpers + `
local err = check_type(KEYS[1], 'zset') or check_type(KEYS[2], 'hash') or check_type(KEYS[3], 'hash') or check_type(KEYS[4], 'hash')
if err then return err end

local msgID = ARGV[1]
local rawMeta = redis.call('HGET', KEYS[3], msgID)
if not rawMeta then
	return 0
end
local m = cjson.decode(rawMeta)
if m['bucket'] ~= 'scheduled' then
	return -1
end

local b = tonumber(m['payload_bytes']) or 0
redis.call('ZREM', KEYS[1], msgID)
redis.call('HDEL', KEYS[2], msgID)
redis.call('HDEL', KEYS[3], msgID)
decr_bytes(KEYS[4], 'scheduled', b)
return 1
`)

// 6. nackRetryScript — zero payload rewrite; PEL-fenced; preserves PEL entry when delayed+reserve is full
// KEYS: [stream, delayed, meta, bytes]
// ARGV: [group, streamID, consumerName, msgID, nextRetryMs, maxDelayedCount, maxDelayedBytes, newAttempts, lastErr, nowMs]
// Returns: 1 retried, -1 ErrLeaseLost, -2 ErrBufferFull (parked in PEL)
var nackRetryScript = redis.NewScript(luaHelpers + `
local err = check_type(KEYS[1], 'stream') or check_type(KEYS[2], 'zset') or check_type(KEYS[3], 'hash') or check_type(KEYS[4], 'hash')
if err then return err end

local group = ARGV[1]
local sid = ARGV[2]
local consumer = ARGV[3]
local msgID = ARGV[4]
local nextRetryMs = tonumber(ARGV[5])
local maxDelayedCount = tonumber(ARGV[6])
local maxDelayedBytes = tonumber(ARGV[7])
local newAttempts = tonumber(ARGV[8])
local lastErr = ARGV[9]
local nowMs = tonumber(ARGV[10])

local p = redis.call('XPENDING', KEYS[1], group, sid, sid, 1)
if #p == 0 or p[1][2] ~= consumer then
	return -1
end

local rawMeta = redis.call('HGET', KEYS[3], msgID)
if not rawMeta then
	return -1
end
local m = cjson.decode(rawMeta)
local b = tonumber(m['payload_bytes']) or 0

local curCount = redis.call('ZCARD', KEYS[2])
local curSchedBytes = get_bytes(KEYS[4], 'scheduled')
if curCount >= maxDelayedCount or (curSchedBytes + b > maxDelayedBytes) then
	-- Do NOT XACK/XDEL: mark parked_reason so recovery bypasses poison-pill MaxDeliveries.
	m['parked_reason'] = 'retry_full'
	m['parked_at_ms'] = nowMs
	m['last_error'] = lastErr
	redis.call('HSET', KEYS[3], msgID, cjson.encode(m))
	return -2
end

redis.call('ZADD', KEYS[2], nextRetryMs, msgID)
redis.call('XACK', KEYS[1], group, sid)
redis.call('XDEL', KEYS[1], sid)
m['attempts'] = newAttempts
m['last_error'] = lastErr
m['send_at_ms'] = nextRetryMs
m['bucket'] = 'scheduled'
m['stream_id'] = ''
m['parked_reason'] = ''
m['parked_dlq_reason'] = ''
m['parked_at_ms'] = 0
redis.call('HSET', KEYS[3], msgID, cjson.encode(m))
decr_bytes(KEYS[4], 'stream', b)
incr_bytes(KEYS[4], 'scheduled', b)
return 1
`)

// 7. nackDLQScript — zero payload copy, non-destructive admission control (NO MAXLEN trimming)
// KEYS: [stream, dlq, meta, bytes]
// ARGV: [group, streamID, consumerName, msgID, reason, lastErr, newAttempts, dlqMaxEntries, maxDLQBytes, nowMs]
// Returns: 1 dead-lettered, -1 ErrLeaseLost, -3 ErrDLQFull (parked in PEL)
var nackDLQScript = redis.NewScript(luaHelpers + `
local err = check_type(KEYS[1], 'stream') or check_type(KEYS[2], 'stream') or check_type(KEYS[3], 'hash') or check_type(KEYS[4], 'hash')
if err then return err end

local group = ARGV[1]
local sid = ARGV[2]
local consumer = ARGV[3]
local msgID = ARGV[4]
local reason = ARGV[5]
local lastErr = ARGV[6]
local newAttempts = tonumber(ARGV[7])
local dlqMaxEntries = tonumber(ARGV[8])
local maxDLQBytes = tonumber(ARGV[9])
local nowMs = tonumber(ARGV[10])

local p = redis.call('XPENDING', KEYS[1], group, sid, sid, 1)
if #p == 0 or p[1][2] ~= consumer then
	return -1
end

local rawMeta = redis.call('HGET', KEYS[3], msgID)
if not rawMeta then
	return -1
end
local m = cjson.decode(rawMeta)
local b = tonumber(m['payload_bytes']) or 0

local curDLQCount = redis.call('XLEN', KEYS[2])
local curDLQBytes = get_bytes(KEYS[4], 'dlq')
if curDLQCount >= dlqMaxEntries or (curDLQBytes + b > maxDLQBytes) then
	-- Do NOT XACK/XDEL or trim older DLQ entries: park safely in PEL.
	m['parked_reason'] = 'dlq_full'
	m['parked_dlq_reason'] = reason
	m['parked_at_ms'] = nowMs
	m['last_error'] = lastErr
	redis.call('HSET', KEYS[3], msgID, cjson.encode(m))
	return -3
end

local did = redis.call('XADD', KEYS[2], '*', 'id', msgID, 'reason', reason, 'error', lastErr, 'failed_at', tostring(nowMs))
redis.call('XACK', KEYS[1], group, sid)
redis.call('XDEL', KEYS[1], sid)
m['attempts'] = newAttempts
m['last_error'] = lastErr
m['bucket'] = 'dlq'
m['stream_id'] = ''
m['dlq_id'] = did
m['parked_reason'] = ''
m['parked_dlq_reason'] = ''
m['parked_at_ms'] = 0
redis.call('HSET', KEYS[3], msgID, cjson.encode(m))
decr_bytes(KEYS[4], 'stream', b)
incr_bytes(KEYS[4], 'dlq', b)
return 1
`)

// 8. renewLeaseScript — fenced XCLAIM IDLE 0 JUSTID heartbeat (does NOT increment delivery_count)
// KEYS: [stream]
// ARGV: [group, consumerName, streamID1, streamID2, ...]
// Returns: number of entries renewed
var renewLeaseScript = redis.NewScript(luaHelpers + `
local err = check_type(KEYS[1], 'stream')
if err then return err end

local group = ARGV[1]
local consumer = ARGV[2]
local renewed = 0

for i = 3, #ARGV do
	local sid = ARGV[i]
	local p = redis.call('XPENDING', KEYS[1], group, sid, sid, 1)
	if #p == 1 and p[1][2] == consumer then
		redis.call('XCLAIM', KEYS[1], group, consumer, 0, sid, 'IDLE', 0, 'JUSTID')
		renewed = renewed + 1
	end
end
return renewed
`)

// 9. replayDLQScript — zero payload copy administrative replay from DLQ back to active stream
// KEYS: [dlq, stream, meta, bytes]
// ARGV: [dlqStreamID, readyCap, maxStreamBytes]
// Returns: 1 replayed, 0 ErrNotFound, -2 ErrBufferFull
var replayDLQScript = redis.NewScript(luaHelpers + `
local err = check_type(KEYS[1], 'stream') or check_type(KEYS[2], 'stream') or check_type(KEYS[3], 'hash') or check_type(KEYS[4], 'hash')
if err then return err end

local did = ARGV[1]
local readyCap = tonumber(ARGV[2])
local maxStreamBytes = tonumber(ARGV[3])

local entries = redis.call('XRANGE', KEYS[1], did, did)
if #entries == 0 then
	return 0
end
local msgID = ''
local fields = entries[1][2]
for i = 1, #fields, 2 do
	if fields[i] == 'id' then
		msgID = fields[i + 1]
		break
	end
end
if msgID == '' then
	return 0
end

local rawMeta = redis.call('HGET', KEYS[3], msgID)
if not rawMeta then
	return 0
end
local m = cjson.decode(rawMeta)
local b = tonumber(m['payload_bytes']) or 0

if redis.call('XLEN', KEYS[2]) >= readyCap or (get_bytes(KEYS[4], 'stream') + b > maxStreamBytes) then
	return -2
end

local sid = redis.call('XADD', KEYS[2], '*', 'id', msgID)
redis.call('XDEL', KEYS[1], did)
m['attempts'] = 0
m['last_error'] = ''
m['send_at_ms'] = 0
m['bucket'] = 'stream'
m['stream_id'] = sid
m['dlq_id'] = ''
m['parked_reason'] = ''
m['parked_dlq_reason'] = ''
m['parked_at_ms'] = 0
redis.call('HSET', KEYS[3], msgID, cjson.encode(m))
decr_bytes(KEYS[4], 'dlq', b)
incr_bytes(KEYS[4], 'stream', b)
return 1
`)

// 10. purgeDLQScript — explicit operator-controlled deletion of a DLQ entry and its payload
// KEYS: [dlq, payloads, meta, bytes]
// ARGV: [dlqStreamID]
// Returns: 1 purged, 0 ErrNotFound
var purgeDLQScript = redis.NewScript(luaHelpers + `
local err = check_type(KEYS[1], 'stream') or check_type(KEYS[2], 'hash') or check_type(KEYS[3], 'hash') or check_type(KEYS[4], 'hash')
if err then return err end

local did = ARGV[1]
local entries = redis.call('XRANGE', KEYS[1], did, did)
if #entries == 0 then
	return 0
end
local msgID = ''
local fields = entries[1][2]
for i = 1, #fields, 2 do
	if fields[i] == 'id' then
		msgID = fields[i + 1]
		break
	end
end

local b = 0
if msgID ~= '' then
	local rawMeta = redis.call('HGET', KEYS[3], msgID)
	if rawMeta then
		local m = cjson.decode(rawMeta)
		b = tonumber(m['payload_bytes']) or 0
	end
end

redis.call('XDEL', KEYS[1], did)
if msgID ~= '' then
	redis.call('HDEL', KEYS[2], msgID)
	redis.call('HDEL', KEYS[3], msgID)
	decr_bytes(KEYS[4], 'dlq', b)
end
return 1
`)

// 11. reconcileEntryScript — atomic per-message O(1) state, membership, and byte-delta reconciliation
// KEYS: [stream, delayed, dlq, payloads, meta, bytes]
// ARGV: [group, msgID, minOrphanAgeMs, nowMs]
// Returns: action string ("ok" | "orphan_payload_deleted" | "orphan_meta_deleted" | "bucket_repaired" | "partial_retry_repaired" | "missing_payload_repaired")
var reconcileEntryScript = redis.NewScript(luaHelpers + `
local err = check_type(KEYS[1], 'stream') or check_type(KEYS[2], 'zset') or check_type(KEYS[3], 'stream')
	or check_type(KEYS[4], 'hash') or check_type(KEYS[5], 'hash') or check_type(KEYS[6], 'hash')
if err then return err end

local group = ARGV[1]
local msgID = ARGV[2]
local minOrphanAgeMs = tonumber(ARGV[3])
local nowMs = tonumber(ARGV[4])

local rawMeta = redis.call('HGET', KEYS[5], msgID)
if not rawMeta then
	if redis.call('HEXISTS', KEYS[4], msgID) == 1 then
		redis.call('HDEL', KEYS[4], msgID)
		return 'orphan_payload_deleted'
	end
	return 'ok'
end

local m = cjson.decode(rawMeta)
local b = tonumber(m['payload_bytes']) or 0
local oldBucket = type(m['bucket']) == 'string' and m['bucket'] or ''
local sid = type(m['stream_id']) == 'string' and m['stream_id'] or ''
local did = type(m['dlq_id']) == 'string' and m['dlq_id'] or ''

local inStream = (sid ~= '' and #redis.call('XRANGE', KEYS[1], sid, sid) == 1)
local inPEL = (sid ~= '' and #redis.call('XPENDING', KEYS[1], group, sid, sid, 1) == 1)
local inDelayed = (redis.call('ZSCORE', KEYS[2], msgID) ~= false)
local inDLQ = (did ~= '' and #redis.call('XRANGE', KEYS[3], did, did) == 1)
local hasPayload = (redis.call('HEXISTS', KEYS[4], msgID) == 1)

if not hasPayload and (inStream or inDelayed or inDLQ) then
	if inStream then
		if inPEL then
			redis.call('XACK', KEYS[1], group, sid)
		end
		redis.call('XDEL', KEYS[1], sid)
	end
	if inDelayed then
		redis.call('ZREM', KEYS[2], msgID)
	end
	if inDLQ then
		redis.call('XDEL', KEYS[3], did)
	end
	redis.call('HDEL', KEYS[5], msgID)
	decr_bytes(KEYS[6], oldBucket, b)
	return 'missing_payload_repaired'
end

-- Partial retry mutation: present in both stream and delayed.
if inStream and inDelayed then
	local actualBucket = 'stream'
	if inPEL then
		redis.call('XACK', KEYS[1], group, sid)
		redis.call('XDEL', KEYS[1], sid)
		m['stream_id'] = ''
		actualBucket = 'scheduled'
	else
		redis.call('ZREM', KEYS[2], msgID)
		actualBucket = 'stream'
	end
	if actualBucket ~= oldBucket then
		decr_bytes(KEYS[6], oldBucket, b)
		incr_bytes(KEYS[6], actualBucket, b)
		m['bucket'] = actualBucket
	end
	redis.call('HSET', KEYS[5], msgID, cjson.encode(m))
	return 'partial_retry_repaired'
end

if not inStream and not inDelayed and not inDLQ then
	local createdAt = tonumber(m['created_at_ms']) or 0
	if nowMs - createdAt >= minOrphanAgeMs then
		redis.call('HDEL', KEYS[4], msgID)
		redis.call('HDEL', KEYS[5], msgID)
		decr_bytes(KEYS[6], oldBucket, b)
		return 'orphan_meta_deleted'
	end
	return 'ok'
end

local actualBucket = oldBucket
if inStream then
	actualBucket = 'stream'
elseif inDelayed then
	actualBucket = 'scheduled'
elseif inDLQ then
	actualBucket = 'dlq'
end

if actualBucket ~= oldBucket then
	decr_bytes(KEYS[6], oldBucket, b)
	incr_bytes(KEYS[6], actualBucket, b)
	m['bucket'] = actualBucket
	redis.call('HSET', KEYS[5], msgID, cjson.encode(m))
	return 'bucket_repaired'
end

return 'ok'
`)

// ── Constructors ──────────────────────────────────────────────────────────────

// NewRedisBuffer initializes a Redis Streams buffer with production defaults.
func NewRedisBuffer(redisURL, stream, group string) (*RedisBuffer, error) {
	return NewRedisBufferWithOptions(redisURL, stream, group, RedisBufferOptions{})
}

// NewRedisBufferWithOptions initializes a production Redis Streams buffer with explicit options,
// hash-tagged key derivation, topology/maxmemory/noeviction validation, and background loops.
func NewRedisBufferWithOptions(redisURL, stream, group string, opts RedisBufferOptions) (*RedisBuffer, error) {
	if stream == "" {
		stream = "drop_relay_spool"
	}
	if group == "" {
		group = "relay_workers"
	}

	keys, err := deriveRedisKeySet(stream)
	if err != nil {
		return nil, err
	}

	opts = applyRedisDefaults(opts)
	retryReserveCount := computeRetryReserveCount(opts.ReadyCapacity, opts.ScheduledCapacity)
	retryReserveBytes := computeRetryReserveBytes(opts.MaxBufferBytes, opts.MaxScheduledBytes, opts.MaxMessageSize)
	totalBudgetBytes := opts.MaxBufferBytes + opts.MaxScheduledBytes + retryReserveBytes + opts.MaxDLQBytes

	client, isCluster, err := buildRedisClient(redisURL, opts.ClusterMode)
	if err != nil {
		return nil, err
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := client.Ping(ctx).Err(); err != nil {
		_ = client.Close()
		return nil, fmt.Errorf("failed to ping redis: %w", err)
	}

	if err := validateRedisTopologyAndMemory(ctx, client, isCluster, totalBudgetBytes, opts.ExternalConfigVerified); err != nil {
		_ = client.Close()
		return nil, err
	}

	if err := client.XGroupCreateMkStream(ctx, keys.stream, group, "0").Err(); err != nil && !strings.Contains(err.Error(), "BUSYGROUP") {
		_ = client.Close()
		return nil, fmt.Errorf("failed to create redis consumer group: %w", err)
	}

	hostname, _ := os.Hostname()
	if hostname == "" {
		hostname = "unknown"
	}
	consumerName := fmt.Sprintf("consumer-%s-%d-%s", hostname, os.Getpid(), randomConsumerHex(8))

	bgCtx, bgCancel := context.WithCancel(context.Background())
	b := &RedisBuffer{
		client:               client,
		keys:                 keys,
		group:                group,
		consumerName:         consumerName,
		clusterMode:          isCluster,
		readyCapacity:        opts.ReadyCapacity,
		scheduledCapacity:    opts.ScheduledCapacity,
		retryReserveCount:    retryReserveCount,
		maxAttempts:          opts.MaxAttempts,
		maxDeliveries:        opts.MaxDeliveries,
		maxStreamBytes:       opts.MaxBufferBytes,
		maxScheduledBytes:    opts.MaxScheduledBytes,
		retryReserveBytes:    retryReserveBytes,
		maxDLQBytes:          opts.MaxDLQBytes,
		dlqMaxEntries:        opts.DLQMaxEntries,
		claimMinIdle:         opts.ClaimMinIdle,
		promoteInterval:      opts.PromoteInterval,
		promoteBatchSize:     opts.PromoteBatchSize,
		parkedReattemptIntvl: opts.ParkedReattemptIntvl,
		reconcileInterval:    opts.ReconcileInterval,
		leases:               make(map[string]*localLease),
		msgIDToStream:        make(map[string]string),
		reclaimedCh:          make(chan *Message, redisReclaimedQueueSize),
		bgCtx:                bgCtx,
		bgCancel:             bgCancel,
	}

	// Register Redis-specific Prometheus metrics once and publish configured byte ceilings.
	metrics.RegisterRedisMetrics()
	metrics.RedisMaxBytes.WithLabelValues("stream").Set(float64(b.maxStreamBytes))
	metrics.RedisMaxBytes.WithLabelValues("scheduled").Set(float64(b.maxScheduledBytes))
	metrics.RedisMaxBytes.WithLabelValues("dlq").Set(float64(b.maxDLQBytes))
	metrics.RedisParkedEntries.WithLabelValues("retry_full").Set(0)
	metrics.RedisParkedEntries.WithLabelValues("dlq_full").Set(0)

	// Hydrate initial backlog snapshot and run startup reconciliation.
	_, _ = b.refreshSnapshot(ctx)
	_, _ = b.Reconcile(ctx)

	b.bgWg.Add(1)
	go b.maintenanceLoop()

	return b, nil
}

func applyRedisDefaults(opts RedisBufferOptions) RedisBufferOptions {
	if opts.ReadyCapacity <= 0 {
		opts.ReadyCapacity = 10000
	}
	if opts.ScheduledCapacity <= 0 {
		opts.ScheduledCapacity = 10000
	}
	if opts.MaxAttempts <= 0 {
		opts.MaxAttempts = defaultMaxDeliveryAttempts
	}
	if opts.MaxMessageSize <= 0 {
		opts.MaxMessageSize = defaultRedisMaxMsgSize
	}
	if opts.MaxBufferBytes <= 0 {
		opts.MaxBufferBytes = defaultRedisMaxBufferBytes
	}
	if opts.MaxScheduledBytes <= 0 {
		opts.MaxScheduledBytes = defaultRedisMaxSchedBytes
	}
	if opts.MaxDLQBytes <= 0 {
		opts.MaxDLQBytes = defaultRedisMaxDLQBytes
	}
	if opts.DLQMaxEntries <= 0 {
		opts.DLQMaxEntries = defaultRedisDLQMaxEntries
	}
	if opts.ClaimMinIdle <= 0 {
		opts.ClaimMinIdle = defaultRedisClaimMinIdle
	}
	if opts.PromoteInterval <= 0 {
		opts.PromoteInterval = defaultRedisPromoteIntvl
	}
	if opts.PromoteBatchSize <= 0 {
		opts.PromoteBatchSize = defaultRedisPromoteBatch
	}
	if opts.ParkedReattemptIntvl <= 0 {
		opts.ParkedReattemptIntvl = defaultRedisParkedRetryInt
	}
	if opts.ReconcileInterval <= 0 {
		opts.ReconcileInterval = defaultRedisReconcileInt
	}
	if opts.MaxDeliveries <= 0 {
		d := opts.MaxAttempts * 2
		if d < 10 {
			d = 10
		}
		opts.MaxDeliveries = d
	}
	return opts
}

func computeRetryReserveCount(readyCap, schedCap int) int {
	reserve := schedCap / 10
	if reserve < 64 {
		reserve = 64
	}
	if readyCap > 0 && reserve > readyCap {
		reserve = readyCap
	}
	return reserve
}

func computeRetryReserveBytes(maxBufBytes, maxSchedBytes, maxMsgSize int64) int64 {
	reserve := maxSchedBytes / 10
	if reserve < maxMsgSize {
		reserve = maxMsgSize
	}
	if maxBufBytes > 0 && reserve > maxBufBytes {
		reserve = maxBufBytes
	}
	return reserve
}

func buildRedisClient(rawURL string, clusterMode bool) (redis.UniversalClient, bool, error) {
	trimmed := strings.TrimSpace(rawURL)
	if trimmed == "" {
		return nil, false, fmt.Errorf("invalid redis url: must not be empty")
	}

	parts := strings.Split(trimmed, ",")
	addrs := make([]string, 0, len(parts))
	var firstOpts *redis.Options

	for _, part := range parts {
		p := strings.TrimSpace(part)
		if p == "" {
			continue
		}
		lower := strings.ToLower(p)
		if strings.HasPrefix(lower, "redis-sentinel://") || strings.HasPrefix(lower, "rediss-sentinel://") ||
			strings.Contains(lower, "master_name=") || strings.Contains(lower, "sentinel=") {
			return nil, false, fmt.Errorf("Redis Sentinel is not supported in v0.3.0; use Standalone or Redis Cluster")
		}
		parsed, err := redis.ParseURL(p)
		if err != nil {
			return nil, false, fmt.Errorf("invalid redis url %q: %w", p, err)
		}
		if firstOpts == nil {
			firstOpts = parsed
		}
		addrs = append(addrs, parsed.Addr)
	}

	if len(addrs) == 0 || firstOpts == nil {
		return nil, false, fmt.Errorf("invalid redis url: no valid endpoints")
	}

	isCluster := clusterMode || len(addrs) > 1
	if isCluster && firstOpts.DB != 0 {
		return nil, false, fmt.Errorf("invalid redis cluster url: cluster mode only supports DB 0 (got DB %d)", firstOpts.DB)
	}

	uOpts := &redis.UniversalOptions{
		Addrs:         addrs,
		Username:      firstOpts.Username,
		Password:      firstOpts.Password,
		DB:            firstOpts.DB,
		TLSConfig:     firstOpts.TLSConfig,
		IsClusterMode: isCluster,
	}
	client := redis.NewUniversalClient(uOpts)
	return client, isCluster, nil
}

func validateRedisTopologyAndMemory(ctx context.Context, client redis.UniversalClient, isCluster bool, totalBudgetBytes int64, externalVerified bool) error {
	if isCluster {
		clusterClient, ok := client.(*redis.ClusterClient)
		if !ok {
			return fmt.Errorf("expected *redis.ClusterClient in cluster mode, got %T", client)
		}
		return clusterClient.ForEachMaster(ctx, func(ctx context.Context, node *redis.Client) error {
			return validateRedisNodeConfig(ctx, node, true, totalBudgetBytes, externalVerified)
		})
	}

	singleClient, ok := client.(*redis.Client)
	if !ok {
		return fmt.Errorf("expected standalone *redis.Client, got %T", client)
	}
	return validateRedisNodeConfig(ctx, singleClient, false, totalBudgetBytes, externalVerified)
}

func validateRedisNodeConfig(ctx context.Context, node *redis.Client, expectCluster bool, totalBudgetBytes int64, externalVerified bool) error {
	addr := node.Options().Addr
	infoStr, err := node.Info(ctx, "cluster").Result()
	if err != nil {
		return fmt.Errorf("failed reading redis INFO cluster on %s: %w", addr, err)
	}
	clusterEnabled := parseRedisClusterEnabled(infoStr)
	if expectCluster && !clusterEnabled {
		return fmt.Errorf("redis topology mismatch on %s: REDIS_CLUSTER_MODE is enabled, but server reports cluster_enabled:0", addr)
	}
	if !expectCluster && clusterEnabled {
		return fmt.Errorf("redis topology mismatch on %s: server reports cluster_enabled:1; enable REDIS_CLUSTER_MODE=true or supply cluster seed URLs", addr)
	}

	if externalVerified {
		return nil
	}

	mmMap, err := node.ConfigGet(ctx, "maxmemory").Result()
	if err != nil {
		return fmt.Errorf("failed verifying redis maxmemory on %s (%w); configure maxmemory>0 & maxmemory-policy=noeviction or set REDIS_EXTERNAL_CONFIG_VERIFIED=true", addr, err)
	}
	rawMaxMem, ok := mmMap["maxmemory"]
	if !ok {
		return fmt.Errorf("redis CONFIG GET maxmemory returned no value on %s; set REDIS_EXTERNAL_CONFIG_VERIFIED=true if externally verified", addr)
	}
	maxMem, err := strconv.ParseInt(strings.TrimSpace(rawMaxMem), 10, 64)
	if err != nil || maxMem <= 0 {
		return fmt.Errorf("redis node %s has maxmemory=%q (must be > 0 for bounded mail spooling)", addr, rawMaxMem)
	}

	polMap, err := node.ConfigGet(ctx, "maxmemory-policy").Result()
	if err != nil {
		return fmt.Errorf("failed verifying redis maxmemory-policy on %s (%w); set maxmemory-policy=noeviction or REDIS_EXTERNAL_CONFIG_VERIFIED=true", addr, err)
	}
	policy := strings.ToLower(strings.TrimSpace(polMap["maxmemory-policy"]))
	if policy != "noeviction" {
		return fmt.Errorf("redis node %s has unsafe maxmemory-policy=%q (must be \"noeviction\" to prevent silent email eviction)", addr, policy)
	}

	maxAllowedLogical := (maxMem * 3) / 4
	if totalBudgetBytes > maxAllowedLogical {
		return fmt.Errorf("redis node %s configured total payload budget (%d bytes) exceeds 75%% of maxmemory (%d bytes; max allowed %d bytes); increase Redis maxmemory or lower REDIS_MAX_*_BYTES",
			addr, totalBudgetBytes, maxMem, maxAllowedLogical)
	}

	return nil
}

func parseRedisClusterEnabled(info string) bool {
	for _, line := range strings.Split(info, "\n") {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "cluster_enabled:") {
			return strings.TrimPrefix(trimmed, "cluster_enabled:") == "1"
		}
	}
	return false
}

// ── Key Derivation & Exact Redis CRC-16/XMODEM ────────────────────────────────

// crc16XMODEM implements exact Redis Cluster CRC-16/XMODEM:
// polynomial=0x1021, init=0x0000, refIn=false, refOut=false, xorOut=0x0000.
func crc16XMODEM(data []byte) uint16 {
	var crc uint16
	for _, b := range data {
		crc ^= uint16(b) << 8
		for i := 0; i < 8; i++ {
			if crc&0x8000 != 0 {
				crc = (crc << 1) ^ 0x1021
			} else {
				crc <<= 1
			}
		}
	}
	return crc
}

// redisHashSlot computes the Redis Cluster hash slot [0..16383] using exact hash-tag rules.
func redisHashSlot(key string) uint16 {
	s := strings.IndexByte(key, '{')
	if s >= 0 {
		e := strings.IndexByte(key[s+1:], '}')
		if e > 0 {
			return crc16XMODEM([]byte(key[s+1 : s+1+e])) & 0x3FFF
		}
	}
	return crc16XMODEM([]byte(key)) & 0x3FFF
}

func deriveRedisKeySet(namespace string) (redisKeySet, error) {
	ns := strings.TrimSpace(namespace)
	if ns == "" {
		return redisKeySet{}, fmt.Errorf("invalid redis stream namespace: must not be empty")
	}
	if strings.ContainsAny(ns, " \t\r\n\x00") {
		return redisKeySet{}, fmt.Errorf("invalid redis stream namespace %q: must not contain whitespace or control characters", namespace)
	}

	openIdx := strings.IndexByte(ns, '{')
	closeIdx := strings.IndexByte(ns, '}')
	var ks redisKeySet

	if openIdx == -1 && closeIdx == -1 {
		prefix := "{" + ns + "}"
		ks = redisKeySet{
			stream:   prefix + ":stream",
			delayed:  prefix + ":delayed",
			dlq:      prefix + ":dlq",
			payloads: prefix + ":payloads",
			meta:     prefix + ":meta",
			bytes:    prefix + ":bytes",
		}
	} else {
		if openIdx == -1 || closeIdx == -1 || closeIdx <= openIdx+1 {
			return redisKeySet{}, fmt.Errorf("invalid redis stream namespace %q: malformed hash tag braces", namespace)
		}
		if strings.IndexByte(ns[openIdx+1:], '{') != -1 || strings.IndexByte(ns[closeIdx+1:], '}') != -1 {
			return redisKeySet{}, fmt.Errorf("invalid redis stream namespace %q: multiple hash tag braces", namespace)
		}
		ks = redisKeySet{
			stream:   ns,
			delayed:  ns + ":delayed",
			dlq:      ns + ":dlq",
			payloads: ns + ":payloads",
			meta:     ns + ":meta",
			bytes:    ns + ":bytes",
		}
	}

	slot := redisHashSlot(ks.stream)
	for _, k := range []string{ks.delayed, ks.dlq, ks.payloads, ks.meta, ks.bytes} {
		if redisHashSlot(k) != slot {
			return redisKeySet{}, fmt.Errorf("internal invariant violation: derived key %q slot %d != stream slot %d", k, redisHashSlot(k), slot)
		}
	}
	ks.slot = slot
	return ks, nil
}

// ── Buffer Interface Implementation ───────────────────────────────────────────

// Enqueue atomically stores immutable content in {tag}:payloads, metadata in {tag}:meta,
// increments byte accounting, and adds a lightweight reference to {tag}:stream or {tag}:delayed.
func (b *RedisBuffer) Enqueue(ctx context.Context, msg *Message) error {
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

	now := time.Now().UTC()
	if msg.EnqueuedAt.IsZero() {
		msg.EnqueuedAt = now
	}

	content := redisContentPayload{
		ID:         msg.ID,
		From:       msg.From,
		FromName:   msg.FromName,
		To:         msg.To,
		Cc:         msg.Cc,
		Bcc:        msg.Bcc,
		Subject:    msg.Subject,
		Text:       msg.Text,
		HTML:       msg.HTML,
		Headers:    msg.Headers,
		Raw:        msg.Raw,
		EnqueuedAt: msg.EnqueuedAt,
	}
	contentBytes, err := json.Marshal(&content)
	if err != nil {
		return fmt.Errorf("failed to marshal message content: %w", err)
	}
	payloadLen := int64(len(contentBytes))

	isScheduled := !msg.SendAt.IsZero() && msg.SendAt.After(now)
	meta := redisMessageMeta{
		Attempts:     msg.Attempts,
		LastError:    msg.LastError,
		PayloadBytes: payloadLen,
		CreatedAtMs:  now.UnixMilli(),
	}
	if isScheduled {
		meta.Bucket = "scheduled"
		meta.SendAtMs = msg.SendAt.UTC().UnixMilli()
	} else {
		meta.Bucket = "stream"
	}

	metaBytes, err := json.Marshal(&meta)
	if err != nil {
		return fmt.Errorf("failed to marshal message metadata: %w", err)
	}

	var res int64
	if isScheduled {
		res, err = enqueueScheduledScript.Run(ctx, b.client,
			[]string{b.keys.delayed, b.keys.payloads, b.keys.meta, b.keys.bytes},
			b.scheduledCapacity, b.maxScheduledBytes, msg.ID, meta.SendAtMs, payloadLen, string(contentBytes), string(metaBytes),
		).Int64()
	} else {
		res, err = enqueueReadyScript.Run(ctx, b.client,
			[]string{b.keys.stream, b.keys.payloads, b.keys.meta, b.keys.bytes},
			b.readyCapacity, b.maxStreamBytes, msg.ID, payloadLen, string(contentBytes), string(metaBytes),
		).Int64()
	}
	if err != nil {
		return fmt.Errorf("redis enqueue failed: %w", err)
	}

	switch res {
	case 1:
		return nil
	case 0:
		return ErrBufferFull
	case -1:
		return ErrDuplicateID
	default:
		return fmt.Errorf("unexpected redis enqueue script result: %d", res)
	}
}

// Dequeue consumes a reclaimed PEL entry or reads the next stream reference via XREADGROUP,
// loads immutable payload + mutable metadata via pipelined HGET, and returns the hydrated Message
// with Message.AckToken set to the Redis stream entry ID.
func (b *RedisBuffer) Dequeue(ctx context.Context) (*Message, error) {
	if b.closed.Load() {
		return nil, ErrBufferClosed
	}

	b.bgMu.Lock()
	if b.closed.Load() {
		b.bgMu.Unlock()
		return nil, ErrBufferClosed
	}
	b.dequeueWg.Add(1)
	b.bgMu.Unlock()
	defer b.dequeueWg.Done()

	start := time.Now()
	pollSlice := 500 * time.Millisecond
	if halfClaim := b.claimMinIdle / 2; halfClaim > 0 && halfClaim < pollSlice {
		pollSlice = halfClaim
	}
	if pollSlice < 50*time.Millisecond {
		pollSlice = 50 * time.Millisecond
	}

	for {
		if b.closed.Load() {
			return nil, ErrBufferClosed
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		// Priority 1: Drain crash-reclaimed PEL messages first.
		select {
		case msg := <-b.reclaimedCh:
			if msg != nil {
				return msg, nil
			}
		default:
		}

		blockDur := pollSlice
		if deadline, ok := ctx.Deadline(); ok {
			if time.Until(deadline) <= 0 {
				return nil, ctx.Err()
			}
		}

		readCtx, readCancel := context.WithCancel(ctx)
		stopCloseWatch := context.AfterFunc(b.bgCtx, readCancel)

		streams, err := b.client.XReadGroup(readCtx, &redis.XReadGroupArgs{
			Group:    b.group,
			Consumer: b.consumerName,
			Streams:  []string{b.keys.stream, ">"},
			Count:    1,
			Block:    blockDur,
		}).Result()

		stopCloseWatch()
		readCancel()

		if err != nil {
			if b.closed.Load() {
				return nil, ErrBufferClosed
			}
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			if errors.Is(err, redis.Nil) {
				// Re-check reclaimed channel immediately after each poll slice.
				select {
				case msg := <-b.reclaimedCh:
					if msg != nil {
						return msg, nil
					}
				default:
				}
				if time.Since(start) >= 2*time.Second {
					return nil, ErrTimeout
				}
				continue
			}
			return nil, err
		}

		if len(streams) == 0 || len(streams[0].Messages) == 0 {
			return nil, ErrTimeout
		}

		xMsg := streams[0].Messages[0]
		msg, hydrateErr := b.hydrateDequeuedEntry(ctx, xMsg)
		if hydrateErr != nil {
			// Corrupt/missing payload was handled; move on to next entry.
			continue
		}
		return msg, nil
	}
}

func (b *RedisBuffer) hydrateDequeuedEntry(ctx context.Context, xMsg redis.XMessage) (*Message, error) {
	msgID, _ := xMsg.Values["id"].(string)
	if msgID == "" {
		b.handleCorruptStreamEntry(ctx, xMsg.ID, "", "missing id field in stream entry")
		return nil, fmt.Errorf("corrupt stream entry %s: missing id", xMsg.ID)
	}

	// Register ACTIVE_IN_FLIGHT lease BEFORE fetching/unmarshaling large payloads (up to 25 MiB)
	// so lease heartbeats protect slow hydration and runAutoClaimCycle never self-reclaims it.
	b.trackLease(&localLease{
		streamID: xMsg.ID,
		msgID:    msgID,
		state:    leaseActiveInFlight,
	})

	pipe := b.client.Pipeline()
	payloadCmd := pipe.HGet(ctx, b.keys.payloads, msgID)
	metaCmd := pipe.HGet(ctx, b.keys.meta, msgID)
	_, pipeErr := pipe.Exec(ctx)
	if pipeErr != nil && !errors.Is(pipeErr, redis.Nil) {
		b.removeLease(xMsg.ID, msgID)
		return nil, pipeErr
	}

	payloadStr, pErr := payloadCmd.Result()
	metaStr, mErr := metaCmd.Result()
	if pErr != nil || mErr != nil || payloadStr == "" || metaStr == "" {
		b.removeLease(xMsg.ID, msgID)
		b.handleCorruptStreamEntry(ctx, xMsg.ID, msgID, "missing payload or metadata hash entry")
		return nil, fmt.Errorf("missing payload/meta for stream id %s (msg %s)", xMsg.ID, msgID)
	}

	var content redisContentPayload
	if err := json.Unmarshal([]byte(payloadStr), &content); err != nil {
		b.removeLease(xMsg.ID, msgID)
		b.handleCorruptStreamEntry(ctx, xMsg.ID, msgID, fmt.Sprintf("invalid content json: %v", err))
		return nil, err
	}
	var meta redisMessageMeta
	if err := json.Unmarshal([]byte(metaStr), &meta); err != nil {
		b.removeLease(xMsg.ID, msgID)
		b.handleCorruptStreamEntry(ctx, xMsg.ID, msgID, fmt.Sprintf("invalid meta json: %v", err))
		return nil, err
	}

	msg := &Message{
		ID:         content.ID,
		From:       content.From,
		FromName:   content.FromName,
		To:         content.To,
		Cc:         content.Cc,
		Bcc:        content.Bcc,
		Subject:    content.Subject,
		Text:       content.Text,
		HTML:       content.HTML,
		Headers:    content.Headers,
		Raw:        content.Raw,
		Attempts:   meta.Attempts,
		LastError:  meta.LastError,
		EnqueuedAt: content.EnqueuedAt,
		AckToken:   xMsg.ID,
	}
	if msg.ID == "" {
		msg.ID = msgID
	}
	if meta.SendAtMs > 0 {
		msg.SendAt = time.UnixMilli(meta.SendAtMs).UTC()
	}

	b.trackLease(&localLease{
		streamID: xMsg.ID,
		msgID:    msg.ID,
		attempts: meta.Attempts,
		state:    leaseActiveInFlight,
	})
	return msg, nil
}

func (b *RedisBuffer) handleCorruptStreamEntry(ctx context.Context, streamID, msgID, reason string) {
	log.Printf("[WARN] Corrupt Redis stream entry %s (msg=%s): %s", streamID, msgID, reason)
	if msgID != "" {
		// Attempt clean reconciliation / DLQ removal.
		_, _ = nackDLQScript.Run(ctx, b.client,
			[]string{b.keys.stream, b.keys.dlq, b.keys.meta, b.keys.bytes},
			b.group, streamID, b.consumerName, msgID, "corrupt_payload", reason, 0, b.dlqMaxEntries, b.maxDLQBytes, time.Now().UTC().UnixMilli(),
		).Int64()
	}
	// Ensure broken entry with missing metadata cannot permanently wedge PEL.
	_, _ = ackStreamScript.Run(ctx, b.client,
		[]string{b.keys.stream, b.keys.payloads, b.keys.meta, b.keys.bytes},
		b.group, streamID, b.consumerName, msgID,
	).Int64()
	metrics.DeadLetteredTotal.WithLabelValues("corrupt_payload").Inc()
	metrics.RedisReclaimedTotal.WithLabelValues("dlq_corrupt").Inc()
}

// Ack atomically acknowledges and removes a completed stream entry (with PEL-owner fencing)
// and releases its immutable payload, metadata, and byte accounting. If id is a non-stream
// message ID in the scheduled bucket, it atomically cancels the scheduled entry.
func (b *RedisBuffer) Ack(ctx context.Context, id string) error {
	if id == "" {
		return fmt.Errorf("empty ack id")
	}

	lease := b.lookupLease(id)
	if lease != nil {
		res, err := ackStreamScript.Run(ctx, b.client,
			[]string{b.keys.stream, b.keys.payloads, b.keys.meta, b.keys.bytes},
			b.group, lease.streamID, b.consumerName, lease.msgID,
		).Int64()
		if err != nil {
			// Never report successful Ack if Redis failed.
			return fmt.Errorf("redis ack failed for %s: %w", lease.streamID, err)
		}
		b.removeLease(lease.streamID, lease.msgID)
		if res == -1 {
			return ErrLeaseLost
		}
		return nil
	}

	// Explicit Redis stream entry ID passed directly (e.g., direct caller or duplicate Ack).
	if isRedisStreamID(id) {
		res, err := ackStreamScript.Run(ctx, b.client,
			[]string{b.keys.stream, b.keys.payloads, b.keys.meta, b.keys.bytes},
			b.group, id, b.consumerName, "",
		).Int64()
		if err != nil {
			return fmt.Errorf("redis ack failed for %s: %w", id, err)
		}
		if res == -1 {
			return ErrLeaseLost
		}
		return nil
	}

	// Non-stream message ID: cancel strictly if currently in the scheduled bucket.
	res, err := cancelScheduledScript.Run(ctx, b.client,
		[]string{b.keys.delayed, b.keys.payloads, b.keys.meta, b.keys.bytes},
		id,
	).Int64()
	if err != nil {
		return fmt.Errorf("redis scheduled cancel failed for %s: %w", id, err)
	}
	if res == -1 {
		return ErrLeaseLost
	}
	return nil
}

// Nack classifies delivery failure, scheduling capped exponential backoff into {tag}:delayed
// (without rewriting the immutable payload) or moving to {tag}:dlq on permanent/exhausted errors.
// When retry or DLQ capacity is full, the entry is NEVER XACK/XDEL'd: it transitions locally
// to PARKED_* (excluded from lease heartbeats) and remains safely recoverable in the Redis PEL.
func (b *RedisBuffer) Nack(ctx context.Context, id string, lastErr error) error {
	if id == "" {
		return fmt.Errorf("empty nack id")
	}

	lease := b.lookupLease(id)
	if lease == nil {
		return ErrNotFound
	}

	nextAttempts := lease.attempts + 1
	errText := ""
	if lastErr != nil {
		errText = lastErr.Error()
	}

	permanent := IsPermanent(lastErr)
	exhausted := nextAttempts >= b.maxAttempts
	nowMs := time.Now().UTC().UnixMilli()

	if permanent || exhausted {
		reason := "max_attempts"
		if permanent {
			reason = "permanent_smtp_error"
		}
		res, err := nackDLQScript.Run(ctx, b.client,
			[]string{b.keys.stream, b.keys.dlq, b.keys.meta, b.keys.bytes},
			b.group, lease.streamID, b.consumerName, lease.msgID, reason, errText, nextAttempts, b.dlqMaxEntries, b.maxDLQBytes, nowMs,
		).Int64()
		if err != nil {
			return fmt.Errorf("redis nack DLQ failed for %s: %w", lease.msgID, err)
		}
		switch res {
		case 1:
			b.removeLease(lease.streamID, lease.msgID)
			metrics.DeadLetteredTotal.WithLabelValues(reason).Inc()
			log.Printf("[ERROR] Redis message moved to DLQ: id=%s attempts=%d reason=%s err=%v", lease.msgID, nextAttempts, reason, lastErr)
			return fmt.Errorf("message %s dead-lettered (%s after %d attempts): %w", lease.msgID, reason, nextAttempts, lastErr)
		case -1:
			b.removeLease(lease.streamID, lease.msgID)
			return ErrLeaseLost
		case -3:
			b.parkLease(lease.streamID, leaseParkedDLQFull, nextAttempts, errText, reason, 0)
			metrics.RedisDLQFullTotal.Inc()
			log.Printf("[ERROR] Redis DLQ full; entry parked safely in PEL: id=%s stream_id=%s reason=%s", lease.msgID, lease.streamID, reason)
			return ErrDLQFull
		default:
			return fmt.Errorf("unexpected redis nack DLQ result: %d", res)
		}
	}

	delay := computeBackoffDelay(nextAttempts)
	nextRetryMs := time.Now().UTC().Add(delay).UnixMilli()
	maxDelayedCount := b.scheduledCapacity + b.retryReserveCount
	maxDelayedBytes := b.maxScheduledBytes + b.retryReserveBytes

	res, err := nackRetryScript.Run(ctx, b.client,
		[]string{b.keys.stream, b.keys.delayed, b.keys.meta, b.keys.bytes},
		b.group, lease.streamID, b.consumerName, lease.msgID, nextRetryMs, maxDelayedCount, maxDelayedBytes, nextAttempts, errText, nowMs,
	).Int64()
	if err != nil {
		return fmt.Errorf("redis nack retry failed for %s: %w", lease.msgID, err)
	}

	switch res {
	case 1:
		b.removeLease(lease.streamID, lease.msgID)
		return nil
	case -1:
		b.removeLease(lease.streamID, lease.msgID)
		return ErrLeaseLost
	case -2:
		b.parkLease(lease.streamID, leaseParkedRetryFull, nextAttempts, errText, "", nextRetryMs)
		log.Printf("[WARN] Redis delayed retry queue full; entry parked safely in PEL: id=%s stream_id=%s", lease.msgID, lease.streamID)
		return ErrBufferFull
	default:
		return fmt.Errorf("unexpected redis nack retry result: %d", res)
	}
}

// Depth returns the live total active count (stream + scheduled) from Redis and updates cached gauges.
func (b *RedisBuffer) Depth(ctx context.Context) (int64, error) {
	st, err := b.refreshSnapshot(ctx)
	if err != nil {
		return 0, err
	}
	return st.Total, nil
}

// Stats returns the cached QueueStats in O(1) without blocking Prometheus /metrics scrapes.
func (b *RedisBuffer) Stats(_ context.Context) (QueueStats, error) {
	ready := b.readyCache.Load()
	sched := b.scheduledCache.Load()
	if ready < 0 {
		ready = 0
	}
	if sched < 0 {
		sched = 0
	}

	lastAttempt := b.depthAttemptedAt.Load()
	if !b.closed.Load() && b.client != nil && time.Since(time.Unix(0, lastAttempt)) >= redisDepthCacheTTL {
		if b.refreshing.CompareAndSwap(false, true) {
			b.bgMu.Lock()
			if b.closed.Load() || b.client == nil {
				b.bgMu.Unlock()
				b.refreshing.Store(false)
			} else {
				b.depthAttemptedAt.Store(time.Now().UnixNano())
				b.bgWg.Add(1)
				b.bgMu.Unlock()
				go func() {
					defer b.bgWg.Done()
					defer b.refreshing.Store(false)
					ctx, cancel := context.WithTimeout(b.bgCtx, redisDepthRefreshTimeout)
					defer cancel()
					_, _ = b.refreshSnapshot(ctx)
				}()
			}
		}
	}

	return QueueStats{
		Total:     ready + sched,
		Ready:     ready,
		Scheduled: sched,
	}, nil
}

func (b *RedisBuffer) refreshSnapshot(ctx context.Context) (QueueStats, error) {
	nowNano := time.Now().UnixNano()
	b.depthAttemptedAt.Store(nowNano)

	pipe := b.client.Pipeline()
	streamLenCmd := pipe.XLen(ctx, b.keys.stream)
	pendingCmd := pipe.XPending(ctx, b.keys.stream, b.group)
	delayedCardCmd := pipe.ZCard(ctx, b.keys.delayed)
	dlqLenCmd := pipe.XLen(ctx, b.keys.dlq)
	bytesCmd := pipe.HGetAll(ctx, b.keys.bytes)
	_, err := pipe.Exec(ctx)
	if err != nil && !errors.Is(err, redis.Nil) {
		return QueueStats{}, err
	}

	streamLen, err := streamLenCmd.Result()
	if err != nil {
		return QueueStats{}, err
	}
	schedLen, err := delayedCardCmd.Result()
	if err != nil {
		return QueueStats{}, err
	}
	var inFlight int64
	if pend, pErr := pendingCmd.Result(); pErr == nil && pend != nil {
		inFlight = pend.Count
	}
	dlqLen, _ := dlqLenCmd.Result()
	bytesMap, _ := bytesCmd.Result()

	waiting := streamLen - inFlight
	if waiting < 0 {
		waiting = 0
	}

	b.readyCache.Store(streamLen)
	b.scheduledCache.Store(schedLen)
	b.inFlightCache.Store(inFlight)
	b.dlqCache.Store(dlqLen)
	b.depthUpdatedAt.Store(time.Now().UnixNano())

	metrics.RedisStreamWaiting.Set(float64(waiting))
	metrics.RedisInFlight.Set(float64(inFlight))
	metrics.RedisDLQDepth.Set(float64(dlqLen))
	for _, bucket := range []string{"stream", "scheduled", "dlq"} {
		v, _ := strconv.ParseInt(bytesMap[bucket], 10, 64)
		if v < 0 {
			v = 0
		}
		metrics.RedisPayloadBytes.WithLabelValues(bucket).Set(float64(v))
	}

	return QueueStats{
		Total:     streamLen + schedLen,
		Ready:     streamLen,
		Scheduled: schedLen,
	}, nil
}

// Close shuts down background maintenance loops, waits for active Dequeue calls to exit,
// authoritatively verifies Redis PEL state before deleting self from the consumer group
// (NEVER deleting a consumer that still owns pending entries), and closes the Redis client.
func (b *RedisBuffer) Close() error {
	b.bgMu.Lock()
	if !b.closed.CompareAndSwap(false, true) {
		b.bgMu.Unlock()
		return nil
	}
	if b.bgCancel != nil {
		b.bgCancel()
	}
	b.bgMu.Unlock()

	b.bgWg.Wait()
	b.dequeueWg.Wait()

	if b.client != nil {
		// Authoritative Redis-side PEL check before removing our consumer registration.
		checkCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		pending, err := b.client.XPendingExt(checkCtx, &redis.XPendingExtArgs{
			Stream:   b.keys.stream,
			Group:    b.group,
			Start:    "-",
			End:      "+",
			Count:    1,
			Consumer: b.consumerName,
		}).Result()
		if err == nil && len(pending) == 0 {
			_ = b.client.XGroupDelConsumer(checkCtx, b.keys.stream, b.group, b.consumerName).Err()
		}
		cancel()
		return b.client.Close()
	}
	return nil
}

// ── Administrative DLQ & Reconciliation Operations ────────────────────────────

// ListDLQ inspects up to limit dead-letter entries without modifying them.
func (b *RedisBuffer) ListDLQ(ctx context.Context, limit int64) ([]DLQEntry, error) {
	if limit <= 0 {
		limit = 50
	}
	xMsgs, err := b.client.XRangeN(ctx, b.keys.dlq, "-", "+", limit).Result()
	if err != nil {
		return nil, err
	}
	if len(xMsgs) == 0 {
		return nil, nil
	}

	pipe := b.client.Pipeline()
	metaCmds := make([]*redis.StringCmd, len(xMsgs))
	msgIDs := make([]string, len(xMsgs))
	for i, xm := range xMsgs {
		msgID, _ := xm.Values["id"].(string)
		msgIDs[i] = msgID
		if msgID != "" {
			metaCmds[i] = pipe.HGet(ctx, b.keys.meta, msgID)
		}
	}
	_, _ = pipe.Exec(ctx)

	out := make([]DLQEntry, 0, len(xMsgs))
	for i, xm := range xMsgs {
		reason, _ := xm.Values["reason"].(string)
		errStr, _ := xm.Values["error"].(string)
		failedMsStr, _ := xm.Values["failed_at"].(string)
		failedMs, _ := strconv.ParseInt(failedMsStr, 10, 64)

		entry := DLQEntry{
			DLQStreamID: xm.ID,
			MessageID:   msgIDs[i],
			Reason:      reason,
			Error:       errStr,
		}
		if failedMs > 0 {
			entry.FailedAt = time.UnixMilli(failedMs).UTC()
		}
		if metaCmds[i] != nil {
			if raw, rErr := metaCmds[i].Result(); rErr == nil && raw != "" {
				var m redisMessageMeta
				if json.Unmarshal([]byte(raw), &m) == nil {
					entry.Attempts = m.Attempts
					entry.Bytes = m.PayloadBytes
				}
			}
		}
		out = append(out, entry)
	}
	return out, nil
}

// ReplayDLQ atomically moves a dead-letter reference back to the active stream (zero payload copy)
// and resets its application attempt counter to 0.
func (b *RedisBuffer) ReplayDLQ(ctx context.Context, dlqStreamID string) error {
	if dlqStreamID == "" {
		return ErrNotFound
	}
	res, err := replayDLQScript.Run(ctx, b.client,
		[]string{b.keys.dlq, b.keys.stream, b.keys.meta, b.keys.bytes},
		dlqStreamID, b.readyCapacity, b.maxStreamBytes,
	).Int64()
	if err != nil {
		return fmt.Errorf("redis replay DLQ failed for %s: %w", dlqStreamID, err)
	}
	switch res {
	case 1:
		return nil
	case 0:
		return ErrNotFound
	case -2:
		return ErrBufferFull
	default:
		return fmt.Errorf("unexpected redis replay DLQ result: %d", res)
	}
}

// PurgeDLQEntry explicitly deletes a single dead-letter entry, its payload, and releases DLQ bytes.
func (b *RedisBuffer) PurgeDLQEntry(ctx context.Context, dlqStreamID string) error {
	if dlqStreamID == "" {
		return ErrNotFound
	}
	res, err := purgeDLQScript.Run(ctx, b.client,
		[]string{b.keys.dlq, b.keys.payloads, b.keys.meta, b.keys.bytes},
		dlqStreamID,
	).Int64()
	if err != nil {
		return fmt.Errorf("redis purge DLQ failed for %s: %w", dlqStreamID, err)
	}
	if res == 0 {
		return ErrNotFound
	}
	return nil
}

// PurgeDLQBefore explicitly purges all DLQ entries whose failed_at timestamp is strictly before cutoff.
func (b *RedisBuffer) PurgeDLQBefore(ctx context.Context, cutoff time.Time) (int, error) {
	cutoffMs := cutoff.UTC().UnixMilli()
	purged := 0
	start := "-"
	for {
		xMsgs, err := b.client.XRangeN(ctx, b.keys.dlq, start, "+", 100).Result()
		if err != nil {
			return purged, err
		}
		if len(xMsgs) == 0 {
			break
		}
		for _, xm := range xMsgs {
			failedMsStr, _ := xm.Values["failed_at"].(string)
			failedMs, _ := strconv.ParseInt(failedMsStr, 10, 64)
			if failedMs > 0 && failedMs < cutoffMs {
				if pErr := b.PurgeDLQEntry(ctx, xm.ID); pErr == nil {
					purged++
				}
			}
		}
		if len(xMsgs) < 100 {
			break
		}
		start = "(" + xMsgs[len(xMsgs)-1].ID
	}
	return purged, nil
}

// Reconcile runs atomic per-message O(1) reconciliation across metadata and payload hashes,
// repairing any partial-mutation state or byte-bucket discrepancy without overwriting concurrent counters.
func (b *RedisBuffer) Reconcile(ctx context.Context) (map[string]int, error) {
	counts := make(map[string]int)
	minOrphanAgeMs := (2 * b.claimMinIdle).Milliseconds()
	nowMs := time.Now().UTC().UnixMilli()

	seen := make(map[string]struct{})
	reconcileID := func(msgID string) error {
		if _, dup := seen[msgID]; dup {
			return nil
		}
		seen[msgID] = struct{}{}
		action, rErr := reconcileEntryScript.Run(ctx, b.client,
			[]string{b.keys.stream, b.keys.delayed, b.keys.dlq, b.keys.payloads, b.keys.meta, b.keys.bytes},
			b.group, msgID, minOrphanAgeMs, nowMs,
		).Text()
		if rErr != nil {
			return rErr
		}
		if action != "" && action != "ok" {
			counts[action]++
			metrics.RedisReconciledTotal.WithLabelValues(action).Inc()
			log.Printf("[WARN] Redis reconciler repaired msg_id=%s action=%s", msgID, action)
		}
		return nil
	}

	// Scan small {tag}:meta hash via HSCAN (works on all Redis 6/7/8 versions).
	var cursor uint64
	for {
		pairs, nextCursor, err := b.client.HScan(ctx, b.keys.meta, cursor, "*", 64).Result()
		if err != nil {
			return counts, err
		}
		for i := 0; i < len(pairs); i += 2 {
			if err := reconcileID(pairs[i]); err != nil {
				return counts, err
			}
		}
		cursor = nextCursor
		if cursor == 0 {
			break
		}
	}

	// List field IDs from {tag}:payloads via HKEYS (never transfers multi-MB payload bodies
	// and compatible with Redis 7.0/7.2 where HSCAN NOVALUES is unavailable).
	payloadIDs, err := b.client.HKeys(ctx, b.keys.payloads).Result()
	if err != nil {
		return counts, err
	}
	for _, msgID := range payloadIDs {
		if err := reconcileID(msgID); err != nil {
			return counts, err
		}
	}
	return counts, nil
}

// ── Background Maintenance Loop ───────────────────────────────────────────────

func (b *RedisBuffer) maintenanceLoop() {
	defer b.bgWg.Done()

	promoteTicker := time.NewTicker(b.promoteInterval)
	defer promoteTicker.Stop()

	claimInterval := b.claimMinIdle / 2
	if claimInterval > 5*time.Second {
		claimInterval = 5 * time.Second
	}
	if claimInterval < 25*time.Millisecond {
		claimInterval = 25 * time.Millisecond
	}
	claimTicker := time.NewTicker(claimInterval)
	defer claimTicker.Stop()

	heartbeatInterval := b.claimMinIdle / 3
	if heartbeatInterval < 20*time.Millisecond {
		heartbeatInterval = 20 * time.Millisecond
	}
	heartbeatTicker := time.NewTicker(heartbeatInterval)
	defer heartbeatTicker.Stop()

	parkedTicker := time.NewTicker(b.parkedReattemptIntvl)
	defer parkedTicker.Stop()

	reconcileTicker := time.NewTicker(b.reconcileInterval)
	defer reconcileTicker.Stop()

	gcTicker := time.NewTicker(defaultRedisConsumerGCInt)
	defer gcTicker.Stop()

	claimCursor := "0-0"

	for {
		select {
		case <-b.bgCtx.Done():
			return

		case <-promoteTicker.C:
			b.runPromoteCycle()

		case <-heartbeatTicker.C:
			b.runLeaseHeartbeats()

		case <-parkedTicker.C:
			b.runParkedReattempts()

		case <-claimTicker.C:
			claimCursor = b.runAutoClaimCycle(claimCursor)

		case <-reconcileTicker.C:
			ctx, cancel := context.WithTimeout(b.bgCtx, 10*time.Second)
			_, _ = b.Reconcile(ctx)
			cancel()

		case <-gcTicker.C:
			b.runStaleConsumerGC()
		}
	}
}

func (b *RedisBuffer) runPromoteCycle() {
	ctx, cancel := context.WithTimeout(b.bgCtx, 5*time.Second)
	defer cancel()

	// Promote in bounded O(K) chunks (no payload hash access) up to 4 chunks per tick.
	for i := 0; i < 4; i++ {
		start := time.Now()
		res, err := promoteDueScript.Run(ctx, b.client,
			[]string{b.keys.stream, b.keys.delayed, b.keys.meta, b.keys.bytes},
			time.Now().UTC().UnixMilli(), b.readyCapacity, b.maxStreamBytes, b.promoteBatchSize,
		).Int64Slice()
		metrics.RedisPromoteDuration.Observe(time.Since(start).Seconds())
		if err != nil || len(res) < 1 || res[0] <= 0 {
			return
		}
		metrics.RedisPromotedTotal.Add(float64(res[0]))
		if int(res[0]) < b.promoteBatchSize {
			return
		}
	}
}

// runLeaseHeartbeats renews PEL idle timers ONLY for ACTIVE_IN_FLIGHT entries.
// PARKED_RETRY_FULL and PARKED_DLQ_FULL entries are explicitly excluded so they remain
// eligible for XAUTOCLAIM takeover if their owner crashes.
func (b *RedisBuffer) runLeaseHeartbeats() {
	activeIDs := b.snapshotActiveStreamIDs()
	if len(activeIDs) == 0 {
		return
	}

	args := make([]interface{}, 0, len(activeIDs)+2)
	args = append(args, b.group, b.consumerName)
	for _, sid := range activeIDs {
		args = append(args, sid)
	}

	ctx, cancel := context.WithTimeout(b.bgCtx, 3*time.Second)
	defer cancel()
	_ = renewLeaseScript.Run(ctx, b.client, []string{b.keys.stream}, args...).Err()
}

// runParkedReattempts retries capacity-blocked local parked entries on a dedicated cadence
// without incrementing application Attempts or Redis delivery counts.
func (b *RedisBuffer) runParkedReattempts() {
	parked := b.snapshotParkedLeases()
	if len(parked) == 0 {
		return
	}

	ctx, cancel := context.WithTimeout(b.bgCtx, 5*time.Second)
	defer cancel()
	nowMs := time.Now().UTC().UnixMilli()

	for _, lease := range parked {
		if b.bgCtx.Err() != nil {
			return
		}
		switch lease.state {
		case leaseParkedRetryFull:
			nextRetryMs := lease.parkedNextMs
			if nextRetryMs < nowMs {
				nextRetryMs = nowMs + baseBackoffDelay.Milliseconds()
			}
			res, err := nackRetryScript.Run(ctx, b.client,
				[]string{b.keys.stream, b.keys.delayed, b.keys.meta, b.keys.bytes},
				b.group, lease.streamID, b.consumerName, lease.msgID, nextRetryMs,
				b.scheduledCapacity+b.retryReserveCount, b.maxScheduledBytes+b.retryReserveBytes,
				lease.parkedAttempts, lease.parkedLastErr, nowMs,
			).Int64()
			if err != nil {
				continue
			}
			if res == 1 || res == -1 {
				b.removeLease(lease.streamID, lease.msgID)
				if res == 1 {
					metrics.RedisReclaimedTotal.WithLabelValues("parked_resumed").Inc()
				}
			}

		case leaseParkedDLQFull:
			reason := lease.parkedDLQReason
			if reason == "" {
				reason = "max_attempts"
			}
			res, err := nackDLQScript.Run(ctx, b.client,
				[]string{b.keys.stream, b.keys.dlq, b.keys.meta, b.keys.bytes},
				b.group, lease.streamID, b.consumerName, lease.msgID, reason, lease.parkedLastErr,
				lease.parkedAttempts, b.dlqMaxEntries, b.maxDLQBytes, nowMs,
			).Int64()
			if err != nil {
				continue
			}
			if res == 1 || res == -1 {
				b.removeLease(lease.streamID, lease.msgID)
				if res == 1 {
					metrics.DeadLetteredTotal.WithLabelValues(reason).Inc()
					metrics.RedisReclaimedTotal.WithLabelValues("parked_resumed").Inc()
				}
			}
		}
	}
}

func (b *RedisBuffer) runAutoClaimCycle(cursor string) string {
	avail := cap(b.reclaimedCh) - len(b.reclaimedCh)
	if avail <= 0 {
		return cursor
	}

	ctx, cancel := context.WithTimeout(b.bgCtx, 5*time.Second)
	defer cancel()

	claimed, nextCursor, err := b.client.XAutoClaim(ctx, &redis.XAutoClaimArgs{
		Stream:   b.keys.stream,
		Group:    b.group,
		Consumer: b.consumerName,
		MinIdle:  b.claimMinIdle,
		Start:    cursor,
		Count:    int64(avail),
	}).Result()
	if err != nil {
		return "0-0"
	}

	nowMs := time.Now().UTC().UnixMilli()

	for _, xMsg := range claimed {
		if b.bgCtx.Err() != nil {
			return "0-0"
		}
		if len(xMsg.Values) == 0 {
			b.handleCorruptStreamEntry(ctx, xMsg.ID, "", "empty claimed stream entry")
			continue
		}
		// Never duplicate a message this consumer is already actively processing (e.g., after local GC stall).
		if cur := b.lookupLease(xMsg.ID); cur != nil && cur.state == leaseActiveInFlight {
			continue
		}
		msgID, _ := xMsg.Values["id"].(string)
		if msgID == "" {
			b.handleCorruptStreamEntry(ctx, xMsg.ID, "", "missing id field in claimed stream entry")
			continue
		}

		// Inspect metadata first so capacity-parked entries bypass MaxDeliveries poison-pill DLQ.
		rawMeta, mErr := b.client.HGet(ctx, b.keys.meta, msgID).Result()
		if mErr != nil || rawMeta == "" {
			b.handleCorruptStreamEntry(ctx, xMsg.ID, msgID, "missing metadata for claimed entry")
			continue
		}
		var meta redisMessageMeta
		if err := json.Unmarshal([]byte(rawMeta), &meta); err != nil {
			b.handleCorruptStreamEntry(ctx, xMsg.ID, msgID, fmt.Sprintf("corrupt metadata json: %v", err))
			continue
		}

		// Handle capacity-parked entries without consuming application Attempts or MaxDeliveries.
		if meta.ParkedReason == "retry_full" {
			nextAttempts := meta.Attempts + 1
			nextRetryMs := nowMs + computeBackoffDelay(nextAttempts).Milliseconds()
			res, rErr := nackRetryScript.Run(ctx, b.client,
				[]string{b.keys.stream, b.keys.delayed, b.keys.meta, b.keys.bytes},
				b.group, xMsg.ID, b.consumerName, msgID, nextRetryMs,
				b.scheduledCapacity+b.retryReserveCount, b.maxScheduledBytes+b.retryReserveBytes,
				nextAttempts, meta.LastError, nowMs,
			).Int64()
			if rErr == nil && res == 1 {
				metrics.RedisReclaimedTotal.WithLabelValues("parked_resumed").Inc()
			} else if rErr == nil && res == -2 {
				b.trackLease(&localLease{
					streamID:       xMsg.ID,
					msgID:          msgID,
					attempts:       meta.Attempts,
					state:          leaseParkedRetryFull,
					parkedAttempts: nextAttempts,
					parkedLastErr:  meta.LastError,
					parkedNextMs:   nextRetryMs,
				})
			}
			continue
		}
		if meta.ParkedReason == "dlq_full" {
			dlqReason := meta.ParkedDLQReason
			if dlqReason == "" {
				dlqReason = "max_attempts"
			}
			res, dErr := nackDLQScript.Run(ctx, b.client,
				[]string{b.keys.stream, b.keys.dlq, b.keys.meta, b.keys.bytes},
				b.group, xMsg.ID, b.consumerName, msgID, dlqReason, meta.LastError,
				meta.Attempts+1, b.dlqMaxEntries, b.maxDLQBytes, nowMs,
			).Int64()
			if dErr == nil && res == 1 {
				metrics.DeadLetteredTotal.WithLabelValues(dlqReason).Inc()
				metrics.RedisReclaimedTotal.WithLabelValues("parked_resumed").Inc()
			} else if dErr == nil && res == -3 {
				b.trackLease(&localLease{
					streamID:        xMsg.ID,
					msgID:           msgID,
					attempts:        meta.Attempts,
					state:           leaseParkedDLQFull,
					parkedAttempts:  meta.Attempts + 1,
					parkedLastErr:   meta.LastError,
					parkedDLQReason: dlqReason,
				})
			}
			continue
		}

		// Unparked crashed worker entry: inspect Redis authoritative delivery count.
		pending, pErr := b.client.XPendingExt(ctx, &redis.XPendingExtArgs{
			Stream: b.keys.stream,
			Group:  b.group,
			Start:  xMsg.ID,
			End:    xMsg.ID,
			Count:  1,
		}).Result()
		if pErr == nil && len(pending) == 1 && pending[0].RetryCount > int64(b.maxDeliveries) {
			reason := "max_deliveries"
			errMsg := fmt.Sprintf("exceeded max Redis deliveries (%d > %d)", pending[0].RetryCount, b.maxDeliveries)
			res, dErr := nackDLQScript.Run(ctx, b.client,
				[]string{b.keys.stream, b.keys.dlq, b.keys.meta, b.keys.bytes},
				b.group, xMsg.ID, b.consumerName, msgID, reason, errMsg,
				meta.Attempts, b.dlqMaxEntries, b.maxDLQBytes, nowMs,
			).Int64()
			if dErr == nil && res == 1 {
				metrics.DeadLetteredTotal.WithLabelValues(reason).Inc()
				metrics.RedisReclaimedTotal.WithLabelValues("dlq_max_deliveries").Inc()
			} else if dErr == nil && res == -3 {
				b.trackLease(&localLease{
					streamID:        xMsg.ID,
					msgID:           msgID,
					attempts:        meta.Attempts,
					state:           leaseParkedDLQFull,
					parkedAttempts:  meta.Attempts,
					parkedLastErr:   errMsg,
					parkedDLQReason: reason,
				})
				metrics.RedisDLQFullTotal.Inc()
			}
			continue
		}

		msg, hErr := b.hydrateDequeuedEntry(ctx, xMsg)
		if hErr != nil {
			continue
		}

		select {
		case b.reclaimedCh <- msg:
			metrics.RedisReclaimedTotal.WithLabelValues("requeued").Inc()
		case <-b.bgCtx.Done():
			b.removeLease(xMsg.ID, msg.ID)
			return "0-0"
		default:
			// Channel full; remove un-dequeued local lease so PEL stays claimable on next cycle.
			b.removeLease(xMsg.ID, msg.ID)
			return nextCursor
		}
	}

	if nextCursor == "" {
		return "0-0"
	}
	return nextCursor
}

func (b *RedisBuffer) runStaleConsumerGC() {
	ctx, cancel := context.WithTimeout(b.bgCtx, 5*time.Second)
	defer cancel()

	consumers, err := b.client.XInfoConsumers(ctx, b.keys.stream, b.group).Result()
	if err != nil {
		return
	}
	gcThreshold := 10 * b.claimMinIdle
	for _, c := range consumers {
		if c.Name == b.consumerName {
			continue
		}
		if c.Pending == 0 && c.Idle >= gcThreshold {
			_ = b.client.XGroupDelConsumer(ctx, b.keys.stream, b.group, c.Name).Err()
		}
	}
}

// ── Local 3-State Lease Map Helpers ───────────────────────────────────────────

func (b *RedisBuffer) trackLease(l *localLease) {
	b.leasesMu.Lock()
	b.leases[l.streamID] = l
	if l.msgID != "" {
		b.msgIDToStream[l.msgID] = l.streamID
	}
	b.updateParkedMetricsLocked()
	b.leasesMu.Unlock()
}

func (b *RedisBuffer) lookupLease(id string) *localLease {
	b.leasesMu.Lock()
	defer b.leasesMu.Unlock()
	if l, ok := b.leases[id]; ok {
		cp := *l
		return &cp
	}
	if sid, ok := b.msgIDToStream[id]; ok {
		if l, ok2 := b.leases[sid]; ok2 {
			cp := *l
			return &cp
		}
	}
	return nil
}

func (b *RedisBuffer) removeLease(streamID, msgID string) {
	b.leasesMu.Lock()
	delete(b.leases, streamID)
	if msgID != "" && b.msgIDToStream[msgID] == streamID {
		delete(b.msgIDToStream, msgID)
	}
	b.updateParkedMetricsLocked()
	b.leasesMu.Unlock()
}

func (b *RedisBuffer) parkLease(streamID string, st leaseState, parkedAttempts int, lastErr, dlqReason string, nextMs int64) {
	b.leasesMu.Lock()
	if l, ok := b.leases[streamID]; ok {
		l.state = st
		l.parkedAttempts = parkedAttempts
		l.parkedLastErr = lastErr
		l.parkedDLQReason = dlqReason
		l.parkedNextMs = nextMs
	}
	b.updateParkedMetricsLocked()
	b.leasesMu.Unlock()
}

func (b *RedisBuffer) snapshotActiveStreamIDs() []string {
	b.leasesMu.Lock()
	defer b.leasesMu.Unlock()
	var ids []string
	for sid, l := range b.leases {
		if l.state == leaseActiveInFlight {
			ids = append(ids, sid)
		}
	}
	return ids
}

func (b *RedisBuffer) snapshotParkedLeases() []*localLease {
	b.leasesMu.Lock()
	defer b.leasesMu.Unlock()
	var out []*localLease
	for _, l := range b.leases {
		if l.state == leaseParkedRetryFull || l.state == leaseParkedDLQFull {
			cp := *l
			out = append(out, &cp)
		}
	}
	return out
}

func (b *RedisBuffer) updateParkedMetricsLocked() {
	var retryFull, dlqFull float64
	for _, l := range b.leases {
		switch l.state {
		case leaseParkedRetryFull:
			retryFull++
		case leaseParkedDLQFull:
			dlqFull++
		}
	}
	metrics.RedisParkedEntries.WithLabelValues("retry_full").Set(retryFull)
	metrics.RedisParkedEntries.WithLabelValues("dlq_full").Set(dlqFull)
}

func isRedisStreamID(id string) bool {
	msStr, seqStr, ok := strings.Cut(id, "-")
	if !ok || msStr == "" || seqStr == "" {
		return false
	}
	for i := 0; i < len(msStr); i++ {
		if msStr[i] < '0' || msStr[i] > '9' {
			return false
		}
	}
	for i := 0; i < len(seqStr); i++ {
		if seqStr[i] < '0' || seqStr[i] > '9' {
			return false
		}
	}
	return true
}

func randomConsumerHex(nBytes int) string {
	b := make([]byte, nBytes)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}
