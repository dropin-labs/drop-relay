package buffer

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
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
	defaultRedisReconLeaseTTL  = 15 * time.Second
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

// maxSafeCoordInt is 2^53 - 1 (9007199254740991), the largest non-negative integer that
// Redis embedded Lua 5.1 IEEE-754 float64 represents with exact equality and exact +1
// distinctness. Both Go and Lua enforce this identical upper bound on coordination fields.
const maxSafeCoordInt int64 = (1 << 53) - 1

// reconGenInt unmarshals per-message metadata generation tags under the same canonical contract
// enforced in Lua's parse_meta_rg_strict:
//   - absent or JSON null                -> 0 (untagged)
//   - canonical decimal JSON string      -> exact unsigned base-10 digits in [0, 2^53 - 1]
//   - canonical legacy JSON integer      -> exact unsigned base-10 digits in [0, 2^53 - 1]
// Non-canonical numeric tokens with decimal points or exponents (e.g. 2.0, 2e0, 2E+0,
// 9.007199254740991e15, 9007199254740990.5) are rejected identically in both Go and Lua.
type reconGenInt int64

func (r *reconGenInt) UnmarshalJSON(data []byte) error {
	s := strings.TrimSpace(string(data))
	if s == "" || s == "null" {
		*r = 0
		return nil
	}
	if len(s) >= 2 && s[0] == '"' && s[len(s)-1] == '"' {
		s = s[1 : len(s)-1]
	}
	n, err := parseNonNegCoordinationField("rg", s)
	if err != nil {
		return err
	}
	*r = reconGenInt(n)
	return nil
}

// canonicalRedisMetaKeys lists the exact lowercase JSON key names of redisMessageMeta.
// Both Go (redisMessageMeta.UnmarshalJSON) and Lua (validate_meta_keys_strict) reject any
// case-variant top-level key matching a canonical field (e.g. "RG", "Rg", "rG", "Bucket", or
// unicode-escaped forms such as "\u0052G") so Go's case-insensitive encoding/json matcher can
// never interpret metadata differently from Lua.
var canonicalRedisMetaKeys = []string{
	"attempts",
	"last_error",
	"send_at_ms",
	"payload_bytes",
	"bucket",
	"stream_id",
	"dlq_id",
	"parked_reason",
	"parked_dlq_reason",
	"parked_at_ms",
	"created_at_ms",
	"rg",
}

// UnmarshalJSON enforces exact canonical metadata field-name matching and strict per-occurrence
// "rg" token validation across the entire metadata JSON object, matching Lua's
// validate_meta_keys_strict + parse_meta_rg_strict identically.
func (m *redisMessageMeta) UnmarshalJSON(data []byte) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	tok, err := dec.Token()
	if err != nil {
		return err
	}
	delim, ok := tok.(json.Delim)
	if !ok || delim != '{' {
		return fmt.Errorf("corrupt metadata json: expected JSON object")
	}
	for dec.More() {
		kTok, err := dec.Token()
		if err != nil {
			return err
		}
		key, ok := kTok.(string)
		if !ok {
			return fmt.Errorf("corrupt metadata json: expected string key")
		}
		var rawVal json.RawMessage
		if err := dec.Decode(&rawVal); err != nil {
			return err
		}
		for _, canonical := range canonicalRedisMetaKeys {
			if key != canonical && strings.EqualFold(key, canonical) {
				return fmt.Errorf("corrupt metadata field %s: non-canonical key case %q", canonical, key)
			}
		}
		if key == "rg" {
			var tmp reconGenInt
			if err := tmp.UnmarshalJSON(rawVal); err != nil {
				return err
			}
		}
	}
	if _, err := dec.Token(); err != nil {
		return err
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return fmt.Errorf("corrupt metadata json: unexpected trailing tokens")
	}

	type alias redisMessageMeta
	var out alias
	if err := json.Unmarshal(data, &out); err != nil {
		return err
	}
	*m = redisMessageMeta(out)
	return nil
}

// redisMessageMeta stores small mutable metadata (~180 B) and authoritative queue bucket.
// Redis PEL is the sole authoritative source of in-flight ownership; no "in_flight" field is kept here.
type redisMessageMeta struct {
	Attempts        int         `json:"attempts"`
	LastError       string      `json:"last_error,omitempty"`
	SendAtMs        int64       `json:"send_at_ms,omitempty"`
	PayloadBytes    int64       `json:"payload_bytes"`
	Bucket          string      `json:"bucket"` // "stream" | "scheduled" | "dlq"
	StreamID        string      `json:"stream_id,omitempty"`
	DLQID           string      `json:"dlq_id,omitempty"`
	ParkedReason    string      `json:"parked_reason,omitempty"` // "" | "retry_full" | "dlq_full"
	ParkedDLQReason string      `json:"parked_dlq_reason,omitempty"`
	ParkedAtMs      int64       `json:"parked_at_ms,omitempty"`
	CreatedAtMs     int64       `json:"created_at_ms"`
	ReconGen        reconGenInt `json:"rg,omitempty"` // generation tag for chunked byte reconciliation
}

type leaseState uint8

const (
	leaseActiveInFlight leaseState = iota
	leaseParkedRetryFull
	leaseParkedDLQFull
	leasePendingAck       // Ack() failed with Redis error; excluded from heartbeats, actively retried
	leasePendingNackRetry // Nack() retry failed with Redis error; excluded from heartbeats, actively retried
	leasePendingNackDLQ   // Nack() DLQ failed with Redis error; excluded from heartbeats, actively retried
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
	pendingSince    time.Time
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
	reconLeaseTTL        time.Duration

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

	closed           atomic.Bool
	reconcileBytesMu sync.Mutex
	bgMu             sync.Mutex
	bgCtx            context.Context
	bgCancel         context.CancelFunc
	bgWg             sync.WaitGroup
	dequeueWg        sync.WaitGroup
}

// errCorruptStreamEntry marks a stream entry that was genuinely corrupt/unrecoverable
// and already handled via handleCorruptStreamEntry (distinct from transient Redis errors).
var errCorruptStreamEntry = errors.New("corrupt redis stream entry")

// ── 12 Atomic Redis Lua Scripts ───────────────────────────────────────────────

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

local function move_bytes(bytes_key, from_bucket, to_bucket, delta)
	if not delta or delta <= 0 or from_bucket == to_bucket then
		return
	end
	if from_bucket and from_bucket ~= '' and to_bucket and to_bucket ~= '' then
		local curFrom = get_bytes(bytes_key, from_bucket)
		local nextFrom = curFrom - delta
		if nextFrom < 0 then
			nextFrom = 0
		end
		local nextTo = get_bytes(bytes_key, to_bucket) + delta
		redis.call('HSET', bytes_key, from_bucket, tostring(nextFrom), to_bucket, tostring(nextTo))
		return
	end
	decr_bytes(bytes_key, from_bucket, delta)
	incr_bytes(bytes_key, to_bucket, delta)
end

local function meta_bucket(m, fallback)
	if type(m['bucket']) == 'string' and m['bucket'] ~= '' then
		return m['bucket']
	end
	return fallback
end

local function redis_now_ms()
	local t = redis.call('TIME')
	return (tonumber(t[1]) * 1000) + math.floor(tonumber(t[2]) / 1000)
end

local MAX_SAFE_COORD_INT = 9007199254740991 -- 2^53 - 1 (exact IEEE-754 integer bound shared with Go)
local MAX_SAFE_COORD_STR = '9007199254740991'

local function format_coord_int(v)
	return string.format('%.0f', v)
end

-- Exact decimal string comparison against 2^53 - 1 so values such as 2^53 (9007199254740992)
-- or 2^53 + 1 (9007199254740993) are rejected cleanly without float64 rounding ambiguity.
local function is_within_safe_int_decimal(s)
	local trimmed = string.gsub(s, '^0+', '')
	if trimmed == '' then
		return true
	end
	if #trimmed < #MAX_SAFE_COORD_STR then
		return true
	end
	if #trimmed > #MAX_SAFE_COORD_STR then
		return false
	end
	return trimmed <= MAX_SAFE_COORD_STR
end

-- Strictly parses an optional non-negative base-10 integer coordination field in [0, 2^53 - 1].
-- Missing field (false) defaults to 0; empty strings, negative integers, floats, whitespace, hex,
-- signs, non-numeric strings, or values >= 2^53 fail closed without mutating state.
local function read_nonneg_int_strict(hash_key, field)
	local raw = redis.call('HGET', hash_key, field)
	if raw == false then
		return 0, nil
	end
	if type(raw) ~= 'string' or not string.match(raw, '^%d+$') or not is_within_safe_int_decimal(raw) then
		return nil, redis.error_reply('ERR corrupt coordination field ' .. field .. ': ' .. tostring(raw))
	end
	local v = tonumber(raw)
	if v == nil or v < 0 or v > MAX_SAFE_COORD_INT or math.floor(v) ~= v then
		return nil, redis.error_reply('ERR corrupt coordination field ' .. field .. ': ' .. tostring(raw))
	end
	return v, nil
end

-- Strictly validates recon_in_progress: absent or '0' -> '0', '1' -> '1', anything else fails closed.
local function read_recon_in_progress_strict(hash_key)
	local inProg = redis.call('HGET', hash_key, 'recon_in_progress')
	if inProg == false or inProg == '0' then
		return '0', nil
	end
	if inProg == '1' then
		return '1', nil
	end
	return nil, redis.error_reply('ERR corrupt coordination field recon_in_progress: ' .. tostring(inProg))
end

-- Strictly parses an ARGV coordination integer in [0, 2^53 - 1] (or -1 when allow_neg_one is true).
local function parse_arg_coord_int_strict(raw, field, allow_neg_one)
	if raw == nil then
		if allow_neg_one then
			return -1, nil
		end
		return nil, redis.error_reply('ERR corrupt coordination arg ' .. field .. ': nil')
	end
	if allow_neg_one and raw == '-1' then
		return -1, nil
	end
	if type(raw) ~= 'string' or not string.match(raw, '^%d+$') or not is_within_safe_int_decimal(raw) then
		return nil, redis.error_reply('ERR corrupt coordination arg ' .. field .. ': ' .. tostring(raw))
	end
	local v = tonumber(raw)
	if v == nil or v < 0 or v > MAX_SAFE_COORD_INT or math.floor(v) ~= v then
		return nil, redis.error_reply('ERR corrupt coordination arg ' .. field .. ': ' .. tostring(raw))
	end
	return v, nil
end

-- Strictly inspects the active reconciliation generation. When recon_in_progress is absent or '0',
-- returns (0, nil). When '1', strictly validates recon_gen in [1, 2^53 - 1]. Any malformed
-- recon_in_progress or recon_gen fails closed with an error reply so callers abort BEFORE mutating state.
local function recon_active_gen(bytes_key)
	local inProg, perr = read_recon_in_progress_strict(bytes_key)
	if perr then
		return nil, perr
	end
	if inProg == '0' then
		return 0, nil
	end
	local gen, gerr = read_nonneg_int_strict(bytes_key, 'recon_gen')
	if gerr then
		return nil, gerr
	end
	if gen == 0 then
		return nil, redis.error_reply('ERR corrupt coordination field recon_gen: active sweep cannot have gen 0')
	end
	return gen, nil
end

-- Invalidate a validated active byte-reconciliation generation when repairing a partial state,
-- because an interrupted script may have already mutated acc_<bucket> (e.g. via barrier_add_gen
-- or barrier_move_gen) before failing to persist metadata. Advancing recon_gen and clearing
-- recon_in_progress/recon_owner atomically fences out any in-progress peer sweep.
-- CRITICAL: NEVER clear recon_del_dirty here — an unrelated entry repair must never erase
-- evidence of an unfinished terminal deletion elsewhere in the same namespace!
local function invalidate_active_recon_gen(bytes_key, active_gen)
	if active_gen and active_gen > 0 then
		redis.call('HSET', bytes_key,
			'recon_gen', format_coord_int(active_gen + 1),
			'recon_in_progress', '0',
			'recon_owner', '')
	end
end

local function barrier_add_gen(bytes_key, m, bucket, delta, active_gen)
	if active_gen and active_gen > 0 and delta and delta > 0 and bucket and bucket ~= '' then
		m['rg'] = format_coord_int(active_gen)
		redis.call('HINCRBY', bytes_key, 'acc_' .. bucket, delta)
	end
end

-- RFC 8259 raw top-level JSON scanner helpers used to inspect exact raw "rg" tokens before float64
-- conversion, enforcing identical canonical decimal-integer token rules in Go and Lua (rejecting
-- non-canonical decimal/exponent tokens such as 2.0, 2e0, 2E+0, 9.007199254740991e15, or 9007199254740990.5).
local function skip_json_ws(s, i, n)
	while i <= n do
		local b = string.byte(s, i)
		if b == 32 or b == 9 or b == 10 or b == 13 then
			i = i + 1
		else
			break
		end
	end
	return i
end

local function scan_json_string(s, i, n)
	if i > n or string.byte(s, i) ~= 34 then
		return nil, nil
	end
	local start = i
	i = i + 1
	while i <= n do
		local b = string.byte(s, i)
		if b == 92 then
			i = i + 2
		elseif b == 34 then
			return i + 1, string.sub(s, start, i)
		else
			i = i + 1
		end
	end
	return nil, nil
end

local function scan_json_value(s, i, n)
	if i > n then
		return nil, nil
	end
	local start = i
	local b = string.byte(s, i)
	if b == 34 then
		return scan_json_string(s, i, n)
	elseif b == 123 or b == 91 then
		local depth = 1
		i = i + 1
		while i <= n and depth > 0 do
			local c = string.byte(s, i)
			if c == 34 then
				local nxt = scan_json_string(s, i, n)
				if not nxt then return nil, nil end
				i = nxt
			elseif c == 123 or c == 91 then
				depth = depth + 1
				i = i + 1
			elseif c == 125 or c == 93 then
				depth = depth - 1
				i = i + 1
			else
				i = i + 1
			end
		end
		if depth ~= 0 then
			return nil, nil
		end
		return i, string.sub(s, start, i - 1)
	else
		while i <= n do
			local c = string.byte(s, i)
			if c == 32 or c == 9 or c == 10 or c == 13 or c == 44 or c == 125 or c == 93 then
				break
			end
			i = i + 1
		end
		return i, string.sub(s, start, i - 1)
	end
end

local function scan_top_level_rg_tokens(s)
	if type(s) ~= 'string' then
		return nil, false
	end
	local n = #s
	local i = skip_json_ws(s, 1, n)
	if i > n or string.byte(s, i) ~= 123 then
		return nil, false
	end
	i = skip_json_ws(s, i + 1, n)
	local tokens = {}
	if i <= n and string.byte(s, i) == 125 then
		return tokens, true
	end
	while i <= n do
		local nextI, keyRaw = scan_json_string(s, i, n)
		if not nextI then
			return nil, false
		end
		i = skip_json_ws(s, nextI, n)
		if i > n or string.byte(s, i) ~= 58 then
			return nil, false
		end
		i = skip_json_ws(s, i + 1, n)
		local valNext, valRaw = scan_json_value(s, i, n)
		if not valNext then
			return nil, false
		end
		local isRG = (keyRaw == '"rg"')
		if not isRG and string.find(keyRaw, '\\', 1, true) then
			local okKey, decKey = pcall(cjson.decode, keyRaw)
			if okKey and decKey == 'rg' then
				isRG = true
			end
		end
		if isRG then
			tokens[#tokens + 1] = valRaw
		end
		i = skip_json_ws(s, valNext, n)
		if i > n then
			return nil, false
		end
		local sep = string.byte(s, i)
		if sep == 44 then
			i = skip_json_ws(s, i + 1, n)
		elseif sep == 125 then
			return tokens, true
		else
			return nil, false
		end
	end
	return nil, false
end

-- Canonical exact lowercase top-level metadata keys matching Go's canonicalRedisMetaKeys.
local CANONICAL_META_KEYS = {
	attempts = true,
	last_error = true,
	send_at_ms = true,
	payload_bytes = true,
	bucket = true,
	stream_id = true,
	dlq_id = true,
	parked_reason = true,
	parked_dlq_reason = true,
	parked_at_ms = true,
	created_at_ms = true,
	rg = true,
}

-- Normalizes ASCII uppercase plus the only two non-ASCII Unicode simple-case-fold codepoints
-- that fold to ASCII letters (U+212A Kelvin 'K' -> 'k', U+017F long 'ſ' -> 's'), matching Go's
-- strings.EqualFold across the entire Unicode codepoint space.
local function fold_meta_key(k)
	local s = string.gsub(k, '\226\132\170', 'k')
	s = string.gsub(s, '\197\191', 's')
	return string.lower(s)
end

-- Rejects non-object tables and any case-variant top-level key colliding with a canonical metadata
-- field (e.g. "RG", "Rg", "rG", "Bucket", including unicode-escaped JSON keys decoded by cjson).
local function validate_meta_keys_strict(m, msg_id)
	if type(m) ~= 'table' then
		return redis.error_reply('ERR corrupt metadata json for ' .. tostring(msg_id) .. ': expected object')
	end
	for k, _ in pairs(m) do
		if type(k) ~= 'string' then
			return redis.error_reply('ERR corrupt metadata json for ' .. tostring(msg_id) .. ': non-string key')
		end
		if not CANONICAL_META_KEYS[k] then
			local kl = fold_meta_key(k)
			if CANONICAL_META_KEYS[kl] then
				return redis.error_reply('ERR corrupt metadata field ' .. kl .. ' for ' .. tostring(msg_id) .. ': non-canonical key case ' .. k)
			end
		end
	end
	return nil
end

-- Strictly parses per-message metadata generation tag m['rg'] under one canonical contract shared
-- identically between Go (redisMessageMeta.UnmarshalJSON + reconGenInt.UnmarshalJSON) and Lua:
--   * rejects any case-variant top-level metadata key (e.g. "RG", "Rg", "rG", "\u0052G")
--   * absent or JSON null                  -> untagged entry (returns 0, nil)
--   * canonical decimal string "^\"%d+\"$" -> exact unsigned base-10 integer in [0, 2^53 - 1]
--   * canonical legacy number "^%d+$"      -> exact unsigned base-10 integer token in [0, 2^53 - 1]
-- Non-canonical numeric tokens with decimal points or exponents (e.g. 2.0, 2e0, 2E+0,
-- 9.007199254740991e15, 9007199254740990.5), negatives, floats, escapes, >= 2^53, or non-scalar
-- types fail closed identically in Go and Lua.
-- When max_gen > 0 (an active sweep generation), also rejects rg > max_gen so a corrupt future
-- generation tag can never silently skip a live message during a byte sweep or distort accumulators.
local function parse_meta_rg_strict(m, raw_json, msg_id, max_gen)
	local keyErr = validate_meta_keys_strict(m, msg_id)
	if keyErr then
		return nil, keyErr
	end
	local raw = m['rg']
	if raw == nil then
		return 0, nil
	end
	local tokens, okScan = scan_top_level_rg_tokens(raw_json)
	if not okScan or #tokens == 0 then
		return nil, redis.error_reply('ERR corrupt metadata field rg for ' .. tostring(msg_id) .. ': unable to inspect raw token')
	end
	local v = 0
	for _, tok in ipairs(tokens) do
		if tok == 'null' then
			v = 0
		else
			local digits = string.match(tok, '^"(%d+)"$')
			if not digits then
				digits = string.match(tok, '^(%d+)$')
			end
			if not digits or not is_within_safe_int_decimal(digits) then
				return nil, redis.error_reply('ERR corrupt metadata field rg for ' .. tostring(msg_id) .. ': non-canonical token ' .. tostring(tok))
			end
			local parsed = tonumber(digits)
			if parsed == nil or parsed ~= parsed or parsed < 0 or parsed > MAX_SAFE_COORD_INT or math.floor(parsed) ~= parsed then
				return nil, redis.error_reply('ERR corrupt metadata field rg for ' .. tostring(msg_id) .. ': ' .. tostring(tok))
			end
			v = parsed
		end
	end
	if max_gen and max_gen > 0 and v > max_gen then
		return nil, redis.error_reply('ERR corrupt metadata field rg for ' .. tostring(msg_id) .. ': future generation ' .. format_coord_int(v) .. ' > active ' .. format_coord_int(max_gen))
	end
	return v, nil
end

-- Failure-safe two-phase deletion barrier bracket for terminal deletions (Ack, CancelScheduled, PurgeDLQ).
-- Strictly validates recon_del_dirty (including pre-increment < 2^53 - 1 check), recon_active_gen,
-- AND per-message m['rg'] BEFORE arming recon_del_dirty or executing any destructive HDEL/XACK/XDEL/ZREM.
local function barrier_del_begin(bytes_key, m, raw_json, msg_id)
	if not m then
		return 0, false, 0, nil
	end
	local curDirty, derr = read_nonneg_int_strict(bytes_key, 'recon_del_dirty')
	if derr then
		return 0, false, 0, derr
	end
	if curDirty >= MAX_SAFE_COORD_INT then
		return 0, false, 0, redis.error_reply('ERR coordination field recon_del_dirty overflow')
	end
	local activeGen, gerr = recon_active_gen(bytes_key)
	if gerr then
		return 0, false, 0, gerr
	end
	local metaRG, rgErr = parse_meta_rg_strict(m, raw_json, msg_id, activeGen)
	if rgErr then
		return 0, false, 0, rgErr
	end
	redis.call('HINCRBY', bytes_key, 'recon_del_dirty', 1)
	return activeGen, true, metaRG, nil
end

local function barrier_del_commit(bytes_key, m, bucket, delta, active_gen, armed, meta_rg)
	if not armed then
		return
	end
	if active_gen and active_gen > 0 and m and delta and delta > 0 and bucket and bucket ~= '' and meta_rg == active_gen then
		redis.call('HINCRBY', bytes_key, 'acc_' .. bucket, -delta)
	end
	redis.call('HINCRBY', bytes_key, 'recon_del_dirty', -1)
end

local function barrier_move_gen(bytes_key, m, from_bucket, to_bucket, delta, active_gen, meta_rg)
	if active_gen and active_gen > 0 and delta and delta > 0 and to_bucket and to_bucket ~= '' then
		if meta_rg == active_gen then
			if from_bucket ~= to_bucket then
				if from_bucket and from_bucket ~= '' then
					redis.call('HINCRBY', bytes_key, 'acc_' .. from_bucket, -delta)
				end
				redis.call('HINCRBY', bytes_key, 'acc_' .. to_bucket, delta)
			end
		else
			m['rg'] = format_coord_int(active_gen)
			redis.call('HINCRBY', bytes_key, 'acc_' .. to_bucket, delta)
		end
	end
end

local function stream_entry_msg_id(stream_key, entry_id)
	if not entry_id or entry_id == '' then
		return nil
	end
	local entries = redis.call('XRANGE', stream_key, entry_id, entry_id)
	if #entries == 0 then
		return nil
	end
	local fields = entries[1][2]
	for i = 1, #fields, 2 do
		if fields[i] == 'id' then
			return fields[i + 1]
		end
	end
	return ''
end
`

// 1. enqueueReadyScript
// KEYS: [stream, payloads, meta, bytes]
// ARGV: [readyCap, maxStreamBytes, msgID, payloadBytes, contentJSON, metaJSON]
// Returns: 1 ok, 0 ErrBufferFull, -1 ErrDuplicateID, -2 partial prior enqueue detected (payload exists without meta)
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
-- Guard against duplicate XADD when a previous attempt wrote payloads (+ possibly XADD) and failed before HSET meta.
if redis.call('HEXISTS', KEYS[2], msgID) == 1 then
	return -2
end
if redis.call('XLEN', KEYS[1]) >= readyCap then
	return 0
end
if get_bytes(KEYS[4], 'stream') + payloadBytes > maxStreamBytes then
	return 0
end
local activeGen, gerr = recon_active_gen(KEYS[4])
if gerr then return gerr end

-- Write largest value first so maxmemory OOM fails before mutating queue membership.
redis.call('HSET', KEYS[2], msgID, contentJSON)
local sid = redis.call('XADD', KEYS[1], '*', 'id', msgID)
local m = cjson.decode(metaJSON)
m['stream_id'] = sid
m['bucket'] = 'stream'
barrier_add_gen(KEYS[4], m, 'stream', payloadBytes, activeGen)
redis.call('HSET', KEYS[3], msgID, cjson.encode(m))
incr_bytes(KEYS[4], 'stream', payloadBytes)
return 1
`)

// 2. enqueueScheduledScript
// KEYS: [delayed, payloads, meta, bytes]
// ARGV: [schedCap, maxSchedBytes, msgID, dueMs, payloadBytes, contentJSON, metaJSON]
// Returns: 1 ok, 0 ErrBufferFull, -1 ErrDuplicateID, -2 partial prior enqueue detected (payload exists without meta)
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
-- Guard against ambiguous retry when a previous attempt wrote payloads (+ possibly ZADD) and failed before HSET meta.
if redis.call('HEXISTS', KEYS[2], msgID) == 1 then
	return -2
end
if redis.call('ZCARD', KEYS[1]) >= schedCap then
	return 0
end
if get_bytes(KEYS[4], 'scheduled') + payloadBytes > maxSchedBytes then
	return 0
end
local activeGen, gerr = recon_active_gen(KEYS[4])
if gerr then return gerr end

-- Write largest value first, establish authoritative delayed membership before meta, then account bytes.
redis.call('HSET', KEYS[2], msgID, contentJSON)
redis.call('ZADD', KEYS[1], dueMs, msgID)
local m = cjson.decode(metaJSON)
m['bucket'] = 'scheduled'
m['send_at_ms'] = dueMs
barrier_add_gen(KEYS[4], m, 'scheduled', payloadBytes, activeGen)
redis.call('HSET', KEYS[3], msgID, cjson.encode(m))
incr_bytes(KEYS[4], 'scheduled', payloadBytes)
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
local activeGen, gerr = recon_active_gen(KEYS[4])
if gerr then return gerr end

local planStreamBytes = get_bytes(KEYS[4], 'stream')
local orphans = {}
local toPromote = {}

-- Phase 1: Decode and strictly validate every candidate due entry BEFORE mutating queue state.
for _, id in ipairs(ids) do
	local rawMeta = redis.call('HGET', KEYS[3], id)
	if not rawMeta then
		orphans[#orphans + 1] = id
	else
		local ok, m = pcall(cjson.decode, rawMeta)
		if not ok or type(m) ~= 'table' then
			return redis.error_reply('ERR corrupt metadata json for ' .. id)
		end
		local b = tonumber(m['payload_bytes']) or 0
		if planStreamBytes + b > maxStreamBytes then
			break
		end
		local metaRG, rgErr = parse_meta_rg_strict(m, rawMeta, id, activeGen)
		if rgErr then
			return rgErr
		end
		toPromote[#toPromote + 1] = {
			id = id,
			m = m,
			b = b,
			fromBucket = meta_bucket(m, 'scheduled'),
			metaRG = metaRG,
		}
		planStreamBytes = planStreamBytes + b
	end
end

-- Phase 2: Apply validated orphan cleanup and promotions.
for _, id in ipairs(orphans) do
	redis.call('ZREM', KEYS[2], id)
end

local promoted = 0
local promotedBytes = 0
for _, item in ipairs(toPromote) do
	local sid = redis.call('XADD', KEYS[1], '*', 'id', item.id)
	redis.call('ZREM', KEYS[2], item.id)
	local m = item.m
	m['bucket'] = 'stream'
	m['stream_id'] = sid
	m['dlq_id'] = ''
	m['parked_reason'] = ''
	m['parked_at_ms'] = 0
	barrier_move_gen(KEYS[4], m, item.fromBucket, 'stream', item.b, activeGen, item.metaRG)
	redis.call('HSET', KEYS[3], item.id, cjson.encode(m))
	move_bytes(KEYS[4], item.fromBucket, 'stream', item.b)
	promoted = promoted + 1
	promotedBytes = promotedBytes + item.b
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
	msgID = stream_entry_msg_id(KEYS[1], sid) or ''
end

local b = 0
local bucket = 'stream'
local m = nil
local rawMeta = nil
if msgID ~= '' then
	rawMeta = redis.call('HGET', KEYS[3], msgID)
	if rawMeta then
		local okMeta, decoded = pcall(cjson.decode, rawMeta)
		if not okMeta or type(decoded) ~= 'table' then
			return redis.error_reply('ERR corrupt metadata json for ' .. msgID)
		end
		m = decoded
		b = tonumber(m['payload_bytes']) or 0
		bucket = meta_bucket(m, 'stream')
	end
end

local activeGen, delArmed, metaRG, delErr = barrier_del_begin(KEYS[4], m, rawMeta, msgID)
if delErr then return delErr end
if msgID ~= '' then
	-- Delete payload BEFORE meta so interrupted deletion can never be mistaken for an active message.
	redis.call('HDEL', KEYS[2], msgID)
end
redis.call('XACK', KEYS[1], group, sid)
redis.call('XDEL', KEYS[1], sid)
if msgID ~= '' then
	redis.call('HDEL', KEYS[3], msgID)
	barrier_del_commit(KEYS[4], m, bucket, b, activeGen, delArmed, metaRG)
	decr_bytes(KEYS[4], bucket, b)
end
return 1
`)

// 5. cancelScheduledScript — cancels a message strictly in the scheduled bucket.
// Deletes payload FIRST so an interrupted cancellation is never resurrected as an incomplete scheduled enqueue.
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
local okMeta, m = pcall(cjson.decode, rawMeta)
if not okMeta or type(m) ~= 'table' then
	return redis.error_reply('ERR corrupt metadata json for ' .. msgID)
end
local keyErr = validate_meta_keys_strict(m, msgID)
if keyErr then return keyErr end
if m['bucket'] ~= 'scheduled' then
	return -1
end

local b = tonumber(m['payload_bytes']) or 0
local activeGen, delArmed, metaRG, delErr = barrier_del_begin(KEYS[4], m, rawMeta, msgID)
if delErr then return delErr end
-- Delete payload FIRST (memory-freeing): any partial cancel lacks payload and reconciles as deletion, never resurrection.
redis.call('HDEL', KEYS[2], msgID)
redis.call('ZREM', KEYS[1], msgID)
redis.call('HDEL', KEYS[3], msgID)
barrier_del_commit(KEYS[4], m, 'scheduled', b, activeGen, delArmed, metaRG)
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
local okMeta, m = pcall(cjson.decode, rawMeta)
if not okMeta or type(m) ~= 'table' then
	return redis.error_reply('ERR corrupt metadata json for ' .. msgID)
end
local keyErr = validate_meta_keys_strict(m, msgID)
if keyErr then return keyErr end
local b = tonumber(m['payload_bytes']) or 0
local fromBucket = meta_bucket(m, 'stream')

local curCount = redis.call('ZCARD', KEYS[2])
local curSchedBytes = get_bytes(KEYS[4], 'scheduled')
local activeGen, gerr = recon_active_gen(KEYS[4])
if gerr then return gerr end
local metaRG, rgErr = parse_meta_rg_strict(m, rawMeta, msgID, activeGen)
if rgErr then return rgErr end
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
m['dlq_id'] = ''
m['parked_reason'] = ''
m['parked_dlq_reason'] = ''
m['parked_at_ms'] = 0
barrier_move_gen(KEYS[4], m, fromBucket, 'scheduled', b, activeGen, metaRG)
redis.call('HSET', KEYS[3], msgID, cjson.encode(m))
move_bytes(KEYS[4], fromBucket, 'scheduled', b)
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
local okMeta, m = pcall(cjson.decode, rawMeta)
if not okMeta or type(m) ~= 'table' then
	return redis.error_reply('ERR corrupt metadata json for ' .. msgID)
end
local keyErr = validate_meta_keys_strict(m, msgID)
if keyErr then return keyErr end
local b = tonumber(m['payload_bytes']) or 0
local fromBucket = meta_bucket(m, 'stream')

local curDLQCount = redis.call('XLEN', KEYS[2])
local curDLQBytes = get_bytes(KEYS[4], 'dlq')
local activeGen, gerr = recon_active_gen(KEYS[4])
if gerr then return gerr end
local metaRG, rgErr = parse_meta_rg_strict(m, rawMeta, msgID, activeGen)
if rgErr then return rgErr end
if curDLQCount >= dlqMaxEntries or (curDLQBytes + b > maxDLQBytes) then
	-- Do NOT XACK/XDEL or trim older DLQ entries: park safely in PEL.
	m['parked_reason'] = 'dlq_full'
	m['parked_dlq_reason'] = reason
	m['parked_at_ms'] = nowMs
	m['last_error'] = lastErr
	redis.call('HSET', KEYS[3], msgID, cjson.encode(m))
	return -3
end

local did = redis.call('XADD', KEYS[2], '*', 'id', msgID, 'reason', reason, 'error', lastErr, 'failed_at', format_coord_int(nowMs))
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
barrier_move_gen(KEYS[4], m, fromBucket, 'dlq', b, activeGen, metaRG)
redis.call('HSET', KEYS[3], msgID, cjson.encode(m))
move_bytes(KEYS[4], fromBucket, 'dlq', b)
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

local msgID = stream_entry_msg_id(KEYS[1], did)
if not msgID or msgID == '' then
	return 0
end

local rawMeta = redis.call('HGET', KEYS[3], msgID)
if not rawMeta then
	return 0
end
local okMeta, m = pcall(cjson.decode, rawMeta)
if not okMeta or type(m) ~= 'table' then
	return redis.error_reply('ERR corrupt metadata json for ' .. msgID)
end
local keyErr = validate_meta_keys_strict(m, msgID)
if keyErr then return keyErr end
local b = tonumber(m['payload_bytes']) or 0
local fromBucket = meta_bucket(m, 'dlq')

if redis.call('XLEN', KEYS[2]) >= readyCap or (get_bytes(KEYS[4], 'stream') + b > maxStreamBytes) then
	return -2
end
local activeGen, gerr = recon_active_gen(KEYS[4])
if gerr then return gerr end
local metaRG, rgErr = parse_meta_rg_strict(m, rawMeta, msgID, activeGen)
if rgErr then return rgErr end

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
barrier_move_gen(KEYS[4], m, fromBucket, 'stream', b, activeGen, metaRG)
redis.call('HSET', KEYS[3], msgID, cjson.encode(m))
move_bytes(KEYS[4], fromBucket, 'stream', b)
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
local msgID = stream_entry_msg_id(KEYS[1], did)
if msgID == nil then
	return 0
end

local b = 0
local bucket = 'dlq'
local m = nil
local rawMeta = nil
if msgID ~= '' then
	rawMeta = redis.call('HGET', KEYS[3], msgID)
	if rawMeta then
		local okMeta, decoded = pcall(cjson.decode, rawMeta)
		if not okMeta or type(decoded) ~= 'table' then
			return redis.error_reply('ERR corrupt metadata json for ' .. msgID)
		end
		m = decoded
		b = tonumber(m['payload_bytes']) or 0
		bucket = meta_bucket(m, 'dlq')
	end
end

local activeGen, delArmed, metaRG, delErr = barrier_del_begin(KEYS[4], m, rawMeta, msgID)
if delErr then return delErr end
if msgID ~= '' then
	-- Delete payload FIRST so an interrupted purge never leaves a resurrectable payload.
	redis.call('HDEL', KEYS[2], msgID)
end
redis.call('XDEL', KEYS[1], did)
if msgID ~= '' then
	redis.call('HDEL', KEYS[3], msgID)
	barrier_del_commit(KEYS[4], m, bucket, b, activeGen, delArmed, metaRG)
	decr_bytes(KEYS[4], bucket, b)
end
return 1
`)

// 11. reconcileEntryScript — atomic per-message O(1) queue membership, pointer, and metadata reconciliation.
// Accepts Go-discovered live stream/DLQ ID hints (ARGV[5], ARGV[6]) and re-verifies EVERY reference
// atomically inside Lua. NEVER applies non-idempotent byte deltas directly; aggregate byte accounting
// is reconciled via chunked generation-tagged reconcileBytesScript (#12) with write-barrier consistency.
// KEYS: [stream, delayed, dlq, payloads, meta, bytes]
// ARGV: [group, msgID, minOrphanAgeMs, nowMs, hintStreamID, hintDLQID]
// Returns: action string ("ok" | "orphan_payload_deleted" | "orphan_meta_deleted" | "orphan_stream_deleted" |
//          "orphan_delayed_deleted" | "orphan_dlq_deleted" | "partial_enqueue_repaired" |
//          "partial_scheduled_enqueue_repaired" | "partial_retry_repaired" | "partial_promote_repaired" |
//          "partial_dlq_repaired" | "partial_replay_repaired" | "missing_payload_repaired" |
//          "bucket_repaired" | "pointer_repaired")
var reconcileEntryScript = redis.NewScript(luaHelpers + `
local err = check_type(KEYS[1], 'stream') or check_type(KEYS[2], 'zset') or check_type(KEYS[3], 'stream')
	or check_type(KEYS[4], 'hash') or check_type(KEYS[5], 'hash') or check_type(KEYS[6], 'hash')
if err then return err end

-- Strictly validate active sweep generation BEFORE performing any repair mutation.
local activeGen, gerr = recon_active_gen(KEYS[6])
if gerr then return gerr end
local function check_can_invalidate_recon()
	if activeGen >= MAX_SAFE_COORD_INT then
		return redis.error_reply('ERR coordination field recon_gen overflow')
	end
	return nil
end

local group = ARGV[1]
local msgID = ARGV[2]
local minOrphanAgeMs = tonumber(ARGV[3])
local nowMs = tonumber(ARGV[4])
local hintSid = ARGV[5] or ''
local hintDid = ARGV[6] or ''

-- Atomically verify hints belong to msgID right now in Redis.
local validHintSid = ''
if hintSid ~= '' and stream_entry_msg_id(KEYS[1], hintSid) == msgID then
	validHintSid = hintSid
end
local validHintDid = ''
if hintDid ~= '' and stream_entry_msg_id(KEYS[3], hintDid) == msgID then
	validHintDid = hintDid
end

local delayedScore = redis.call('ZSCORE', KEYS[2], msgID)
local inDelayed = (delayedScore ~= false)
local hasPayload = (redis.call('HEXISTS', KEYS[4], msgID) == 1)
local rawMeta = redis.call('HGET', KEYS[5], msgID)

if not rawMeta then
	local inStream = (validHintSid ~= '')
	local inDLQ = (validHintDid ~= '')
	if inStream or inDelayed or inDLQ then
		if hasPayload then
			local invErr = check_can_invalidate_recon()
			if invErr then return invErr end
			local b = tonumber(redis.call('HSTRLEN', KEYS[4], msgID)) or 0
			local m = {
				attempts = 0,
				payload_bytes = b,
				created_at_ms = nowMs,
			}
			if inStream then
				if inDelayed then
					redis.call('ZREM', KEYS[2], msgID)
				end
				if inDLQ then
					redis.call('XDEL', KEYS[3], validHintDid)
				end
				m['bucket'] = 'stream'
				m['stream_id'] = validHintSid
				invalidate_active_recon_gen(KEYS[6], activeGen)
				redis.call('HSET', KEYS[5], msgID, cjson.encode(m))
				return 'partial_enqueue_repaired'
			elseif inDelayed then
				if inDLQ then
					redis.call('XDEL', KEYS[3], validHintDid)
				end
				m['bucket'] = 'scheduled'
				m['send_at_ms'] = tonumber(delayedScore) or nowMs
				invalidate_active_recon_gen(KEYS[6], activeGen)
				redis.call('HSET', KEYS[5], msgID, cjson.encode(m))
				return 'partial_enqueue_repaired'
			else
				m['bucket'] = 'dlq'
				m['dlq_id'] = validHintDid
				invalidate_active_recon_gen(KEYS[6], activeGen)
				redis.call('HSET', KEYS[5], msgID, cjson.encode(m))
				return 'partial_dlq_repaired'
			end
		end
		-- No meta and no payload: remove dangling queue references.
		local action = 'orphan_stream_deleted'
		if inStream then
			if #redis.call('XPENDING', KEYS[1], group, validHintSid, validHintSid, 1) == 1 then
				redis.call('XACK', KEYS[1], group, validHintSid)
			end
			redis.call('XDEL', KEYS[1], validHintSid)
		end
		if inDelayed then
			redis.call('ZREM', KEYS[2], msgID)
			if not inStream then action = 'orphan_delayed_deleted' end
		end
		if inDLQ then
			redis.call('XDEL', KEYS[3], validHintDid)
			if not inStream and not inDelayed then action = 'orphan_dlq_deleted' end
		end
		return action
	end
	if hasPayload then
		-- Payload-only leftover from an uncommitted Enqueue() that returned an error before XADD/ZADD.
		redis.call('HDEL', KEYS[4], msgID)
		return 'orphan_payload_deleted'
	end
	return 'ok'
end

local okMeta, m = pcall(cjson.decode, rawMeta)
if not okMeta or type(m) ~= 'table' then
	return redis.error_reply('ERR corrupt metadata json for ' .. msgID)
end
local keyErr = validate_meta_keys_strict(m, msgID)
if keyErr then return keyErr end
local b = tonumber(m['payload_bytes']) or 0
local oldBucket = type(m['bucket']) == 'string' and m['bucket'] or ''
local metaSid = type(m['stream_id']) == 'string' and m['stream_id'] or ''
local metaDid = type(m['dlq_id']) == 'string' and m['dlq_id'] or ''

-- Resolve live stream membership across both meta.stream_id and Go-discovered hintStreamID.
local metaSidLive = (metaSid ~= '' and stream_entry_msg_id(KEYS[1], metaSid) == msgID)
local liveSid = ''
local deduped = false
if metaSidLive and validHintSid ~= '' and metaSid ~= validHintSid then
	local metaInPEL = (#redis.call('XPENDING', KEYS[1], group, metaSid, metaSid, 1) == 1)
	local hintInPEL = (#redis.call('XPENDING', KEYS[1], group, validHintSid, validHintSid, 1) == 1)
	if hintInPEL and not metaInPEL then
		redis.call('XDEL', KEYS[1], metaSid)
		liveSid = validHintSid
	else
		if hintInPEL then
			redis.call('XACK', KEYS[1], group, validHintSid)
		end
		redis.call('XDEL', KEYS[1], validHintSid)
		liveSid = metaSid
	end
	deduped = true
elseif metaSidLive then
	liveSid = metaSid
elseif validHintSid ~= '' then
	liveSid = validHintSid
end

-- Resolve live DLQ membership across both meta.dlq_id and Go-discovered hintDLQID.
local metaDidLive = (metaDid ~= '' and stream_entry_msg_id(KEYS[3], metaDid) == msgID)
local liveDid = ''
if metaDidLive and validHintDid ~= '' and metaDid ~= validHintDid then
	if validHintDid > metaDid then
		redis.call('XDEL', KEYS[3], metaDid)
		liveDid = validHintDid
	else
		redis.call('XDEL', KEYS[3], validHintDid)
		liveDid = metaDid
	end
	deduped = true
elseif metaDidLive then
	liveDid = metaDid
elseif validHintDid ~= '' then
	liveDid = validHintDid
end

local inStream = (liveSid ~= '')
local inPEL = (inStream and #redis.call('XPENDING', KEYS[1], group, liveSid, liveSid, 1) == 1)
local inDLQ = (liveDid ~= '')

if not hasPayload and (inStream or inDelayed or inDLQ) then
	local invErr = check_can_invalidate_recon()
	if invErr then return invErr end
	if inStream then
		if inPEL then
			redis.call('XACK', KEYS[1], group, liveSid)
		end
		redis.call('XDEL', KEYS[1], liveSid)
	end
	if inDelayed then
		redis.call('ZREM', KEYS[2], msgID)
	end
	if inDLQ then
		redis.call('XDEL', KEYS[3], liveDid)
	end
	redis.call('HDEL', KEYS[5], msgID)
	invalidate_active_recon_gen(KEYS[6], activeGen)
	return 'missing_payload_repaired'
end

-- Partial DLQ or Replay transition: present in BOTH stream and DLQ.
if inStream and inDLQ then
	local invErr = check_can_invalidate_recon()
	if invErr then return invErr end
	if oldBucket == 'dlq' then
		redis.call('XDEL', KEYS[3], liveDid)
		if inDelayed then
			redis.call('ZREM', KEYS[2], msgID)
		end
		m['attempts'] = 0
		m['last_error'] = ''
		m['send_at_ms'] = 0
		m['bucket'] = 'stream'
		m['stream_id'] = liveSid
		m['dlq_id'] = ''
		m['parked_reason'] = ''
		m['parked_dlq_reason'] = ''
		m['parked_at_ms'] = 0
		m['rg'] = nil
		invalidate_active_recon_gen(KEYS[6], activeGen)
		redis.call('HSET', KEYS[5], msgID, cjson.encode(m))
		return 'partial_replay_repaired'
	else
		if inPEL then
			redis.call('XACK', KEYS[1], group, liveSid)
		end
		redis.call('XDEL', KEYS[1], liveSid)
		if inDelayed then
			redis.call('ZREM', KEYS[2], msgID)
		end
		m['bucket'] = 'dlq'
		m['stream_id'] = ''
		m['dlq_id'] = liveDid
		m['parked_reason'] = ''
		m['parked_dlq_reason'] = ''
		m['parked_at_ms'] = 0
		m['rg'] = nil
		invalidate_active_recon_gen(KEYS[6], activeGen)
		redis.call('HSET', KEYS[5], msgID, cjson.encode(m))
		return 'partial_dlq_repaired'
	end
end

-- Partial Retry or Promote transition: present in BOTH stream and delayed.
-- Distinguish strictly via recorded source bucket (oldBucket), NOT inPEL, so a partial
-- nackRetryScript after XACK and before XDEL (where inPEL==false) is NEVER misclassified as promote.
if inStream and inDelayed then
	local invErr = check_can_invalidate_recon()
	if invErr then return invErr end
	if oldBucket == 'scheduled' then
		redis.call('ZREM', KEYS[2], msgID)
		m['bucket'] = 'stream'
		m['stream_id'] = liveSid
		m['dlq_id'] = ''
		m['parked_reason'] = ''
		m['parked_at_ms'] = 0
		m['rg'] = nil
		invalidate_active_recon_gen(KEYS[6], activeGen)
		redis.call('HSET', KEYS[5], msgID, cjson.encode(m))
		return 'partial_promote_repaired'
	else
		if inPEL then
			redis.call('XACK', KEYS[1], group, liveSid)
		end
		redis.call('XDEL', KEYS[1], liveSid)
		m['bucket'] = 'scheduled'
		m['send_at_ms'] = tonumber(delayedScore) or tonumber(m['send_at_ms']) or nowMs
		m['stream_id'] = ''
		m['dlq_id'] = ''
		m['parked_reason'] = ''
		m['parked_dlq_reason'] = ''
		m['parked_at_ms'] = 0
		m['rg'] = nil
		invalidate_active_recon_gen(KEYS[6], activeGen)
		redis.call('HSET', KEYS[5], msgID, cjson.encode(m))
		return 'partial_retry_repaired'
	end
end

-- Defensive: present in BOTH delayed and DLQ.
if inDelayed and inDLQ then
	local invErr = check_can_invalidate_recon()
	if invErr then return invErr end
	redis.call('ZREM', KEYS[2], msgID)
	m['bucket'] = 'dlq'
	m['stream_id'] = ''
	m['dlq_id'] = liveDid
	m['parked_reason'] = ''
	m['parked_dlq_reason'] = ''
	m['parked_at_ms'] = 0
	m['rg'] = nil
	invalidate_active_recon_gen(KEYS[6], activeGen)
	redis.call('HSET', KEYS[5], msgID, cjson.encode(m))
	return 'partial_dlq_repaired'
end

-- Absent from ALL three queues (verified across both meta pointers and live stream/DLQ discovery).
if not inStream and not inDelayed and not inDLQ then
	-- Every intentional deletion (cancelScheduled, ackStream, purgeDLQ) deletes payload BEFORE meta.
	-- Therefore a missing-payload orphan meta is always an interrupted deletion (never resurrect).
	if not hasPayload then
		local invErr = check_can_invalidate_recon()
		if invErr then return invErr end
		redis.call('HDEL', KEYS[5], msgID)
		invalidate_active_recon_gen(KEYS[6], activeGen)
		return 'orphan_meta_deleted'
	end
	-- Defensive recovery: if delayed ZSET member is missing while payload + scheduled meta survive
	-- (e.g., external ZSET loss or upgrade from an older writer), restore ZSET membership without
	-- resurrecting cancelled entries (which have already deleted payloads).
	local sendAtMs = tonumber(m['send_at_ms']) or 0
	if oldBucket == 'scheduled' and sendAtMs > 0 then
		local invErr = check_can_invalidate_recon()
		if invErr then return invErr end
		redis.call('ZADD', KEYS[2], sendAtMs, msgID)
		invalidate_active_recon_gen(KEYS[6], activeGen)
		return 'partial_scheduled_enqueue_repaired'
	end
	local createdAt = tonumber(m['created_at_ms']) or 0
	if nowMs - createdAt >= minOrphanAgeMs then
		local invErr = check_can_invalidate_recon()
		if invErr then return invErr end
		redis.call('HDEL', KEYS[4], msgID)
		redis.call('HDEL', KEYS[5], msgID)
		invalidate_active_recon_gen(KEYS[6], activeGen)
		return 'orphan_meta_deleted'
	end
	return 'ok'
end

-- Single-queue membership: reconcile bucket and pointer (stream_id/dlq_id) drift.
local actualBucket = oldBucket
local wantSid = ''
local wantDid = ''
if inStream then
	actualBucket = 'stream'
	wantSid = liveSid
elseif inDelayed then
	actualBucket = 'scheduled'
elseif inDLQ then
	actualBucket = 'dlq'
	wantDid = liveDid
end

local bucketChanged = (actualBucket ~= oldBucket)
local ptrChanged = (metaSid ~= wantSid or metaDid ~= wantDid)

if bucketChanged or ptrChanged or deduped then
	if bucketChanged then
		local invErr = check_can_invalidate_recon()
		if invErr then return invErr end
	end
	m['bucket'] = actualBucket
	m['stream_id'] = wantSid
	m['dlq_id'] = wantDid
	if bucketChanged then
		m['rg'] = nil
		invalidate_active_recon_gen(KEYS[6], activeGen)
	end
	if actualBucket == 'dlq' and (bucketChanged or metaDid ~= wantDid) then
		m['parked_reason'] = ''
		m['parked_dlq_reason'] = ''
		m['parked_at_ms'] = 0
		redis.call('HSET', KEYS[5], msgID, cjson.encode(m))
		return 'partial_dlq_repaired'
	end
	if actualBucket == 'stream' and oldBucket == 'dlq' then
		m['attempts'] = 0
		m['last_error'] = ''
		m['send_at_ms'] = 0
		m['parked_reason'] = ''
		m['parked_dlq_reason'] = ''
		m['parked_at_ms'] = 0
		redis.call('HSET', KEYS[5], msgID, cjson.encode(m))
		return 'partial_replay_repaired'
	end
	if actualBucket == 'scheduled' and oldBucket == 'stream' then
		m['send_at_ms'] = tonumber(delayedScore) or tonumber(m['send_at_ms']) or nowMs
		m['parked_reason'] = ''
		m['parked_dlq_reason'] = ''
		m['parked_at_ms'] = 0
		redis.call('HSET', KEYS[5], msgID, cjson.encode(m))
		return 'partial_retry_repaired'
	end
	redis.call('HSET', KEYS[5], msgID, cjson.encode(m))
	if bucketChanged then
		return 'bucket_repaired'
	end
	return 'pointer_repaired'
end

return 'ok'
`)

// 12. reconcileBytesScript — Design Amendment: bounded O(64) generation-tagged byte reconciliation
// with cross-instance lease ownership fencing and concurrent write-barrier consistency
// (NO O(N) full-hash Lua stall, NO growing Lua seen table, NO healthy-sweep supersession livelock).
//
// Invariants maintained across start -> chunk(<=64) -> finish (or abort):
//   1. acc_<bucket> always equals the exact sum of payload_bytes for all live entries in <bucket>
//      with rg == gen; every mutating script updates acc_<bucket> atomically while recon_in_progress=='1'.
//   2. Only ONE coordinator owns a healthy active sweep (recon_owner + recon_gen + Redis server TIME
//      heartbeat refreshed on every <=64-ID chunk). Another healthy instance invoking Reconcile() or
//      reconcileBytes() NEVER supersedes an active healthy sweep; instead it waits for recon_completed_gen
//      >= activeGen, or takes over cleanly only after lease expiry (crashed owner) or explicit invalidation.
//   3. Genuine partial-state repair in reconcileEntryScript atomically invalidates a tainted active sweep
//      via invalidate_active_recon(), fencing out subsequent chunk/finish (-1) from the tainted owner.
//
// KEYS: [meta, bytes]
// ARGV:
//   mode='start':  ['start', owner, leaseTTLMs, clearDirty, clearEpoch] -> {1, gen, 0, 0} (acquired),
//                                                                          {0, activeGen, remMs, 0} (healthy peer active), or
//                                                                          {-2, curGen, curDirty, curEpoch} (unresolved deletion tombstones)
//   mode='chunk':  ['chunk', gen, owner, id1..id64]                     -> sweptCount (>=0), -1 (fenced), or -2 (deletion-dirty invalidated); hard-rejects >64 IDs
//   mode='finish': ['finish', gen, owner]                               -> 1 (repaired), 0 (exact), -1 (fenced), or -2 (deletion-dirty invalidated)
//   mode='abort':  ['abort', gen, owner]                                -> 1 (aborted) or 0 (not active owner); NEVER clears recon_del_dirty
var reconcileBytesScript = redis.NewScript(luaHelpers + `
local err = check_type(KEYS[1], 'hash') or check_type(KEYS[2], 'hash')
if err then return err end

local mode = ARGV[1]

if mode == 'start' then
	local owner = ARGV[2] or ''
	local leaseTTLMs = tonumber(ARGV[3]) or 15000
	local clearDirty, cdErr = parse_arg_coord_int_strict(ARGV[4], 'clearDirty', true)
	if cdErr then return cdErr end
	local clearEpoch, ceErr = parse_arg_coord_int_strict(ARGV[5], 'clearEpoch', true)
	if ceErr then return ceErr end
	if leaseTTLMs < 100 then
		leaseTTLMs = 100
	end
	local nowMs = redis_now_ms()
	local inProg, perr = read_recon_in_progress_strict(KEYS[2])
	if perr then return perr end
	local curGen, gerr = read_nonneg_int_strict(KEYS[2], 'recon_gen')
	if gerr then return gerr end
	if inProg == '1' and curGen == 0 then
		return redis.error_reply('ERR corrupt coordination field recon_gen: active sweep cannot have gen 0')
	end
	local curDirty, derr = read_nonneg_int_strict(KEYS[2], 'recon_del_dirty')
	if derr then return derr end
	local curEpoch, eerr = read_nonneg_int_strict(KEYS[2], 'recon_del_clear_epoch')
	if eerr then return eerr end
	local nextEpoch = curEpoch
	if curDirty > 0 then
		if clearDirty < 0 or clearDirty ~= curDirty or clearEpoch ~= curEpoch then
			-- Unresolved deletion tombstones exist that were not covered by caller's full entry scan
			-- (including partial deletions that began during pre-sweep entry discovery or after an ABA reset).
			if inProg == '1' then
				if curGen >= MAX_SAFE_COORD_INT then
					return redis.error_reply('ERR coordination field recon_gen overflow')
				end
				redis.call('HSET', KEYS[2],
					'recon_gen', format_coord_int(curGen + 1),
					'recon_in_progress', '0',
					'recon_owner', '')
			end
			return {-2, curGen, curDirty, curEpoch}
		end
		if curEpoch >= MAX_SAFE_COORD_INT then
			return redis.error_reply('ERR coordination field recon_del_clear_epoch overflow')
		end
		nextEpoch = curEpoch + 1
	elseif inProg == '1' then
		local hb = tonumber(redis.call('HGET', KEYS[2], 'recon_heartbeat_ms') or '0') or 0
		local ageMs = nowMs - hb
		if curGen > 0 and ageMs < leaseTTLMs then
			local remMs = leaseTTLMs - ageMs
			if remMs < 1 then remMs = 1 end
			return {0, curGen, remMs, 0}
		end
	end
	if curGen >= MAX_SAFE_COORD_INT then
		return redis.error_reply('ERR coordination field recon_gen overflow')
	end
	local gen = curGen + 1
	redis.call('HSET', KEYS[2],
		'recon_gen', format_coord_int(gen),
		'recon_in_progress', '1',
		'recon_owner', owner,
		'recon_started_ms', format_coord_int(nowMs),
		'recon_heartbeat_ms', format_coord_int(nowMs),
		'recon_del_dirty', '0',
		'recon_del_clear_epoch', format_coord_int(nextEpoch),
		'acc_stream', '0',
		'acc_scheduled', '0',
		'acc_dlq', '0')
	return {1, gen, 0, 0}
end

if mode == 'chunk' then
	local maxChunkIDs = 64
	if (#ARGV - 3) > maxChunkIDs then
		return redis.error_reply('ERR reconcileBytesScript chunk exceeds hard 64-ID limit')
	end
	local gen, genArgErr = parse_arg_coord_int_strict(ARGV[2], 'gen', false)
	if genArgErr then return genArgErr end
	local owner = ARGV[3] or ''
	local inProg, perr = read_recon_in_progress_strict(KEYS[2])
	if perr then return perr end
	local curDirty, derr = read_nonneg_int_strict(KEYS[2], 'recon_del_dirty')
	if derr then return derr end
	local _, eerr = read_nonneg_int_strict(KEYS[2], 'recon_del_clear_epoch')
	if eerr then return eerr end
	local curGen, gerr = read_nonneg_int_strict(KEYS[2], 'recon_gen')
	if gerr then return gerr end
	if inProg == '1' and curGen == 0 then
		return redis.error_reply('ERR corrupt coordination field recon_gen: active sweep cannot have gen 0')
	end
	if inProg ~= '1'
		or curGen ~= gen
		or (redis.call('HGET', KEYS[2], 'recon_owner') or '') ~= owner then
		return -1
	end
	if curDirty > 0 then
		if curGen >= MAX_SAFE_COORD_INT then
			return redis.error_reply('ERR coordination field recon_gen overflow')
		end
		-- A terminal deletion script failed mid-flight: invalidate this active generation
		-- WITHOUT clearing recon_del_dirty so full tombstone cleanup runs before committing.
		redis.call('HSET', KEYS[2],
			'recon_gen', format_coord_int(gen + 1),
			'recon_in_progress', '0',
			'recon_owner', '')
		return -2
	end
	-- Phase 1: Decode and strictly validate ALL entries in the chunk (max 64 IDs) BEFORE mutating
	-- any metadata, heartbeat, or accumulator so an invalid/out-of-range/future m['rg'] can NEVER
	-- silently skip a live message or leave half-tagged chunk state.
	local toSweep = {}
	for i = 4, #ARGV do
		local id = ARGV[i]
		local raw = redis.call('HGET', KEYS[1], id)
		if raw then
			local ok, m = pcall(cjson.decode, raw)
			if not ok or type(m) ~= 'table' then
				return redis.error_reply('ERR corrupt metadata json for ' .. id)
			end
			local rg, rgErr = parse_meta_rg_strict(m, raw, id, gen)
			if rgErr then
				return rgErr
			end
			if rg < gen then
				toSweep[#toSweep + 1] = {id = id, m = m}
			end
		end
	end

	-- Phase 2: Refresh sweep heartbeat and apply validated generation tags and accumulator deltas.
	redis.call('HSET', KEYS[2], 'recon_heartbeat_ms', format_coord_int(redis_now_ms()))
	local genStr = format_coord_int(gen)
	local dStream = 0
	local dSched = 0
	local dDLQ = 0
	local swept = 0
	for _, item in ipairs(toSweep) do
		local m = item.m
		m['rg'] = genStr
		redis.call('HSET', KEYS[1], item.id, cjson.encode(m))
		local pb = tonumber(m['payload_bytes']) or 0
		local bucket = m['bucket']
		if pb > 0 then
			if bucket == 'stream' then
				dStream = dStream + pb
			elseif bucket == 'scheduled' then
				dSched = dSched + pb
			elseif bucket == 'dlq' then
				dDLQ = dDLQ + pb
			end
		end
		swept = swept + 1
	end
	if dStream > 0 then
		redis.call('HINCRBY', KEYS[2], 'acc_stream', dStream)
	end
	if dSched > 0 then
		redis.call('HINCRBY', KEYS[2], 'acc_scheduled', dSched)
	end
	if dDLQ > 0 then
		redis.call('HINCRBY', KEYS[2], 'acc_dlq', dDLQ)
	end
	return swept
end

if mode == 'finish' then
	local gen, genArgErr = parse_arg_coord_int_strict(ARGV[2], 'gen', false)
	if genArgErr then return genArgErr end
	local owner = ARGV[3] or ''
	local inProg, perr = read_recon_in_progress_strict(KEYS[2])
	if perr then return perr end
	local curDirty, derr = read_nonneg_int_strict(KEYS[2], 'recon_del_dirty')
	if derr then return derr end
	local _, eerr = read_nonneg_int_strict(KEYS[2], 'recon_del_clear_epoch')
	if eerr then return eerr end
	local curGen, gerr = read_nonneg_int_strict(KEYS[2], 'recon_gen')
	if gerr then return gerr end
	if inProg == '1' and curGen == 0 then
		return redis.error_reply('ERR corrupt coordination field recon_gen: active sweep cannot have gen 0')
	end
	if inProg ~= '1'
		or curGen ~= gen
		or (redis.call('HGET', KEYS[2], 'recon_owner') or '') ~= owner then
		return -1
	end
	if curDirty > 0 then
		if curGen >= MAX_SAFE_COORD_INT then
			return redis.error_reply('ERR coordination field recon_gen overflow')
		end
		-- Refuse to commit potentially overstated/understated accumulators; preserve recon_del_dirty
		-- so full tombstone cleanup must run before any fresh sweep can commit.
		redis.call('HSET', KEYS[2],
			'recon_gen', format_coord_int(gen + 1),
			'recon_in_progress', '0',
			'recon_owner', '')
		return -2
	end
	local accStream = tonumber(redis.call('HGET', KEYS[2], 'acc_stream') or '0') or 0
	local accSched = tonumber(redis.call('HGET', KEYS[2], 'acc_scheduled') or '0') or 0
	local accDLQ = tonumber(redis.call('HGET', KEYS[2], 'acc_dlq') or '0') or 0
	if accStream < 0 then accStream = 0 end
	if accSched < 0 then accSched = 0 end
	if accDLQ < 0 then accDLQ = 0 end

	local curStream = get_bytes(KEYS[2], 'stream')
	local curSched = get_bytes(KEYS[2], 'scheduled')
	local curDLQ = get_bytes(KEYS[2], 'dlq')

	local repaired = 0
	if curStream ~= accStream or curSched ~= accSched or curDLQ ~= accDLQ then
		redis.call('HSET', KEYS[2],
			'stream', format_coord_int(accStream),
			'scheduled', format_coord_int(accSched),
			'dlq', format_coord_int(accDLQ))
		repaired = 1
	end
	redis.call('HSET', KEYS[2],
		'recon_in_progress', '0',
		'recon_owner', '',
		'recon_completed_gen', format_coord_int(gen))
	return repaired
end

if mode == 'abort' then
	local gen, genArgErr = parse_arg_coord_int_strict(ARGV[2], 'gen', false)
	if genArgErr then return genArgErr end
	local owner = ARGV[3] or ''
	local inProg, perr = read_recon_in_progress_strict(KEYS[2])
	if perr then return perr end
	local curGen, gerr = read_nonneg_int_strict(KEYS[2], 'recon_gen')
	if gerr then return gerr end
	if inProg == '1' and curGen == 0 then
		return redis.error_reply('ERR corrupt coordination field recon_gen: active sweep cannot have gen 0')
	end
	if inProg == '1'
		and curGen == gen
		and (redis.call('HGET', KEYS[2], 'recon_owner') or '') == owner then
		-- Release active sweep ownership WITHOUT clearing recon_del_dirty: aborting a cancelled
		-- sweep does not clean up any interrupted deletion tombstones elsewhere in the namespace.
		redis.call('HSET', KEYS[2],
			'recon_in_progress', '0',
			'recon_owner', '')
		return 1
	end
	return 0
end

return redis.error_reply('ERR unknown reconcileBytesScript mode')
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

	// Pre-initialize byte-accounting hash fields (fail-closed if {tag}:bytes has WRONGTYPE).
	initPipe := client.Pipeline()
	initPipe.HSetNX(ctx, keys.bytes, "stream", "0")
	initPipe.HSetNX(ctx, keys.bytes, "scheduled", "0")
	initPipe.HSetNX(ctx, keys.bytes, "dlq", "0")
	if _, err := initPipe.Exec(ctx); err != nil {
		bgCancel()
		_ = client.Close()
		return nil, fmt.Errorf("failed to initialize redis byte accounting hash: %w", err)
	}

	// Register Redis-specific Prometheus metrics once and publish configured byte ceilings.
	metrics.RegisterRedisMetrics()
	metrics.RedisMaxBytes.WithLabelValues("stream").Set(float64(b.maxStreamBytes))
	metrics.RedisMaxBytes.WithLabelValues("scheduled").Set(float64(b.maxScheduledBytes))
	metrics.RedisMaxBytes.WithLabelValues("dlq").Set(float64(b.maxDLQBytes))
	metrics.RedisParkedEntries.WithLabelValues("retry_full").Set(0)
	metrics.RedisParkedEntries.WithLabelValues("dlq_full").Set(0)

	// Fail closed if startup reconciliation or initial backlog snapshot fails.
	recCtx, recCancel := context.WithTimeout(context.Background(), 30*time.Second)
	_, recErr := b.Reconcile(recCtx)
	recCancel()
	if recErr != nil {
		metrics.RedisReconcileErrorsTotal.Inc()
		bgCancel()
		_ = client.Close()
		return nil, fmt.Errorf("redis startup reconciliation failed: %w", recErr)
	}
	if _, err := b.refreshSnapshot(ctx); err != nil {
		bgCancel()
		_ = client.Close()
		return nil, fmt.Errorf("redis initial snapshot refresh failed: %w", err)
	}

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

	runEnqueue := func() (int64, error) {
		if isScheduled {
			return enqueueScheduledScript.Run(ctx, b.client,
				[]string{b.keys.delayed, b.keys.payloads, b.keys.meta, b.keys.bytes},
				b.scheduledCapacity, b.maxScheduledBytes, msg.ID, meta.SendAtMs, payloadLen, string(contentBytes), string(metaBytes),
			).Int64()
		}
		return enqueueReadyScript.Run(ctx, b.client,
			[]string{b.keys.stream, b.keys.payloads, b.keys.meta, b.keys.bytes},
			b.readyCapacity, b.maxStreamBytes, msg.ID, payloadLen, string(contentBytes), string(metaBytes),
		).Int64()
	}

	res, err := runEnqueue()
	if err != nil {
		return fmt.Errorf("redis enqueue failed: %w", err)
	}

	// -2 indicates a partial prior enqueue left payloads[msg.ID] without meta[msg.ID] (either
	// uncommitted payload-only or post-XADD/ZADD before HSET meta). Resolve it atomically for
	// this single msg.ID so retries NEVER produce duplicate stream entries.
	if res == -2 {
		action, recErr := b.recoverPartialEnqueue(ctx, msg.ID, isScheduled)
		if recErr != nil {
			return fmt.Errorf("redis partial enqueue recovery failed for %s: %w", msg.ID, recErr)
		}
		switch action {
		case "partial_enqueue_repaired":
			// Prior attempt had already written stream/delayed membership; meta & bytes are now repaired.
			return nil
		case "orphan_payload_deleted":
			// Prior attempt failed before XADD/ZADD (uncommitted); orphan payload cleaned -> commit once now.
			res, err = runEnqueue()
			if err != nil {
				return fmt.Errorf("redis enqueue retry after orphan cleanup failed: %w", err)
			}
		default:
			if ex, exErr := b.client.HExists(ctx, b.keys.meta, msg.ID).Result(); exErr == nil && ex {
				return ErrDuplicateID
			}
			res, err = runEnqueue()
			if err != nil {
				return fmt.Errorf("redis enqueue retry failed: %w", err)
			}
		}
	}

	switch res {
	case 1:
		return nil
	case 0:
		return ErrBufferFull
	case -1:
		return ErrDuplicateID
	case -2:
		return ErrDuplicateID
	default:
		return fmt.Errorf("unexpected redis enqueue script result: %d", res)
	}
}

// recoverPartialEnqueue resolves a single ambiguous msgID where {tag}:payloads exists without {tag}:meta.
func (b *RedisBuffer) recoverPartialEnqueue(ctx context.Context, msgID string, _ bool) (string, error) {
	var hintSid, hintDid string
	// Fast O(1) check: if delayed ZSET already holds msgID, no stream/DLQ scan is needed.
	if _, zErr := b.client.ZScore(ctx, b.keys.delayed, msgID).Result(); zErr != nil {
		// Scan lightweight {tag}:stream refs to locate any live entry already added for msgID.
		start := "-"
		for {
			xMsgs, err := b.client.XRangeN(ctx, b.keys.stream, start, "+", 256).Result()
			if err != nil {
				return "", err
			}
			if len(xMsgs) == 0 {
				break
			}
			for _, xm := range xMsgs {
				if id, _ := xm.Values["id"].(string); id == msgID {
					hintSid = xm.ID
					break
				}
			}
			if hintSid != "" || len(xMsgs) < 256 {
				break
			}
			start = "(" + xMsgs[len(xMsgs)-1].ID
		}
		// Check DLQ only if neither delayed nor stream holds msgID (defensive completeness).
		if hintSid == "" {
			start = "-"
			for {
				xMsgs, err := b.client.XRangeN(ctx, b.keys.dlq, start, "+", 256).Result()
				if err != nil {
					return "", err
				}
				if len(xMsgs) == 0 {
					break
				}
				for _, xm := range xMsgs {
					if id, _ := xm.Values["id"].(string); id == msgID {
						hintDid = xm.ID
						break
					}
				}
				if hintDid != "" || len(xMsgs) < 256 {
					break
				}
				start = "(" + xMsgs[len(xMsgs)-1].ID
			}
		}
	}

	minOrphanAgeMs := (2 * b.claimMinIdle).Milliseconds()
	nowMs := time.Now().UTC().UnixMilli()
	action, err := reconcileEntryScript.Run(ctx, b.client,
		[]string{b.keys.stream, b.keys.delayed, b.keys.dlq, b.keys.payloads, b.keys.meta, b.keys.bytes},
		b.group, msgID, minOrphanAgeMs, nowMs, hintSid, hintDid,
	).Text()
	if err != nil {
		return "", err
	}
	if action != "" && action != "ok" {
		metrics.RedisReconciledTotal.WithLabelValues(action).Inc()
		log.Printf("[WARN] Redis enqueue retry recovered msg_id=%s action=%s", msgID, action)
	}
	if action != "" && action != "ok" &&
		action != "orphan_payload_deleted" &&
		action != "orphan_stream_deleted" &&
		action != "orphan_delayed_deleted" &&
		action != "orphan_dlq_deleted" {
		if repaired, bErr := b.reconcileBytes(ctx, true); bErr != nil {
			metrics.RedisReconcileErrorsTotal.Inc()
			return action, bErr
		} else if repaired {
			metrics.RedisReconciledTotal.WithLabelValues("bytes_reconciled").Inc()
		}
	}
	return action, nil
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
			if errors.Is(hydrateErr, errCorruptStreamEntry) {
				// Corrupt/missing payload was handled; move on to next entry.
				continue
			}
			return nil, hydrateErr
		}
		return msg, nil
	}
}

// repairPartialStreamMeta atomically reconstructs missing metadata for a live stream entry
// whose payload exists (partial ready enqueue reaching consumer Dequeue/XAUTOCLAIM before
// producer retry or periodic Reconcile). reconcileEntryScript atomically invalidates any active
// tainted byte sweep generation so no double-count can be committed, and reconcileBytes(ctx, true)
// immediately restores exact ground-truth byte counters before returning the message to the caller.
func (b *RedisBuffer) repairPartialStreamMeta(ctx context.Context, streamID, msgID string) (string, error) {
	action, recErr := reconcileEntryScript.Run(ctx, b.client,
		[]string{b.keys.stream, b.keys.delayed, b.keys.dlq, b.keys.payloads, b.keys.meta, b.keys.bytes},
		b.group, msgID, (2 * b.claimMinIdle).Milliseconds(), time.Now().UTC().UnixMilli(), streamID, "",
	).Text()
	if recErr != nil {
		metrics.RedisReconcileErrorsTotal.Inc()
		return "", fmt.Errorf("reconcile partial ready enqueue for %s: %w", msgID, recErr)
	}
	if action != "" && action != "ok" {
		metrics.RedisReconciledTotal.WithLabelValues(action).Inc()
		log.Printf("[WARN] Redis consumer recovered partial ready enqueue msg_id=%s stream_id=%s action=%s", msgID, streamID, action)
	}
	if action != "" && action != "ok" &&
		action != "orphan_payload_deleted" &&
		action != "orphan_stream_deleted" &&
		action != "orphan_delayed_deleted" &&
		action != "orphan_dlq_deleted" {
		if repaired, bErr := b.reconcileBytes(ctx, true); bErr != nil {
			metrics.RedisReconcileErrorsTotal.Inc()
			return "", fmt.Errorf("reconcile bytes after consumer partial enqueue recovery for %s: %w", msgID, bErr)
		} else if repaired {
			metrics.RedisReconciledTotal.WithLabelValues("bytes_reconciled").Inc()
		}
	}
	if action == "partial_enqueue_repaired" || action == "ok" || action == "bucket_repaired" || action == "pointer_repaired" {
		return b.client.HGet(ctx, b.keys.meta, msgID).Result()
	}
	return "", redis.Nil
}

func (b *RedisBuffer) hydrateDequeuedEntry(ctx context.Context, xMsg redis.XMessage) (*Message, error) {
	msgID, _ := xMsg.Values["id"].(string)
	if msgID == "" {
		b.handleCorruptStreamEntry(ctx, xMsg.ID, "", "missing id field in stream entry")
		return nil, fmt.Errorf("%w: missing id in stream entry %s", errCorruptStreamEntry, xMsg.ID)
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
	if pErr == nil && payloadStr != "" && (errors.Is(mErr, redis.Nil) || metaStr == "") {
		repairedMeta, repErr := b.repairPartialStreamMeta(ctx, xMsg.ID, msgID)
		if repErr != nil && !errors.Is(repErr, redis.Nil) {
			b.removeLease(xMsg.ID, msgID)
			return nil, repErr
		}
		metaStr, mErr = repairedMeta, repErr
	}
	if pErr != nil || mErr != nil || payloadStr == "" || metaStr == "" {
		b.removeLease(xMsg.ID, msgID)
		b.handleCorruptStreamEntry(ctx, xMsg.ID, msgID, "missing payload or metadata hash entry")
		return nil, fmt.Errorf("%w: missing payload/meta for stream id %s (msg %s)", errCorruptStreamEntry, xMsg.ID, msgID)
	}

	var content redisContentPayload
	if err := json.Unmarshal([]byte(payloadStr), &content); err != nil {
		b.removeLease(xMsg.ID, msgID)
		b.handleCorruptStreamEntry(ctx, xMsg.ID, msgID, fmt.Sprintf("invalid content json: %v", err))
		return nil, fmt.Errorf("%w: %v", errCorruptStreamEntry, err)
	}
	var meta redisMessageMeta
	if err := json.Unmarshal([]byte(metaStr), &meta); err != nil {
		b.removeLease(xMsg.ID, msgID)
		b.handleCorruptStreamEntry(ctx, xMsg.ID, msgID, fmt.Sprintf("invalid meta json: %v", err))
		return nil, fmt.Errorf("%w: %v", errCorruptStreamEntry, err)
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
			// Ambiguous or transient failure: IMMEDIATELY stop ACTIVE_IN_FLIGHT lease heartbeat
			// and transition to bounded idempotent Ack retry (leasePendingAck) so the message
			// completes cleanly if Redis recovers quickly, or ages out for peer recovery under
			// prolonged partition without ever staying permanently leased.
			b.markLeasePending(lease.streamID, leasePendingAck, lease.attempts, "", "", 0)
			metrics.RedisAckNackErrorsTotal.WithLabelValues("ack").Inc()
			log.Printf("[WARN] Redis Ack failed for id=%s stream_id=%s; stopped lease heartbeat and queued bounded Ack retry: %v",
				lease.msgID, lease.streamID, err)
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
			// Stop ACTIVE_IN_FLIGHT lease heartbeat immediately so peer XAUTOCLAIM recovery
			// is never blocked under partition, while allowing bounded local DLQ retry on quick reconnect.
			b.markLeasePending(lease.streamID, leasePendingNackDLQ, nextAttempts, errText, reason, 0)
			metrics.RedisAckNackErrorsTotal.WithLabelValues("nack_dlq").Inc()
			log.Printf("[WARN] Redis Nack DLQ failed for id=%s stream_id=%s; stopped lease heartbeat for recovery/retry: %v",
				lease.msgID, lease.streamID, err)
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
		// Stop ACTIVE_IN_FLIGHT lease heartbeat immediately so another consumer can reclaim
		// via XAUTOCLAIM after ClaimMinIdle if this consumer remains partitioned from Redis.
		b.markLeasePending(lease.streamID, leasePendingNackRetry, nextAttempts, errText, "", nextRetryMs)
		metrics.RedisAckNackErrorsTotal.WithLabelValues("nack_retry").Inc()
		log.Printf("[WARN] Redis Nack retry failed for id=%s stream_id=%s; stopped lease heartbeat for recovery/retry: %v",
			lease.msgID, lease.streamID, err)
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
		// Best-effort flush of any pending idempotent Acks before checking authoritative Redis PEL.
		checkCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		b.flushPendingAcks(checkCtx)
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

// Reconcile discovers live membership across {tag}:stream, {tag}:dlq, {tag}:delayed, {tag}:meta,
// and {tag}:payloads via paginated non-blocking scans (never reading multi-MB payload bodies),
// then invokes reconcileEntryScript atomically per candidate message to repair partial DLQ,
// replay, retry, promote, enqueue, pointer, and byte-bucket discrepancies without racing
// concurrent producers or workers.
func (b *RedisBuffer) Reconcile(ctx context.Context) (map[string]int, error) {
	return b.reconcileWithHooks(ctx, nil)
}

// parseNonNegCoordinationField strictly parses an optional non-negative base-10 integer
// coordination field returned from Redis HMGET. Nil (absent field) maps to 0; empty strings,
// whitespace, signs, floats, negative values, or non-numeric strings fail closed with an error.
func parseNonNegCoordinationField(field string, raw any) (int64, error) {
	if raw == nil {
		return 0, nil
	}
	var s string
	switch v := raw.(type) {
	case string:
		s = v
	case []byte:
		s = string(v)
	default:
		return 0, fmt.Errorf("corrupt coordination field %s: unexpected type %T (%v)", field, raw, raw)
	}
	if s == "" {
		return 0, fmt.Errorf("corrupt coordination field %s: empty value", field)
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return 0, fmt.Errorf("corrupt coordination field %s: invalid non-negative integer %q", field, s)
		}
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil || n < 0 || n > maxSafeCoordInt {
		return 0, fmt.Errorf("corrupt coordination field %s: out-of-range value %q (max %d)", field, s, maxSafeCoordInt)
	}
	return n, nil
}

func (b *RedisBuffer) readDeletionDirtyState(ctx context.Context) (dirty int64, epoch int64, err error) {
	vals, err := b.client.HMGet(ctx, b.keys.bytes, "recon_del_dirty", "recon_del_clear_epoch").Result()
	if err != nil {
		return 0, 0, err
	}
	if len(vals) < 2 {
		return 0, 0, fmt.Errorf("incomplete HMGET reply for deletion dirty state: got %d values", len(vals))
	}
	dirty, err = parseNonNegCoordinationField("recon_del_dirty", vals[0])
	if err != nil {
		return 0, 0, err
	}
	epoch, err = parseNonNegCoordinationField("recon_del_clear_epoch", vals[1])
	if err != nil {
		return 0, 0, err
	}
	return dirty, epoch, nil
}

func (b *RedisBuffer) reconcileWithHooks(ctx context.Context, onEntry func(msgID, action string)) (map[string]int, error) {
	// Snapshot (recon_del_dirty, recon_del_clear_epoch) BEFORE entry discovery/cleanup so Step 7
	// atomically detects ANY partial deletion that begins during the pre-sweep entry-discovery phase
	// (when recon_in_progress == '0') as well as any ABA clear/re-dirty cycle.
	dirtyBefore, epochBefore, snapErr := b.readDeletionDirtyState(ctx)
	if snapErr != nil {
		return make(map[string]int), fmt.Errorf("reconcile read deletion dirty state %s: %w", b.keys.bytes, snapErr)
	}

	counts, err := b.reconcileEntriesOnlyWithHook(ctx, onEntry)
	if err != nil {
		return counts, err
	}

	// 7. Bounded O(64) generation-tagged byte reconciliation with concurrent write barrier.
	bytesRepaired, bErr := b.reconcileBytesWithCleanedState(ctx, true, dirtyBefore, epochBefore, nil, nil)
	if bErr != nil {
		return counts, fmt.Errorf("reconcile bytes %s: %w", b.keys.bytes, bErr)
	}
	if bytesRepaired {
		counts["bytes_reconciled"]++
		metrics.RedisReconciledTotal.WithLabelValues("bytes_reconciled").Inc()
		log.Printf("[WARN] Redis reconciler repaired aggregate byte counters for %s", b.keys.bytes)
	}
	return counts, nil
}

// reconcileEntriesOnly runs full paginated discovery across {tag}:stream, {tag}:dlq,
// {tag}:delayed, {tag}:meta, and {tag}:payloads and invokes reconcileEntryScript on every
// candidate message so orphan deletion tombstones and partial transitions are resolved.
func (b *RedisBuffer) reconcileEntriesOnly(ctx context.Context) (map[string]int, error) {
	return b.reconcileEntriesOnlyWithHook(ctx, nil)
}

func (b *RedisBuffer) reconcileEntriesOnlyWithHook(ctx context.Context, onEntry func(msgID, action string)) (map[string]int, error) {
	counts := make(map[string]int)
	minOrphanAgeMs := (2 * b.claimMinIdle).Milliseconds()
	nowMs := time.Now().UTC().UnixMilli()

	streamHints := make(map[string][]string)
	dlqHints := make(map[string][]string)
	candidates := make(map[string]struct{})
	var noIDStreamEntries []string
	var noIDDLQEntries []string

	// 1. Discover live {tag}:stream entries (lightweight ~40B {id} refs only).
	start := "-"
	for {
		xMsgs, err := b.client.XRangeN(ctx, b.keys.stream, start, "+", 256).Result()
		if err != nil {
			return counts, fmt.Errorf("reconcile scan stream %s: %w", b.keys.stream, err)
		}
		if len(xMsgs) == 0 {
			break
		}
		for _, xm := range xMsgs {
			msgID, _ := xm.Values["id"].(string)
			if msgID == "" {
				noIDStreamEntries = append(noIDStreamEntries, xm.ID)
				continue
			}
			streamHints[msgID] = append(streamHints[msgID], xm.ID)
			candidates[msgID] = struct{}{}
		}
		if len(xMsgs) < 256 {
			break
		}
		start = "(" + xMsgs[len(xMsgs)-1].ID
	}

	// 2. Discover live {tag}:dlq entries (lightweight ~120B refs only).
	start = "-"
	for {
		xMsgs, err := b.client.XRangeN(ctx, b.keys.dlq, start, "+", 256).Result()
		if err != nil {
			return counts, fmt.Errorf("reconcile scan dlq %s: %w", b.keys.dlq, err)
		}
		if len(xMsgs) == 0 {
			break
		}
		for _, xm := range xMsgs {
			msgID, _ := xm.Values["id"].(string)
			if msgID == "" {
				noIDDLQEntries = append(noIDDLQEntries, xm.ID)
				continue
			}
			dlqHints[msgID] = append(dlqHints[msgID], xm.ID)
			candidates[msgID] = struct{}{}
		}
		if len(xMsgs) < 256 {
			break
		}
		start = "(" + xMsgs[len(xMsgs)-1].ID
	}

	// 3. Discover {tag}:delayed members via ZSCAN.
	var zCursor uint64
	for {
		members, nextCursor, err := b.client.ZScan(ctx, b.keys.delayed, zCursor, "*", 256).Result()
		if err != nil {
			return counts, fmt.Errorf("reconcile scan delayed %s: %w", b.keys.delayed, err)
		}
		for i := 0; i < len(members); i += 2 {
			candidates[members[i]] = struct{}{}
		}
		zCursor = nextCursor
		if zCursor == 0 {
			break
		}
	}

	// 4. Discover {tag}:meta entries via HSCAN.
	var hCursor uint64
	for {
		pairs, nextCursor, err := b.client.HScan(ctx, b.keys.meta, hCursor, "*", 64).Result()
		if err != nil {
			return counts, fmt.Errorf("reconcile scan meta %s: %w", b.keys.meta, err)
		}
		for i := 0; i < len(pairs); i += 2 {
			candidates[pairs[i]] = struct{}{}
		}
		hCursor = nextCursor
		if hCursor == 0 {
			break
		}
	}

	// 5. Discover {tag}:payloads field names via HKEYS (never transfers multi-MB payload bodies
	//    and compatible with Redis 7.0/7.2 where HSCAN NOVALUES is unavailable).
	payloadIDs, err := b.client.HKeys(ctx, b.keys.payloads).Result()
	if err != nil {
		return counts, fmt.Errorf("reconcile scan payloads %s: %w", b.keys.payloads, err)
	}
	for _, msgID := range payloadIDs {
		candidates[msgID] = struct{}{}
	}

	// Clean up malformed stream/DLQ entries missing an "id" field.
	for _, sid := range noIDStreamEntries {
		_ = b.client.XAck(ctx, b.keys.stream, b.group, sid).Err()
		if dErr := b.client.XDel(ctx, b.keys.stream, sid).Err(); dErr != nil {
			return counts, fmt.Errorf("reconcile delete malformed stream entry %s: %w", sid, dErr)
		}
		counts["orphan_stream_deleted"]++
		metrics.RedisReconciledTotal.WithLabelValues("orphan_stream_deleted").Inc()
		log.Printf("[WARN] Redis reconciler removed malformed stream entry without id: stream_id=%s", sid)
	}
	for _, did := range noIDDLQEntries {
		if dErr := b.client.XDel(ctx, b.keys.dlq, did).Err(); dErr != nil {
			return counts, fmt.Errorf("reconcile delete malformed dlq entry %s: %w", did, dErr)
		}
		counts["orphan_dlq_deleted"]++
		metrics.RedisReconciledTotal.WithLabelValues("orphan_dlq_deleted").Inc()
		log.Printf("[WARN] Redis reconciler removed malformed DLQ entry without id: dlq_id=%s", did)
	}

	// 6. Atomically verify and repair each candidate message in Redis.
	for msgID := range candidates {
		sHints := streamHints[msgID]
		dHints := dlqHints[msgID]
		passes := 1
		if len(sHints) > passes {
			passes = len(sHints)
		}
		if len(dHints) > passes {
			passes = len(dHints)
		}
		for i := 0; i < passes; i++ {
			sHint := ""
			if i < len(sHints) {
				sHint = sHints[i]
			}
			dHint := ""
			if i < len(dHints) {
				dHint = dHints[i]
			}
			action, rErr := reconcileEntryScript.Run(ctx, b.client,
				[]string{b.keys.stream, b.keys.delayed, b.keys.dlq, b.keys.payloads, b.keys.meta, b.keys.bytes},
				b.group, msgID, minOrphanAgeMs, nowMs, sHint, dHint,
			).Text()
			if rErr != nil {
				return counts, fmt.Errorf("reconcile entry %s: %w", msgID, rErr)
			}
			if action != "" && action != "ok" {
				counts[action]++
				metrics.RedisReconciledTotal.WithLabelValues(action).Inc()
				log.Printf("[WARN] Redis reconciler repaired msg_id=%s action=%s", msgID, action)
			}
			if onEntry != nil {
				onEntry(msgID, action)
			}
		}
	}

	return counts, nil
}

const redisReconcileBytesChunkSize = 64

// splitHScanIDBatches extracts field names (message IDs) from a Redis HSCAN reply and splits
// them into batches of at most maxBatchSize IDs. Redis treats HSCAN COUNT strictly as a hint
// (and returns all elements at once for listpack-encoded hashes), so this Go-side splitter
// enforces the hard O(64) per-Lua-call bound independently of Redis page sizes.
func splitHScanIDBatches(pairs []string, maxBatchSize int) [][]string {
	if maxBatchSize <= 0 {
		maxBatchSize = redisReconcileBytesChunkSize
	}
	totalIDs := len(pairs) / 2
	if totalIDs == 0 {
		return nil
	}
	batches := make([][]string, 0, (totalIDs+maxBatchSize-1)/maxBatchSize)
	for start := 0; start < totalIDs; start += maxBatchSize {
		end := start + maxBatchSize
		if end > totalIDs {
			end = totalIDs
		}
		batch := make([]string, 0, end-start)
		for idx := start; idx < end; idx++ {
			batch = append(batch, pairs[idx*2])
		}
		batches = append(batches, batch)
	}
	return batches
}

// reconcileBytes performs a bounded O(64) generation-tagged sweep across {tag}:meta
// coordinated across multiple independent RedisBuffer instances via shared lease ownership
// fencing and the write barrier in all mutating Lua scripts.
//
// When waitForConvergence is true, if another healthy peer instance is actively running a
// valid sweep, this call does NOT supersede it; it waits cleanly until the healthy sweep
// commits exact ground-truth bytes (or takes over if the sweep is invalidated/aborted/expired).
func (b *RedisBuffer) reconcileBytes(ctx context.Context, waitForConvergence bool) (bool, error) {
	return b.reconcileBytesWithHooks(ctx, waitForConvergence, nil, nil)
}

// reconcileBytesWithHooks runs the chunked generation-tagged byte sweep with optional scan and
// per-chunk observation hooks used by adversarial tests and benchmarks while exercising the exact
// production batch-splitting, ownership fencing, and Lua execution code path.
func (b *RedisBuffer) reconcileBytesWithHooks(
	ctx context.Context,
	waitForConvergence bool,
	scanFn func(ctx context.Context, cursor uint64, count int64) ([]string, uint64, error),
	onChunk func(batchLen int, dur time.Duration),
) (bool, error) {
	return b.reconcileBytesWithCleanedState(ctx, waitForConvergence, -1, -1, scanFn, onChunk)
}

func (b *RedisBuffer) reconcileBytesWithCleanedState(
	ctx context.Context,
	waitForConvergence bool,
	initialCleanedDirty int64,
	initialCleanedEpoch int64,
	scanFn func(ctx context.Context, cursor uint64, count int64) ([]string, uint64, error),
	onChunk func(batchLen int, dur time.Duration),
) (bool, error) {
	b.reconcileBytesMu.Lock()
	defer b.reconcileBytesMu.Unlock()

	if scanFn == nil {
		scanFn = func(ctx context.Context, cursor uint64, count int64) ([]string, uint64, error) {
			return b.client.HScan(ctx, b.keys.meta, cursor, "*", count).Result()
		}
	}

	leaseTTL := b.reconLeaseTTL
	if leaseTTL <= 0 {
		leaseTTL = defaultRedisReconLeaseTTL
	}
	leaseTTLMs := leaseTTL.Milliseconds()
	if leaseTTLMs < 100 {
		leaseTTLMs = 100
	}

	cleanedDirty := initialCleanedDirty
	cleanedEpoch := initialCleanedEpoch

	for {
		if err := ctx.Err(); err != nil {
			return false, err
		}

		startRes, err := reconcileBytesScript.Run(ctx, b.client,
			[]string{b.keys.meta, b.keys.bytes},
			"start", b.consumerName, leaseTTLMs, cleanedDirty, cleanedEpoch,
		).Int64Slice()
		if err != nil {
			return false, err
		}
		if len(startRes) < 4 {
			return false, fmt.Errorf("unexpected reconcileBytesScript start reply: %v", startRes)
		}

		status := startRes[0]
		gen := startRes[1]
		aux1 := startRes[2]
		aux2 := startRes[3]

		if status == -2 {
			// Unresolved deletion failure (recon_del_dirty == aux1 > 0, recon_del_clear_epoch == aux2):
			// a byte sweep MUST NOT clear recon_del_dirty or commit before a full entry-discovery &
			// tombstone-cleanup pass resolves every tombstone present at (aux1, aux2).
			if !waitForConvergence {
				return false, nil
			}
			// Re-snapshot immediately before starting reconcileEntriesOnly so our CAS covers the exact
			// state observed at the start of the cleanup pass.
			dirtySnap, epochSnap, sErr := b.readDeletionDirtyState(ctx)
			if sErr != nil {
				return false, fmt.Errorf("snapshot deletion dirty state before escalated cleanup: %w", sErr)
			}
			if dirtySnap == 0 {
				// Another peer already cleaned and cleared it cleanly while we entered escalation.
				cleanedDirty, cleanedEpoch = -1, -1
				continue
			}
			if _, eErr := b.reconcileEntriesOnly(ctx); eErr != nil {
				return false, fmt.Errorf("escalated tombstone cleanup before byte sweep: %w", eErr)
			}
			cleanedDirty, cleanedEpoch = dirtySnap, epochSnap
			_ = aux1
			_ = aux2
			continue
		}

		if status == 0 {
			// A healthy peer instance owns active generation `gen`. NEVER supersede it!
			if !waitForConvergence {
				return false, nil
			}
			converged, waitErr := b.waitForPeerReconcile(ctx, gen, time.Duration(aux1)*time.Millisecond, leaseTTL)
			if waitErr != nil {
				return false, waitErr
			}
			if converged {
				return false, nil
			}
			// Peer sweep was genuinely invalidated, aborted, dirty, or its lease expired -> loop cleanly.
			continue
		}

		// Successfully acquired clean generation `gen` (recon_del_dirty is now 0).
		// Reset cleaned CAS state so any brand-new deletion failure during this sweep requires fresh cleanup.
		cleanedDirty, cleanedEpoch = -1, -1

		abortOwn := func() {
			abortCtx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			_, _ = reconcileBytesScript.Run(abortCtx, b.client,
				[]string{b.keys.meta, b.keys.bytes},
				"abort", gen, b.consumerName,
			).Int64()
		}

		invalidated := false
		var cursor uint64
		for {
			if err := ctx.Err(); err != nil {
				abortOwn()
				return false, err
			}
			pairs, nextCursor, err := scanFn(ctx, cursor, redisReconcileBytesChunkSize)
			if err != nil {
				abortOwn()
				return false, err
			}
			for _, batch := range splitHScanIDBatches(pairs, redisReconcileBytesChunkSize) {
				if err := ctx.Err(); err != nil {
					abortOwn()
					return false, err
				}
				args := make([]any, 0, 3+len(batch))
				args = append(args, "chunk", gen, b.consumerName)
				for _, id := range batch {
					args = append(args, id)
				}
				c0 := time.Now()
				swept, cErr := reconcileBytesScript.Run(ctx, b.client,
					[]string{b.keys.meta, b.keys.bytes},
					args...,
				).Int64()
				if onChunk != nil {
					onChunk(len(batch), time.Since(c0))
				}
				if cErr != nil {
					abortOwn()
					return false, cErr
				}
				if swept < 0 {
					// Fenced (-1) or deletion-dirty (-2): break and re-enter start (which escalates on -2).
					invalidated = true
					break
				}
			}
			if invalidated {
				break
			}
			cursor = nextCursor
			if cursor == 0 {
				break
			}
		}
		if invalidated {
			if !waitForConvergence {
				return false, nil
			}
			continue
		}

		repaired, err := reconcileBytesScript.Run(ctx, b.client,
			[]string{b.keys.meta, b.keys.bytes},
			"finish", gen, b.consumerName,
		).Int64()
		if err != nil {
			abortOwn()
			return false, err
		}
		if repaired < 0 {
			if !waitForConvergence {
				return false, nil
			}
			continue
		}
		return repaired == 1, nil
	}
}

// waitForPeerReconcile waits cooperatively for an active healthy peer sweep (>= targetGen)
// to commit exact ground-truth bytes. Returns (true, nil) when a clean sweep >= targetGen
// finishes; returns (false, nil) if the active sweep was invalidated, aborted, or its owner
// stopped refreshing recon_heartbeat_ms past leaseTTL so the caller can re-enter start cleanly.
func (b *RedisBuffer) waitForPeerReconcile(ctx context.Context, targetGen int64, initialRem, leaseTTL time.Duration) (bool, error) {
	pollInterval := 20 * time.Millisecond
	if quarter := leaseTTL / 4; quarter > 0 && quarter < pollInterval {
		pollInterval = quarter
	}
	if pollInterval < 5*time.Millisecond {
		pollInterval = 5 * time.Millisecond
	}

	staleDeadline := time.Now().Add(initialRem + 10*time.Millisecond)
	var lastSeenHB string
	haveHB := false

	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()

	for {
		vals, err := b.client.HMGet(ctx, b.keys.bytes,
			"recon_in_progress", "recon_gen", "recon_completed_gen", "recon_heartbeat_ms", "recon_del_dirty", "recon_del_clear_epoch",
		).Result()
		if err != nil {
			return false, err
		}
		if len(vals) < 6 {
			return false, fmt.Errorf("incomplete HMGET reply waiting for peer reconcile: got %d values", len(vals))
		}

		strAt := func(i int) string {
			if vals[i] == nil {
				return ""
			}
			if s, ok := vals[i].(string); ok {
				return s
			}
			return fmt.Sprint(vals[i])
		}

		inProg := strAt(0)
		if vals[0] != nil && inProg != "0" && inProg != "1" {
			return false, fmt.Errorf("corrupt coordination field recon_in_progress: invalid value %q", inProg)
		}
		curGen, err := parseNonNegCoordinationField("recon_gen", vals[1])
		if err != nil {
			return false, err
		}
		completedGen, err := parseNonNegCoordinationField("recon_completed_gen", vals[2])
		if err != nil {
			return false, err
		}
		hb := strAt(3)
		delDirty, err := parseNonNegCoordinationField("recon_del_dirty", vals[4])
		if err != nil {
			return false, err
		}
		if _, err := parseNonNegCoordinationField("recon_del_clear_epoch", vals[5]); err != nil {
			return false, err
		}

		if completedGen >= targetGen {
			return true, nil
		}
		if inProg != "1" || delDirty > 0 {
			// Sweep aborted, invalidated by reconcileEntryScript, or tainted by a partial deletion failure.
			return false, nil
		}
		if curGen > targetGen {
			targetGen = curGen
			staleDeadline = time.Now().Add(leaseTTL + 10*time.Millisecond)
			lastSeenHB = hb
			haveHB = true
		} else if !haveHB {
			lastSeenHB = hb
			haveHB = true
		} else if hb != lastSeenHB {
			lastSeenHB = hb
			staleDeadline = time.Now().Add(leaseTTL + 10*time.Millisecond)
		}

		if time.Now().After(staleDeadline) {
			// Owner heartbeat has stalled past leaseTTL; return so caller re-probes start authoritatively.
			return false, nil
		}

		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-ticker.C:
		}
	}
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
			b.runParkedAndPendingReattempts()

		case <-claimTicker.C:
			// Renew active leases BEFORE running XAUTOCLAIM so a local GC pause can never cause
			// this consumer to self-claim its own active entry and increment Redis delivery_count.
			b.runLeaseHeartbeats()
			// Complete any pending local Ack/Nack transitions before scanning PEL for claims.
			b.runParkedAndPendingReattempts()
			claimCursor = b.runAutoClaimCycle(claimCursor)

		case <-reconcileTicker.C:
			ctx, cancel := context.WithTimeout(b.bgCtx, 30*time.Second)
			if _, err := b.Reconcile(ctx); err != nil && b.bgCtx.Err() == nil {
				metrics.RedisReconcileErrorsTotal.Inc()
				log.Printf("[ERROR] Periodic Redis reconciliation failed: %v", err)
			}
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
// PARKED_* and PENDING_* (failed Ack/Nack) entries are explicitly excluded so they remain
// eligible for peer XAUTOCLAIM takeover if their owner crashes or stays partitioned.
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

// runParkedAndPendingReattempts retries capacity-parked entries AND bounded failed Ack/Nack
// transitions on a dedicated cadence without heartbeating their PEL leases.
func (b *RedisBuffer) runParkedAndPendingReattempts() {
	entries := b.snapshotNonActiveLeases()
	if len(entries) == 0 {
		return
	}

	ctx, cancel := context.WithTimeout(b.bgCtx, 5*time.Second)
	defer cancel()
	now := time.Now().UTC()
	nowMs := now.UnixMilli()
	maxPendingAge := 2 * b.claimMinIdle
	if maxPendingAge < 2*time.Second {
		maxPendingAge = 2 * time.Second
	}

	for _, lease := range entries {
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

		case leasePendingAck:
			res, err := ackStreamScript.Run(ctx, b.client,
				[]string{b.keys.stream, b.keys.payloads, b.keys.meta, b.keys.bytes},
				b.group, lease.streamID, b.consumerName, lease.msgID,
			).Int64()
			if err != nil {
				if !lease.pendingSince.IsZero() && now.Sub(lease.pendingSince) >= maxPendingAge {
					b.removeLease(lease.streamID, lease.msgID)
					metrics.RedisReclaimedTotal.WithLabelValues("pending_lease_expired").Inc()
				}
				continue
			}
			b.removeLease(lease.streamID, lease.msgID)
			if res == 1 || res == 0 {
				metrics.RedisReclaimedTotal.WithLabelValues("pending_ack_completed").Inc()
			}

		case leasePendingNackRetry:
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
				if !lease.pendingSince.IsZero() && now.Sub(lease.pendingSince) >= maxPendingAge {
					b.removeLease(lease.streamID, lease.msgID)
					metrics.RedisReclaimedTotal.WithLabelValues("pending_lease_expired").Inc()
				}
				continue
			}
			switch res {
			case 1:
				b.removeLease(lease.streamID, lease.msgID)
				metrics.RedisReclaimedTotal.WithLabelValues("pending_nack_completed").Inc()
			case -1:
				b.removeLease(lease.streamID, lease.msgID)
			case -2:
				b.parkLease(lease.streamID, leaseParkedRetryFull, lease.parkedAttempts, lease.parkedLastErr, "", nextRetryMs)
			}

		case leasePendingNackDLQ:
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
				if !lease.pendingSince.IsZero() && now.Sub(lease.pendingSince) >= maxPendingAge {
					b.removeLease(lease.streamID, lease.msgID)
					metrics.RedisReclaimedTotal.WithLabelValues("pending_lease_expired").Inc()
				}
				continue
			}
			switch res {
			case 1:
				b.removeLease(lease.streamID, lease.msgID)
				metrics.DeadLetteredTotal.WithLabelValues(reason).Inc()
				metrics.RedisReclaimedTotal.WithLabelValues("pending_nack_completed").Inc()
			case -1:
				b.removeLease(lease.streamID, lease.msgID)
			case -3:
				b.parkLease(lease.streamID, leaseParkedDLQFull, lease.parkedAttempts, lease.parkedLastErr, reason, 0)
				metrics.RedisDLQFullTotal.Inc()
			}
		}
	}
}

// flushPendingAcks makes one best-effort pass to complete idempotent pending Acks during Close().
func (b *RedisBuffer) flushPendingAcks(ctx context.Context) {
	for _, lease := range b.snapshotNonActiveLeases() {
		if lease.state != leasePendingAck {
			continue
		}
		res, err := ackStreamScript.Run(ctx, b.client,
			[]string{b.keys.stream, b.keys.payloads, b.keys.meta, b.keys.bytes},
			b.group, lease.streamID, b.consumerName, lease.msgID,
		).Int64()
		if err == nil {
			b.removeLease(lease.streamID, lease.msgID)
			if res == 1 || res == 0 {
				metrics.RedisReclaimedTotal.WithLabelValues("pending_ack_completed").Inc()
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
		// Inspect local lease state so we never duplicate an active worker or redeliver
		// a message this consumer already delivered and queued for pending Ack.
		if cur := b.lookupLease(xMsg.ID); cur != nil {
			switch cur.state {
			case leaseActiveInFlight:
				continue
			case leasePendingAck:
				res, aErr := ackStreamScript.Run(ctx, b.client,
					[]string{b.keys.stream, b.keys.payloads, b.keys.meta, b.keys.bytes},
					b.group, cur.streamID, b.consumerName, cur.msgID,
				).Int64()
				if aErr == nil {
					b.removeLease(cur.streamID, cur.msgID)
					if res == 1 || res == 0 {
						metrics.RedisReclaimedTotal.WithLabelValues("pending_ack_completed").Inc()
					}
				}
				continue
			case leasePendingNackRetry, leasePendingNackDLQ:
				b.runParkedAndPendingReattempts()
				continue
			}
		}
		msgID, _ := xMsg.Values["id"].(string)
		if msgID == "" {
			b.handleCorruptStreamEntry(ctx, xMsg.ID, "", "missing id field in claimed stream entry")
			continue
		}

		// Inspect metadata first so capacity-parked entries bypass MaxDeliveries poison-pill DLQ.
		// If a partial ready enqueue reached XAUTOCLAIM with payload intact but missing meta,
		// recover metadata + exact bytes atomically instead of discarding a valid message.
		rawMeta, mErr := b.client.HGet(ctx, b.keys.meta, msgID).Result()
		if errors.Is(mErr, redis.Nil) || (mErr == nil && rawMeta == "") {
			if hasPayload, pErr := b.client.HExists(ctx, b.keys.payloads, msgID).Result(); pErr == nil && hasPayload {
				rawMeta, mErr = b.repairPartialStreamMeta(ctx, xMsg.ID, msgID)
			}
		}
		if mErr != nil {
			if errors.Is(mErr, redis.Nil) {
				b.handleCorruptStreamEntry(ctx, xMsg.ID, msgID, "missing metadata for claimed entry")
			}
			continue
		}
		if rawMeta == "" {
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

// ── Local Lease State Machine Helpers ─────────────────────────────────────────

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
		l.pendingSince = time.Time{}
	}
	b.updateParkedMetricsLocked()
	b.leasesMu.Unlock()
}

func (b *RedisBuffer) markLeasePending(streamID string, st leaseState, attempts int, lastErr, dlqReason string, nextMs int64) {
	b.leasesMu.Lock()
	if l, ok := b.leases[streamID]; ok {
		l.state = st
		l.parkedAttempts = attempts
		l.parkedLastErr = lastErr
		l.parkedDLQReason = dlqReason
		l.parkedNextMs = nextMs
		if l.pendingSince.IsZero() {
			l.pendingSince = time.Now().UTC()
		}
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

func (b *RedisBuffer) snapshotNonActiveLeases() []*localLease {
	b.leasesMu.Lock()
	defer b.leasesMu.Unlock()
	var out []*localLease
	for _, l := range b.leases {
		if l.state != leaseActiveInFlight {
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
