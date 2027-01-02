package metrics

import (
	"sync"
	"sync/atomic"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// QueueStats holds a point-in-time snapshot of spool backlog queried during Prometheus scrapes.
type QueueStats struct {
	Total     int64
	Ready     int64
	Scheduled int64
}

type queueStatsSource struct {
	fn func() QueueStats
}

var activeQueueStats atomic.Pointer[queueStatsSource]

// BindQueueStats registers the live queue-stats callback invoked by Prometheus GaugeFuncs.
// Replacing the callback is safe and lock-free, avoiding duplicate collector registration panics.
func BindQueueStats(fn func() QueueStats) {
	if fn == nil {
		activeQueueStats.Store(nil)
		return
	}
	activeQueueStats.Store(&queueStatsSource{fn: fn})
}

func readQueueStats() QueueStats {
	src := activeQueueStats.Load()
	if src == nil || src.fn == nil {
		return QueueStats{}
	}
	return src.fn()
}

type queueStatsCollector struct {
	depthDesc     *prometheus.Desc
	readyDesc     *prometheus.Desc
	scheduledDesc *prometheus.Desc
}

func newQueueStatsCollector() *queueStatsCollector {
	return &queueStatsCollector{
		depthDesc: prometheus.NewDesc(
			prometheus.BuildFQName("relay", "", "queue_depth"),
			"Current total count of active messages in the spool buffer (ready + scheduled).",
			nil, nil,
		),
		readyDesc: prometheus.NewDesc(
			prometheus.BuildFQName("relay", "", "queue_ready"),
			"Current count of immediately dispatchable and in-flight messages in the spool buffer.",
			nil, nil,
		),
		scheduledDesc: prometheus.NewDesc(
			prometheus.BuildFQName("relay", "", "queue_scheduled"),
			"Current count of future-scheduled and retry-backoff messages in the spool buffer.",
			nil, nil,
		),
	}
}

func (c *queueStatsCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.depthDesc
	ch <- c.readyDesc
	ch <- c.scheduledDesc
}

// Collect invokes the bound stats callback exactly once per Prometheus scrape so all three
// queue gauges reflect one consistent point-in-time snapshot (depth == ready + scheduled).
func (c *queueStatsCollector) Collect(ch chan<- prometheus.Metric) {
	st := readQueueStats()
	ch <- prometheus.MustNewConstMetric(c.depthDesc, prometheus.GaugeValue, float64(st.Total))
	ch <- prometheus.MustNewConstMetric(c.readyDesc, prometheus.GaugeValue, float64(st.Ready))
	ch <- prometheus.MustNewConstMetric(c.scheduledDesc, prometheus.GaugeValue, float64(st.Scheduled))
}

func init() {
	prometheus.MustRegister(newQueueStatsCollector())
}

var (
	// IngestedTotal tracks the total number of messages received via HTTP or SMTP.
	IngestedTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "relay",
			Name:      "messages_ingested_total",
			Help:      "Total count of inbound message ingestion attempts.",
		},
		[]string{"channel", "status"},
	)

	// DeliveredTotal tracks messages successfully dispatched to remote or upstream MTA.
	DeliveredTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "relay",
			Name:      "messages_delivered_total",
			Help:      "Total count of messages dispatched downstream.",
		},
		[]string{"status"},
	)

	// DeliveryFailuresTotal tracks failed delivery attempts by reason.
	DeliveryFailuresTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "relay",
			Name:      "messages_failed_total",
			Help:      "Total count of message delivery failures.",
		},
		[]string{"reason"},
	)

	// DeadLetteredTotal tracks messages moved to dead-letter storage or permanently dropped.
	DeadLetteredTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "relay",
			Name:      "messages_dead_lettered_total",
			Help:      "Total count of messages moved to dead-letter storage or dropped after permanent/exhausted failures.",
		},
		[]string{"reason"},
	)

	// DeliveryDuration tracks latency of SMTP dispatches.
	DeliveryDuration = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "relay",
			Name:      "delivery_latency_seconds",
			Help:      "Time spent transmitting email to downstream MTA in seconds.",
			Buckets:   []float64{0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0},
		},
	)

	// RedisStreamWaiting reports unread messages currently waiting in the Redis stream (XLEN - XPENDING).
	// Registered lazily via RegisterRedisMetrics so non-Redis deployments do not emit spurious Redis metrics.
	RedisStreamWaiting = prometheus.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "relay",
			Name:      "redis_stream_waiting",
			Help:      "Current count of unread messages waiting in the Redis stream (excluding PEL in-flight entries).",
		},
	)

	// RedisInFlight reports the authoritative Redis consumer-group PEL pending entry count.
	RedisInFlight = prometheus.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "relay",
			Name:      "redis_in_flight",
			Help:      "Current count of unacknowledged in-flight entries in the Redis consumer group PEL.",
		},
	)

	// RedisPayloadBytes tracks aggregate logical payload bytes stored per Redis bucket (stream, scheduled, dlq).
	RedisPayloadBytes = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: "relay",
			Name:      "redis_payload_bytes",
			Help:      "Current aggregate logical payload bytes stored in Redis by bucket (stream, scheduled, dlq).",
		},
		[]string{"bucket"},
	)

	// RedisMaxBytes reports the configured maximum logical payload byte ceiling per Redis bucket.
	RedisMaxBytes = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: "relay",
			Name:      "redis_max_bytes",
			Help:      "Configured maximum logical payload bytes ceiling in Redis by bucket (stream, scheduled, dlq).",
		},
		[]string{"bucket"},
	)

	// RedisDLQDepth reports the current number of dead-letter entries stored in the Redis DLQ stream.
	RedisDLQDepth = prometheus.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "relay",
			Name:      "redis_dlq_depth",
			Help:      "Current count of dead-lettered entries in the Redis DLQ stream.",
		},
	)

	// RedisDLQFullTotal counts dead-letter admission rejections when the Redis DLQ reaches entry or byte capacity.
	RedisDLQFullTotal = prometheus.NewCounter(
		prometheus.CounterOpts{
			Namespace: "relay",
			Name:      "redis_dlq_full_total",
			Help:      "Total count of dead-letter transitions blocked because the Redis DLQ reached entry or byte capacity.",
		},
	)

	// RedisParkedEntries tracks PEL entries parked due to retry-queue or DLQ capacity saturation.
	RedisParkedEntries = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: "relay",
			Name:      "redis_parked_entries",
			Help:      "Current count of locally tracked Redis PEL entries parked due to capacity backpressure.",
		},
		[]string{"reason"},
	)

	// RedisPromoteDuration tracks execution latency of Redis delayed-to-stream promotion Lua calls.
	RedisPromoteDuration = prometheus.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "relay",
			Name:      "redis_promote_duration_seconds",
			Help:      "Latency of Redis delayed-to-stream promotion Lua executions in seconds.",
			Buckets:   []float64{0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1},
		},
	)

	// RedisPromotedTotal counts messages promoted from the Redis delayed ZSET to the active stream.
	RedisPromotedTotal = prometheus.NewCounter(
		prometheus.CounterOpts{
			Namespace: "relay",
			Name:      "redis_promoted_total",
			Help:      "Total count of scheduled and retry messages promoted from Redis delayed ZSET to the active stream.",
		},
	)

	// RedisReclaimedTotal counts Redis PEL entries reclaimed via XAUTOCLAIM by outcome.
	RedisReclaimedTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "relay",
			Name:      "redis_reclaimed_total",
			Help:      "Total count of Redis PEL entries reclaimed via XAUTOCLAIM by outcome.",
		},
		[]string{"outcome"},
	)

	// RedisReconciledTotal counts partial-mutation repairs performed by the atomic Redis entry reconciler.
	RedisReconciledTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "relay",
			Name:      "redis_reconciled_total",
			Help:      "Total count of atomic per-entry Redis state/byte reconciliation actions.",
		},
		[]string{"action"},
	)

	// RedisReconcileErrorsTotal counts failed startup or periodic Redis reconciliation runs.
	RedisReconcileErrorsTotal = prometheus.NewCounter(
		prometheus.CounterOpts{
			Namespace: "relay",
			Name:      "redis_reconcile_errors_total",
			Help:      "Total count of failed Redis startup or periodic reconciliation attempts.",
		},
	)

	// RedisAckNackErrorsTotal counts Redis command/network errors encountered during Ack or Nack transitions.
	RedisAckNackErrorsTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "relay",
			Name:      "redis_ack_nack_errors_total",
			Help:      "Total count of transient or command errors encountered during Redis Ack/Nack operations.",
		},
		[]string{"op"},
	)
)

var registerRedisMetricsOnce sync.Once

// RegisterRedisMetrics registers Redis-specific Prometheus collectors exactly once
// when BUFFER_TYPE=redis is initialized, leaving disk/memory /metrics output untouched.
func RegisterRedisMetrics() {
	registerRedisMetricsOnce.Do(func() {
		prometheus.MustRegister(
			RedisStreamWaiting,
			RedisInFlight,
			RedisPayloadBytes,
			RedisMaxBytes,
			RedisDLQDepth,
			RedisDLQFullTotal,
			RedisParkedEntries,
			RedisPromoteDuration,
			RedisPromotedTotal,
			RedisReclaimedTotal,
			RedisReconciledTotal,
			RedisReconcileErrorsTotal,
			RedisAckNackErrorsTotal,
		)
	})
}
