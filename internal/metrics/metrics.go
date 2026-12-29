package metrics

import (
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
)
