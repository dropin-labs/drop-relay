package metrics

import (
	"sync/atomic"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
)

func TestQueueStatsCollector_SingleAtomicSnapshotPerScrape(t *testing.T) {
	defer BindQueueStats(nil)

	var calls atomic.Int64
	BindQueueStats(func() QueueStats {
		n := calls.Add(1)
		// Return different values on subsequent calls so a multi-call scrape would be inconsistent.
		return QueueStats{
			Total:     n * 10,
			Ready:     n * 6,
			Scheduled: n * 4,
		}
	})

	mfs, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatalf("Gather failed: %v", err)
	}

	if got := calls.Load(); got != 1 {
		t.Fatalf("expected exactly 1 QueueStats callback per scrape, got %d", got)
	}

	gotMetrics := make(map[string]float64)
	for _, mf := range mfs {
		switch mf.GetName() {
		case "relay_queue_depth", "relay_queue_ready", "relay_queue_scheduled":
			if len(mf.GetMetric()) > 0 {
				gotMetrics[mf.GetName()] = mf.GetMetric()[0].GetGauge().GetValue()
			}
		}
	}

	if gotMetrics["relay_queue_depth"] != 10 || gotMetrics["relay_queue_ready"] != 6 || gotMetrics["relay_queue_scheduled"] != 4 {
		t.Fatalf("expected atomic snapshot {depth:10 ready:6 scheduled:4}, got %+v", gotMetrics)
	}
}
