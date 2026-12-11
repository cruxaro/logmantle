package nodehost

import (
	"errors"
	"strconv"
	"time"

	"github.com/orivstelq/logmantle/internal/consensus"
	"github.com/orivstelq/logmantle/internal/limits"
	"github.com/prometheus/client_golang/prometheus"
)

type nodeMetrics struct {
	registry                              *prometheus.Registry
	admission, operations, unknown, dedup *prometheus.CounterVec
	fatal                                 prometheus.Counter
	latency                               *prometheus.HistogramVec
	sync                                  prometheus.Histogram
}

func metricOptions(name, help string) prometheus.CounterOpts {
	return prometheus.CounterOpts{Namespace: "logmantle", Name: name, Help: help}
}

func newMetrics() *nodeMetrics {
	m := &nodeMetrics{
		registry:   prometheus.NewRegistry(),
		admission:  prometheus.NewCounterVec(metricOptions("proposal_admission_total", "Local mutation admission decisions."), []string{"outcome"}),
		operations: prometheus.NewCounterVec(metricOptions("stream_operations_total", "Completed stream calls by operation and outcome."), []string{"operation", "outcome"}),
		unknown:    prometheus.NewCounterVec(metricOptions("unknown_mutations_total", "Admitted or potentially admitted mutations with unknown outcomes."), []string{"operation"}),
		dedup:      prometheus.NewCounterVec(metricOptions("producer_dedup_total", "Producer append and retry outcomes."), []string{"outcome"}),
		fatal:      prometheus.NewCounter(metricOptions("fatal_node_failures_total", "Fatal owner or listener failures.")),
		latency: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: "logmantle", Name: "stream_operation_duration_seconds", Help: "Stream operation duration in seconds.",
			Buckets: []float64{.001, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5},
		}, []string{"operation"}),
		sync: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: "logmantle", Name: "storage_sync_duration_seconds", Help: "File and directory synchronization duration in seconds.",
			Buckets: []float64{.0001, .0005, .001, .005, .01, .025, .05, .1, .25, 1},
		}),
	}
	m.registry.MustRegister(m.admission, m.operations, m.unknown, m.dedup, m.fatal, m.latency, m.sync)
	return m
}

// Collect both followers from one owner snapshot. A follower has no local
// estimate of replication lag, so it must not export zero-valued samples.
type replicationLag struct {
	host *Host
	desc *prometheus.Desc
}

func (r replicationLag) Describe(out chan<- *prometheus.Desc) { out <- r.desc }

func (r replicationLag) Collect(out chan<- prometheus.Metric) {
	s := r.host.Status()
	if s.IsLeader {
		for _, peer := range s.Followers {
			out <- prometheus.MustNewConstMetric(r.desc, prometheus.GaugeValue, float64(peer.Lag), strconv.FormatUint(peer.ID, 10))
		}
	}
}

func (m *nodeMetrics) attach(h *Host) {
	m.registry.MustRegister(replicationLag{host: h, desc: prometheus.NewDesc(
		"logmantle_raft_replication_lag_entries",
		"Leader's durable last index minus each follower's acknowledged match index.",
		[]string{"voter"}, nil,
	)})
	for _, metric := range []struct {
		name, help string
		read       func(consensus.Status) float64
	}{
		{"raft_term", "Current local Raft term.", func(s consensus.Status) float64 { return float64(s.Term) }},
		{"raft_leader_id", "Known leader voter ID or zero.", func(s consensus.Status) float64 { return float64(s.Leader) }},
		{"raft_is_leader", "Whether the local owner is leader.", func(s consensus.Status) float64 {
			if s.IsLeader {
				return 1
			}
			return 0
		}},
		{"raft_commit_index", "Durable local committed Raft index.", func(s consensus.Status) float64 { return float64(s.Commit) }},
		{"raft_applied_index", "Local applied Raft index.", func(s consensus.Status) float64 { return float64(s.Applied) }},
		{"event_high_water", "Highest applied logical event offset.", func(s consensus.Status) float64 { return float64(s.Events) }},
		{"pending_operations", "Tracked consensus operations.", func(s consensus.Status) float64 { return float64(s.Pending) }},
		{"storage_live_bytes", "Bytes referenced by the active storage manifest.", func(s consensus.Status) float64 { return float64(s.StorageBytes) }},
		{"storage_segments", "Segments referenced by the active storage manifest.", func(s consensus.Status) float64 { return float64(s.StorageSegments) }},
		{"storage_utilization_ratio", "Maximum utilization across hard byte, entry and segment limits.", func(s consensus.Status) float64 {
			return max(float64(s.Last)/limits.Entries, float64(s.StorageBytes)/limits.StorageBytes, float64(s.StorageSegments)/limits.Segments)
		}},
	} {
		m.registry.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{Namespace: "logmantle", Name: metric.name, Help: metric.help}, func() float64 {
			return metric.read(h.Status())
		}))
	}
	m.registry.MustRegister(
		prometheus.NewCounterFunc(metricOptions("peer_delivery_failures_total", "Peer delivery and admission failures."), func() float64 { return float64(h.PeerStats().Failures) }),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{Namespace: "logmantle", Name: "peer_queue_depth", Help: "Queued inbound and outbound peer packets."},
			func() float64 { return float64(h.PeerStats().Queued) }),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{Namespace: "logmantle", Name: "peer_queue_capacity", Help: "Total inbound and outbound peer packet slots."},
			func() float64 { return float64(h.PeerStats().Capacity) }),
	)
}

func (m *nodeMetrics) observe(kind string, mutation bool, start time.Time, r consensus.Result, err error) {
	outcome := "success"
	switch {
	case errors.Is(err, consensus.ErrUnknown) && mutation:
		outcome = "unknown"
		m.unknown.WithLabelValues(kind).Inc()
	case err != nil:
		outcome = "rejected"
	case r.Duplicate:
		outcome = "duplicate"
	}
	m.operations.WithLabelValues(kind, outcome).Inc()
	m.latency.WithLabelValues(kind).Observe(time.Since(start).Seconds())
	if kind == "append" {
		switch {
		case err == nil:
			m.dedup.WithLabelValues(outcome).Inc()
		case errors.Is(err, consensus.ErrConflict):
			m.dedup.WithLabelValues("conflict").Inc()
		case errors.Is(err, consensus.ErrSequence):
			m.dedup.WithLabelValues("sequence").Inc()
		}
	}
}
