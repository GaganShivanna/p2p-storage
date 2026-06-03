// Package metrics defines the Prometheus instrumentation exposed by every node.
//
// The metric names match the contract in CLAUDE.md so that a single Grafana
// dashboard works across peer, gateway, and metadata services. All metrics are
// registered on the default registry via promauto, so a standard
// promhttp.Handler on /metrics exposes them.
package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// Direction label values for transfer metrics.
const (
	DirectionUpload   = "upload"
	DirectionDownload = "download"
)

var (
	// ThroughputBytes counts total bytes transferred, partitioned by direction
	// and peer.
	ThroughputBytes = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "p2p_throughput_bytes_total",
		Help: "Total bytes transferred.",
	}, []string{"direction", "peer_id"})

	// TransferLatency observes end-to-end transfer latency in seconds.
	TransferLatency = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "p2p_transfer_latency_seconds",
		Help:    "Transfer latency in seconds.",
		Buckets: prometheus.DefBuckets,
	}, []string{"direction"})

	// ActivePeers tracks the number of currently healthy peers.
	ActivePeers = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "p2p_active_peers",
		Help: "Number of currently healthy peers.",
	})

	// ReplicationStatus reports the current replica count per chunk hash.
	ReplicationStatus = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "p2p_replication_status",
		Help: "Current replica count per chunk.",
	}, []string{"chunk_hash"})

	// FailedTransfers counts failed transfer attempts by reason.
	FailedTransfers = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "p2p_failed_transfers_total",
		Help: "Total failed transfer attempts.",
	}, []string{"reason"})
)
