// Package replication implements the repair loop that keeps every chunk at the
// desired replication factor.
//
// The manager periodically asks the metadata service for the replication status
// of all chunks. For any chunk below the target factor that still has at least
// one healthy holder, it streams a fresh copy from a source peer to a target
// peer that does not yet have it (a peer-to-peer copy via io.Pipe, never
// buffering the chunk), then records the new replica in metadata. This is what
// restores redundancy after a node failure.
package replication

import (
	"context"
	"log/slog"
	"time"

	"github.com/GaganShivanna/p2p-storage/internal/metadata"
	"github.com/GaganShivanna/p2p-storage/internal/metrics"
	"github.com/GaganShivanna/p2p-storage/internal/networking"
)

// Manager runs the periodic replica-repair loop.
type Manager struct {
	md       *metadata.Client
	pool     *networking.PeerPool
	factor   int
	interval time.Duration
	log      *slog.Logger
}

// NewManager builds a repair Manager targeting the given replication factor.
func NewManager(md *metadata.Client, pool *networking.PeerPool, factor int, interval time.Duration, log *slog.Logger) *Manager {
	return &Manager{md: md, pool: pool, factor: factor, interval: interval, log: log}
}

// Run executes the repair loop until ctx is cancelled.
func (m *Manager) Run(ctx context.Context) {
	ticker := time.NewTicker(m.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := m.repairOnce(ctx); err != nil {
				m.log.Error("repair pass failed", "error", err)
			}
		}
	}
}

// repairOnce performs a single repair scan over all chunks.
func (m *Manager) repairOnce(ctx context.Context) error {
	chunks, err := m.md.AllChunks(ctx)
	if err != nil {
		return err
	}
	peers, err := m.md.HealthyPeers(ctx)
	if err != nil {
		return err
	}

	for _, c := range chunks {
		// Reflect each chunk's current redundancy as a Prometheus gauge.
		metrics.ReplicationStatus.WithLabelValues(c.Hash).Set(float64(c.ReplicaCount))

		desired := m.factor
		if desired > len(peers) {
			desired = len(peers) // can't exceed the number of healthy peers
		}
		if c.ReplicaCount >= desired || c.ReplicaCount == 0 {
			continue // already satisfied, or unrecoverable (no healthy source)
		}
		m.repairChunk(ctx, c, peers)
	}
	return nil
}

// repairChunk copies one under-replicated chunk to fresh peers until it reaches
// the desired factor or runs out of candidates.
func (m *Manager) repairChunk(ctx context.Context, c metadata.ChunkStatus, healthy []metadata.PeerInfo) {
	has := make(map[string]bool, len(c.HealthyPeers))
	for _, p := range c.HealthyPeers {
		has[p.ID] = true
	}
	source := c.HealthyPeers[0]
	srcClient, err := m.pool.Client(source.GRPCAddr)
	if err != nil {
		m.log.Error("repair: source client", "hash", c.Hash, "error", err)
		return
	}

	desired := m.factor
	if desired > len(healthy) {
		desired = len(healthy)
	}
	count := c.ReplicaCount
	for _, target := range healthy {
		if count >= desired {
			return
		}
		if has[target.ID] {
			continue
		}
		dstClient, err := m.pool.Client(target.GRPCAddr)
		if err != nil {
			m.log.Error("repair: target client", "hash", c.Hash, "peer", target.ID, "error", err)
			continue
		}
		copyCtx, cancel := context.WithTimeout(ctx, 60*time.Second)
		meta, err := networking.CopyChunk(copyCtx, srcClient, dstClient, c.Hash)
		cancel()
		if err != nil {
			metrics.FailedTransfers.WithLabelValues("repair").Inc()
			m.log.Error("repair: copy failed", "hash", c.Hash, "from", source.ID, "to", target.ID, "error", err)
			continue
		}
		if err := m.md.RecordChunk(ctx, meta.GetHash(), target.ID); err != nil {
			m.log.Error("repair: record failed", "hash", c.Hash, "peer", target.ID, "error", err)
			continue
		}
		has[target.ID] = true
		count++
		m.log.Info("repaired replica", "hash", c.Hash, "from", source.ID, "to", target.ID, "replicas", count)
	}
}
