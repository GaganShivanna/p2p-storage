// Package metadata tracks the cluster's peers and the chunk-to-peer mapping.
//
// Phase 1 ships an in-memory implementation so the system runs end-to-end with
// no external dependencies. The MetadataStore interface is the seam where a
// Redis (peer registry / heartbeats) and PostgreSQL (durable chunk index)
// backend will slot in during later phases without touching callers.
package metadata

import (
	"errors"
	"sort"
	"sync"
	"time"
)

// PeerHealthTTL is how long a peer is considered healthy after its last
// heartbeat. Peers heartbeat every 5s (see CLAUDE.md), so 15s tolerates two
// missed beats before a peer is treated as dead.
const PeerHealthTTL = 15 * time.Second

// ErrPeerNotFound is returned when an operation references an unknown peer.
var ErrPeerNotFound = errors.New("peer not found")

// PeerInfo is the metadata service's view of a peer. JSON tags are present
// because this struct crosses the HTTP service boundary.
type PeerInfo struct {
	ID   string `json:"id"`
	Addr string `json:"addr"` // HTTP base URL, e.g. http://host:8080
	// GRPCAddr is the host:port of the peer's gRPC PeerService, used for
	// multiplexed streaming chunk transfer.
	GRPCAddr       string `json:"grpc_addr"`
	AvailableBytes int64  `json:"available_bytes"`
	LastHeartbeat  int64  `json:"last_heartbeat"` // unix seconds
}

// ChunkStatus reports a chunk's current replication state: which healthy peers
// hold it and how many. The replication manager uses this to find
// under-replicated chunks and pick repair sources.
type ChunkStatus struct {
	Hash         string     `json:"hash"`
	HealthyPeers []PeerInfo `json:"healthy_peers"`
	ReplicaCount int        `json:"replica_count"`
}

// MetadataStore is the contract for peer and chunk bookkeeping.
type MetadataStore interface {
	// RegisterPeer adds or refreshes a peer and stamps its heartbeat time.
	RegisterPeer(peer PeerInfo) error
	// GetPeersForChunk returns the peers known to hold the given chunk.
	GetPeersForChunk(hash string) ([]PeerInfo, error)
	// RecordChunk records that peerID holds the chunk identified by hash.
	RecordChunk(hash string, peerID string) error
	// RemovePeer drops a peer and its chunk associations.
	RemovePeer(peerID string) error
	// HealthyPeers returns peers whose last heartbeat is within PeerHealthTTL.
	HealthyPeers() ([]PeerInfo, error)
	// AllChunks returns the replication status of every known chunk, counting
	// only healthy replicas.
	AllChunks() ([]ChunkStatus, error)
}

// MemStore is a concurrency-safe in-memory MetadataStore.
type MemStore struct {
	now func() time.Time // injectable clock for tests

	mu     sync.RWMutex
	peers  map[string]PeerInfo         // peerID -> info
	chunks map[string]map[string]bool  // chunk hash -> set of peerIDs
}

var _ MetadataStore = (*MemStore)(nil)

// NewMemStore returns an empty in-memory metadata store.
func NewMemStore() *MemStore {
	return &MemStore{
		now:    time.Now,
		peers:  make(map[string]PeerInfo),
		chunks: make(map[string]map[string]bool),
	}
}

// RegisterPeer adds or refreshes a peer, stamping the current heartbeat time.
func (m *MemStore) RegisterPeer(peer PeerInfo) error {
	if peer.ID == "" {
		return errors.New("metadata: peer id required")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	peer.LastHeartbeat = m.now().Unix()
	m.peers[peer.ID] = peer
	return nil
}

// GetPeersForChunk returns the healthy peers recorded as holding hash.
func (m *MemStore) GetPeersForChunk(hash string) ([]PeerInfo, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	cutoff := m.now().Add(-PeerHealthTTL).Unix()
	var out []PeerInfo
	for peerID := range m.chunks[hash] {
		if p, ok := m.peers[peerID]; ok && p.LastHeartbeat >= cutoff {
			out = append(out, p)
		}
	}
	sortPeers(out)
	return out, nil
}

// RecordChunk associates a chunk hash with a peer that holds it.
func (m *MemStore) RecordChunk(hash, peerID string) error {
	if hash == "" || peerID == "" {
		return errors.New("metadata: hash and peerID required")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.peers[peerID]; !ok {
		return ErrPeerNotFound
	}
	if m.chunks[hash] == nil {
		m.chunks[hash] = make(map[string]bool)
	}
	m.chunks[hash][peerID] = true
	return nil
}

// RemovePeer deletes a peer and removes it from all chunk associations.
func (m *MemStore) RemovePeer(peerID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.peers[peerID]; !ok {
		return ErrPeerNotFound
	}
	delete(m.peers, peerID)
	for hash, set := range m.chunks {
		delete(set, peerID)
		if len(set) == 0 {
			delete(m.chunks, hash)
		}
	}
	return nil
}

// HealthyPeers returns peers seen within PeerHealthTTL, sorted by ID.
func (m *MemStore) HealthyPeers() ([]PeerInfo, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	cutoff := m.now().Add(-PeerHealthTTL).Unix()
	var out []PeerInfo
	for _, p := range m.peers {
		if p.LastHeartbeat >= cutoff {
			out = append(out, p)
		}
	}
	sortPeers(out)
	return out, nil
}

// AllChunks returns every known chunk with its healthy replica set. Chunks whose
// only holders are all stale are reported with a zero replica count so the
// repair loop can act on them.
func (m *MemStore) AllChunks() ([]ChunkStatus, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	cutoff := m.now().Add(-PeerHealthTTL).Unix()

	out := make([]ChunkStatus, 0, len(m.chunks))
	for hash, set := range m.chunks {
		var healthy []PeerInfo
		for peerID := range set {
			if p, ok := m.peers[peerID]; ok && p.LastHeartbeat >= cutoff {
				healthy = append(healthy, p)
			}
		}
		sortPeers(healthy)
		out = append(out, ChunkStatus{Hash: hash, HealthyPeers: healthy, ReplicaCount: len(healthy)})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Hash < out[j].Hash })
	return out, nil
}

// ReapDeadPeers removes peers whose last heartbeat is older than PeerHealthTTL,
// dropping their chunk associations, and returns the removed peer IDs. Running
// this periodically keeps the registry accurate and surfaces under-replicated
// chunks to the repair loop.
func (m *MemStore) ReapDeadPeers() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	cutoff := m.now().Add(-PeerHealthTTL).Unix()

	var removed []string
	for id, p := range m.peers {
		if p.LastHeartbeat < cutoff {
			removed = append(removed, id)
			delete(m.peers, id)
		}
	}
	if len(removed) == 0 {
		return nil
	}
	for hash, set := range m.chunks {
		for _, id := range removed {
			delete(set, id)
		}
		if len(set) == 0 {
			delete(m.chunks, hash)
		}
	}
	sort.Strings(removed)
	return removed
}

// sortPeers orders peers by ID for deterministic responses.
func sortPeers(p []PeerInfo) {
	sort.Slice(p, func(i, j int) bool { return p[i].ID < p[j].ID })
}
