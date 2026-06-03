package metadata

import (
	"errors"
	"testing"
	"time"
)

// fixedClock returns a controllable clock for deterministic TTL tests.
func newStoreAt(t time.Time) (*MemStore, *time.Time) {
	now := t
	s := NewMemStore()
	s.now = func() time.Time { return now }
	return s, &now
}

func TestRegisterAndHealthyPeers(t *testing.T) {
	s, clock := newStoreAt(time.Unix(1000, 0))
	if err := s.RegisterPeer(PeerInfo{ID: "peer-1", Addr: "a:1"}); err != nil {
		t.Fatalf("RegisterPeer: %v", err)
	}
	if err := s.RegisterPeer(PeerInfo{ID: "peer-2", Addr: "b:2"}); err != nil {
		t.Fatalf("RegisterPeer: %v", err)
	}

	healthy, _ := s.HealthyPeers()
	if len(healthy) != 2 {
		t.Fatalf("expected 2 healthy peers, got %d", len(healthy))
	}

	// Advance past the TTL without peer-1 re-registering.
	*clock = clock.Add(PeerHealthTTL + time.Second)
	s.RegisterPeer(PeerInfo{ID: "peer-2", Addr: "b:2"}) // peer-2 heartbeats

	healthy, _ = s.HealthyPeers()
	if len(healthy) != 1 || healthy[0].ID != "peer-2" {
		t.Fatalf("expected only peer-2 healthy, got %+v", healthy)
	}
}

func TestRegisterPeerRequiresID(t *testing.T) {
	s := NewMemStore()
	if err := s.RegisterPeer(PeerInfo{}); err == nil {
		t.Fatal("expected error for empty peer id")
	}
}

func TestRecordChunkAndLookup(t *testing.T) {
	s, _ := newStoreAt(time.Unix(1000, 0))
	s.RegisterPeer(PeerInfo{ID: "peer-1", Addr: "a:1"})

	if err := s.RecordChunk("hashA", "peer-1"); err != nil {
		t.Fatalf("RecordChunk: %v", err)
	}

	peers, _ := s.GetPeersForChunk("hashA")
	if len(peers) != 1 || peers[0].ID != "peer-1" {
		t.Fatalf("expected peer-1 for hashA, got %+v", peers)
	}
}

func TestRecordChunkUnknownPeer(t *testing.T) {
	s := NewMemStore()
	if err := s.RecordChunk("hashA", "ghost"); !errors.Is(err, ErrPeerNotFound) {
		t.Fatalf("got %v, want ErrPeerNotFound", err)
	}
}

func TestRemovePeerClearsChunks(t *testing.T) {
	s, _ := newStoreAt(time.Unix(1000, 0))
	s.RegisterPeer(PeerInfo{ID: "peer-1", Addr: "a:1"})
	s.RecordChunk("hashA", "peer-1")

	if err := s.RemovePeer("peer-1"); err != nil {
		t.Fatalf("RemovePeer: %v", err)
	}
	if peers, _ := s.GetPeersForChunk("hashA"); len(peers) != 0 {
		t.Fatalf("expected no peers after removal, got %+v", peers)
	}
	if err := s.RemovePeer("peer-1"); !errors.Is(err, ErrPeerNotFound) {
		t.Fatalf("second RemovePeer: got %v, want ErrPeerNotFound", err)
	}
}

func TestAllChunksReplicaCounts(t *testing.T) {
	s, _ := newStoreAt(time.Unix(1000, 0))
	s.RegisterPeer(PeerInfo{ID: "peer-1"})
	s.RegisterPeer(PeerInfo{ID: "peer-2"})
	s.RecordChunk("hashA", "peer-1")
	s.RecordChunk("hashA", "peer-2")
	s.RecordChunk("hashB", "peer-1")

	chunks, err := s.AllChunks()
	if err != nil {
		t.Fatalf("AllChunks: %v", err)
	}
	counts := map[string]int{}
	for _, c := range chunks {
		counts[c.Hash] = c.ReplicaCount
	}
	if counts["hashA"] != 2 {
		t.Errorf("hashA replicas = %d, want 2", counts["hashA"])
	}
	if counts["hashB"] != 1 {
		t.Errorf("hashB replicas = %d, want 1", counts["hashB"])
	}
}

func TestReapDeadPeers(t *testing.T) {
	s, clock := newStoreAt(time.Unix(1000, 0))
	s.RegisterPeer(PeerInfo{ID: "peer-1"})
	s.RegisterPeer(PeerInfo{ID: "peer-2"})
	s.RecordChunk("hashA", "peer-1")
	s.RecordChunk("hashA", "peer-2")

	// peer-2 keeps beating; peer-1 goes silent past the TTL.
	*clock = clock.Add(PeerHealthTTL + time.Second)
	s.RegisterPeer(PeerInfo{ID: "peer-2"})

	removed := s.ReapDeadPeers()
	if len(removed) != 1 || removed[0] != "peer-1" {
		t.Fatalf("reaped = %v, want [peer-1]", removed)
	}
	// hashA now has only peer-2 as a healthy replica.
	chunks, _ := s.AllChunks()
	if len(chunks) != 1 || chunks[0].ReplicaCount != 1 {
		t.Fatalf("after reap, chunks = %+v, want hashA with 1 replica", chunks)
	}
	// Reaping again with nothing stale returns nil.
	if got := s.ReapDeadPeers(); got != nil {
		t.Errorf("second reap = %v, want nil", got)
	}
}

func TestGetPeersForChunkExcludesStale(t *testing.T) {
	s, clock := newStoreAt(time.Unix(1000, 0))
	s.RegisterPeer(PeerInfo{ID: "peer-1", Addr: "a:1"})
	s.RecordChunk("hashA", "peer-1")

	*clock = clock.Add(PeerHealthTTL + time.Second)
	if peers, _ := s.GetPeersForChunk("hashA"); len(peers) != 0 {
		t.Fatalf("expected stale peer excluded, got %+v", peers)
	}
}
