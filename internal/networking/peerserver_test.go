package networking

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"testing"

	"github.com/GaganShivanna/p2p-storage/internal/storage"
	"github.com/GaganShivanna/p2p-storage/proto/p2ppb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

// newTestPeer spins up an in-process gRPC PeerService over bufconn (no real
// sockets) and returns a connected client plus the backing store.
func newTestPeer(t *testing.T) (p2ppb.PeerServiceClient, *storage.DiskStore) {
	t.Helper()

	store, err := storage.NewDiskStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewDiskStore: %v", err)
	}

	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	p2ppb.RegisterPeerServiceServer(srv, NewPeerServer("peer-test", store, slog.Default()))
	go func() { _ = srv.Serve(lis) }()

	conn, err := grpc.NewClient(
		"passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("dial bufnet: %v", err)
	}
	t.Cleanup(func() {
		conn.Close()
		srv.Stop()
	})
	return p2ppb.NewPeerServiceClient(conn), store
}

func TestGRPCStoreThenGet(t *testing.T) {
	client, _ := newTestPeer(t)
	// Larger than the 32 KiB frame size to exercise multi-frame streaming.
	data := bytes.Repeat([]byte("p2p-streaming!"), 100_000)

	meta, err := StoreChunkStream(context.Background(), client, bytes.NewReader(data))
	if err != nil {
		t.Fatalf("StoreChunkStream: %v", err)
	}
	if meta.GetHash() != storage.HashBytes(data) {
		t.Errorf("stored hash = %s, want %s", meta.GetHash(), storage.HashBytes(data))
	}
	if meta.GetSize() != int64(len(data)) {
		t.Errorf("stored size = %d, want %d", meta.GetSize(), len(data))
	}

	var buf bytes.Buffer
	if err := GetChunkStream(context.Background(), client, meta.GetHash(), "tester", &buf); err != nil {
		t.Fatalf("GetChunkStream: %v", err)
	}
	if !bytes.Equal(buf.Bytes(), data) {
		t.Errorf("round-trip mismatch: got %d bytes, want %d", buf.Len(), len(data))
	}
}

func TestGRPCGetMissing(t *testing.T) {
	client, _ := newTestPeer(t)
	missing := storage.HashBytes([]byte("never stored"))
	err := GetChunkStream(context.Background(), client, missing, "tester", io.Discard)
	if !errors.Is(err, ErrChunkNotFound) {
		t.Fatalf("GetChunkStream missing: got %v, want ErrChunkNotFound", err)
	}
}

func TestCopyChunkBetweenPeers(t *testing.T) {
	src, srcStore := newTestPeer(t)
	dst, dstStore := newTestPeer(t)

	// Seed a chunk on the source peer only.
	data := bytes.Repeat([]byte("replicate-me"), 50_000)
	meta, err := StoreChunkStream(context.Background(), src, bytes.NewReader(data))
	if err != nil {
		t.Fatalf("seed StoreChunkStream: %v", err)
	}
	hash := meta.GetHash()
	if dstStore.Has(hash) {
		t.Fatal("dst unexpectedly already has chunk")
	}

	// Repair: copy directly from src to dst.
	copied, err := CopyChunk(context.Background(), src, dst, hash)
	if err != nil {
		t.Fatalf("CopyChunk: %v", err)
	}
	if copied.GetHash() != hash {
		t.Errorf("copied hash = %s, want %s", copied.GetHash(), hash)
	}
	if !dstStore.Has(hash) {
		t.Error("dst should hold the chunk after CopyChunk")
	}
	if !srcStore.Has(hash) {
		t.Error("src should still hold the chunk")
	}

	// Verify the copy is byte-identical.
	var buf bytes.Buffer
	if err := GetChunkStream(context.Background(), dst, hash, "verify", &buf); err != nil {
		t.Fatalf("GetChunkStream from dst: %v", err)
	}
	if !bytes.Equal(buf.Bytes(), data) {
		t.Error("copied chunk does not match original")
	}
}

func TestGRPCStoreCancelled(t *testing.T) {
	client, store := newTestPeer(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	data := []byte("should not persist")
	if _, err := StoreChunkStream(ctx, client, bytes.NewReader(data)); err == nil {
		t.Fatal("expected error storing with cancelled context")
	}
	if store.Has(storage.HashBytes(data)) {
		t.Error("chunk should not be stored after cancellation")
	}
}
