// Package networking implements the peer-to-peer transport: the gRPC
// PeerService server that every peer runs and a client-side connection pool
// that multiplexes streams to remote peers.
//
// Chunk transfer rides on gRPC's HTTP/2 streams. All payloads flow through the
// streaming bridges in internal/streaming, so a transfer of any size uses O(1)
// memory and propagates backpressure from disk back to the network.
package networking

import (
	"context"
	"log/slog"

	"github.com/GaganShivanna/p2p-storage/internal/metrics"
	"github.com/GaganShivanna/p2p-storage/internal/storage"
	"github.com/GaganShivanna/p2p-storage/internal/streaming"
	"github.com/GaganShivanna/p2p-storage/proto/p2ppb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// PeerServer implements p2ppb.PeerServiceServer backed by a DiskStore.
type PeerServer struct {
	p2ppb.UnimplementedPeerServiceServer
	id    string
	store *storage.DiskStore
	log   *slog.Logger
}

// NewPeerServer builds a PeerServer for the given peer id and store.
func NewPeerServer(id string, store *storage.DiskStore, log *slog.Logger) *PeerServer {
	return &PeerServer{id: id, store: store, log: log}
}

// Heartbeat echoes the caller's PeerInfo. The metadata service owns liveness
// tracking; this RPC exists for direct peer-to-peer reachability checks.
func (s *PeerServer) Heartbeat(_ context.Context, in *p2ppb.PeerInfo) (*p2ppb.PeerInfo, error) {
	return in, nil
}

// StoreChunk receives a chunk as a stream of data frames and writes it to the
// store, computing the content hash as bytes arrive. The client stream is
// bridged to an io.Reader via an io.Pipe, so the disk writer pulls frames at
// its own pace and backpressure flows back to the sender.
func (s *PeerServer) StoreChunk(stream p2ppb.PeerService_StoreChunkServer) error {
	ctx := stream.Context()

	r := streaming.FrameReader(ctx, func() ([]byte, error) {
		req, err := stream.Recv()
		if err != nil {
			return nil, err // io.EOF when the client finishes sending
		}
		return req.GetData(), nil
	})
	defer r.Close()

	hash, size, err := s.store.WriteAuto(ctx, r)
	if err != nil {
		metrics.FailedTransfers.WithLabelValues("grpc_store").Inc()
		s.log.Error("StoreChunk failed", "error", err)
		return status.Errorf(codes.Internal, "store chunk: %v", err)
	}
	metrics.ThroughputBytes.WithLabelValues(metrics.DirectionUpload, s.id).Add(float64(size))
	s.log.Info("chunk stored (grpc)", "hash", hash, "size", size)

	return stream.SendAndClose(&p2ppb.ChunkMeta{
		Hash:             hash,
		Size:             size,
		PeerIds:          []string{s.id},
		ReplicationCount: 1,
	})
}

// GetChunk streams a chunk's bytes back to the caller. The store writes into a
// FrameWriter that turns each io.Copy buffer into one stream frame, so the
// chunk is never fully materialized in memory.
func (s *PeerServer) GetChunk(req *p2ppb.TransferRequest, stream p2ppb.PeerService_GetChunkServer) error {
	hash := req.GetChunkHash()
	if !storage.ValidHash(hash) {
		return status.Errorf(codes.InvalidArgument, "invalid hash %q", hash)
	}
	if !s.store.Has(hash) {
		metrics.FailedTransfers.WithLabelValues("grpc_not_found").Inc()
		return stream.Send(&p2ppb.TransferResponse{ChunkHash: hash, Found: false})
	}

	ctx := stream.Context()
	w := streaming.NewFrameWriter(ctx, func(data []byte) error {
		return stream.Send(&p2ppb.TransferResponse{ChunkHash: hash, Found: true, Data: data})
	})

	if err := s.store.Read(ctx, hash, w); err != nil {
		metrics.FailedTransfers.WithLabelValues("grpc_read").Inc()
		s.log.Error("GetChunk failed", "hash", hash, "error", err)
		return status.Errorf(codes.Internal, "read chunk: %v", err)
	}
	s.log.Info("chunk served (grpc)", "hash", hash)
	return nil
}
