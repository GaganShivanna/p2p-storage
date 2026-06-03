package networking

import (
	"context"
	"errors"
	"io"

	"github.com/GaganShivanna/p2p-storage/internal/streaming"
	"github.com/GaganShivanna/p2p-storage/proto/p2ppb"
)

// ErrChunkNotFound is returned by GetChunkStream when the peer reports it does
// not hold the requested chunk.
var ErrChunkNotFound = errors.New("peer does not have chunk")

// StoreChunkStream streams all of r to the peer over a StoreChunk client stream
// and returns the resulting chunk metadata. r is read in fixed-size frames, so
// memory use is O(frame size) regardless of chunk size.
func StoreChunkStream(ctx context.Context, client p2ppb.PeerServiceClient, r io.Reader) (*p2ppb.ChunkMeta, error) {
	stream, err := client.StoreChunk(ctx)
	if err != nil {
		return nil, err
	}
	buf := make([]byte, streaming.DefaultFrameSize)
	for {
		n, rerr := r.Read(buf)
		if n > 0 {
			if serr := stream.Send(&p2ppb.TransferRequest{Data: buf[:n]}); serr != nil {
				return nil, serr
			}
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			return nil, rerr
		}
	}
	return stream.CloseAndRecv()
}

// CopyChunk streams a chunk directly from a source peer to a destination peer
// without ever holding it in memory. It bridges GetChunk (source) to StoreChunk
// (destination) through an io.Pipe: bytes read from the source flow straight
// into the destination's upload stream. Used by the replication repair loop.
func CopyChunk(ctx context.Context, src, dst p2ppb.PeerServiceClient, hash string) (*p2ppb.ChunkMeta, error) {
	pr, pw := io.Pipe()

	go func() {
		err := GetChunkStream(ctx, src, hash, "repair", pw)
		pw.CloseWithError(err) // nil err closes cleanly with EOF
	}()

	meta, err := StoreChunkStream(ctx, dst, pr)
	if err != nil {
		pr.CloseWithError(err) // unblock the producer if the store side fails
		return nil, err
	}
	return meta, nil
}

// GetChunkStream fetches a chunk from the peer and streams it into w. It returns
// ErrChunkNotFound if the peer does not hold the chunk.
func GetChunkStream(ctx context.Context, client p2ppb.PeerServiceClient, hash, requesterID string, w io.Writer) error {
	stream, err := client.GetChunk(ctx, &p2ppb.TransferRequest{ChunkHash: hash, RequesterPeerId: requesterID})
	if err != nil {
		return err
	}
	for {
		resp, rerr := stream.Recv()
		if rerr == io.EOF {
			return nil
		}
		if rerr != nil {
			return rerr
		}
		if !resp.GetFound() {
			return ErrChunkNotFound
		}
		if data := resp.GetData(); len(data) > 0 {
			if _, werr := w.Write(data); werr != nil {
				return werr
			}
		}
	}
}
