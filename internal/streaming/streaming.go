// Package streaming bridges gRPC message streams to Go's io.Reader/io.Writer
// model so the storage engine can consume and produce chunk data without ever
// buffering a whole chunk in memory.
//
// The two bridges are the heart of the Phase 2 streaming pipeline:
//
//   - FrameWriter adapts a "send one frame" function to io.Writer. io.Copy from
//     a file into a FrameWriter streams a chunk out over gRPC using a fixed
//     32 KiB buffer (O(1) memory).
//
//   - FrameReader adapts a "receive one frame" function to io.Reader via an
//     io.Pipe. A producer goroutine pushes received frames into the pipe; the
//     consumer (e.g. the hashing/disk writer) pulls them out. Because io.Pipe
//     is synchronous and unbuffered, a slow consumer blocks the producer — this
//     is how backpressure propagates from disk all the way back to the network
//     sender, with no unbounded in-memory queue.
//
// Both bridges honor context cancellation so an in-flight transfer stops
// promptly when the caller cancels.
package streaming

import (
	"context"
	"io"
)

// DefaultFrameSize is the payload size for outbound stream frames. It matches
// io.Copy's internal buffer so a single Read fills exactly one frame.
const DefaultFrameSize = 32 * 1024

// FrameWriter adapts a per-frame send function to io.Writer.
type FrameWriter struct {
	ctx  context.Context
	send func([]byte) error
}

// NewFrameWriter returns an io.Writer whose Write calls send with each buffer.
// send must copy or fully consume the bytes before returning, which the gRPC
// generated SendMsg does (it marshals synchronously).
func NewFrameWriter(ctx context.Context, send func(data []byte) error) *FrameWriter {
	return &FrameWriter{ctx: ctx, send: send}
}

// Write sends p as a single frame, returning early if the context is cancelled.
func (w *FrameWriter) Write(p []byte) (int, error) {
	if err := w.ctx.Err(); err != nil {
		return 0, err
	}
	if len(p) == 0 {
		return 0, nil
	}
	if err := w.send(p); err != nil {
		return 0, err
	}
	return len(p), nil
}

// FrameReader turns a per-frame receive function into an io.Reader.
//
// recv is called repeatedly to pull frames; it must return (nil, io.EOF) when
// the stream ends. The returned reader is backed by an io.Pipe, so reads block
// until data is available and writes (in the producer goroutine) block until
// the consumer reads — providing natural backpressure.
func FrameReader(ctx context.Context, recv func() ([]byte, error)) io.ReadCloser {
	pr, pw := io.Pipe()
	go func() {
		for {
			if err := ctx.Err(); err != nil {
				pw.CloseWithError(err)
				return
			}
			data, err := recv()
			if err != nil {
				if err == io.EOF {
					pw.Close()
				} else {
					pw.CloseWithError(err)
				}
				return
			}
			if len(data) == 0 {
				continue
			}
			if _, werr := pw.Write(data); werr != nil {
				// Consumer side closed (e.g. cancelled); stop producing.
				return
			}
		}
	}()
	return pr
}
