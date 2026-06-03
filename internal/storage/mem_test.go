package storage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"os"
	"runtime"
	"strconv"
	"testing"
)

// repeatReader yields a fixed pattern up to limit bytes without allocating per
// read, so a large transfer can be simulated cheaply (no /dev/urandom, no big
// backing buffer).
type repeatReader struct {
	pattern []byte
	off     int
	remain  int64
}

func (r *repeatReader) Read(p []byte) (int, error) {
	if r.remain <= 0 {
		return 0, io.EOF
	}
	n := 0
	for n < len(p) && r.remain > 0 {
		c := copy(p[n:], r.pattern[r.off:])
		n += c
		r.off = (r.off + c) % len(r.pattern)
		r.remain -= int64(c)
	}
	return n, nil
}

// benchBytes returns the transfer size for the memory test, overridable via
// BENCH_SIZE_MB (default 128 MiB). Set BENCH_SIZE_MB=1024 to validate the 1 GB
// claim in CLAUDE.md.
func benchBytes(t *testing.T) int64 {
	mb := int64(128)
	if v := os.Getenv("BENCH_SIZE_MB"); v != "" {
		if parsed, err := strconv.ParseInt(v, 10, 64); err == nil && parsed > 0 {
			mb = parsed
		}
	}
	return mb << 20
}

// totalAllocDelta runs fn and returns how many bytes were allocated during it
// (cumulative, via TotalAlloc), which is independent of GC timing.
func totalAllocDelta(fn func()) uint64 {
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	fn()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

// TestStreamingUsesConstantMemory proves the core Phase 2 claim: the io.Pipe /
// io.Copy streaming write allocates a near-constant amount regardless of file
// size, while the naive buffered approach allocates proportionally to the file.
func TestStreamingUsesConstantMemory(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping memory benchmark in -short mode")
	}
	size := benchBytes(t)
	pattern := bytes.Repeat([]byte("distributed-p2p-storage"), 64)

	// Streaming path (production): bytes flow through a 32 KiB io.Copy buffer.
	s := newTestStore(t)
	streamAlloc := totalAllocDelta(func() {
		r := &repeatReader{pattern: pattern, remain: size}
		if _, _, err := s.WriteAuto(context.Background(), r); err != nil {
			t.Fatalf("WriteAuto: %v", err)
		}
	})

	// Buffered path (anti-pattern we avoid): read the whole stream into memory
	// before hashing/writing. Allocates O(N).
	bufferAlloc := totalAllocDelta(func() {
		r := &repeatReader{pattern: pattern, remain: size}
		data, err := io.ReadAll(r) // the exact thing CLAUDE.md forbids
		if err != nil {
			t.Fatalf("ReadAll: %v", err)
		}
		sum := sha256.Sum256(data)
		_ = hex.EncodeToString(sum[:])
	})

	t.Logf("transfer size:   %d MiB", size>>20)
	t.Logf("streaming alloc: %.2f MiB", float64(streamAlloc)/(1<<20))
	t.Logf("buffered alloc:  %.2f MiB", float64(bufferAlloc)/(1<<20))

	// Streaming must stay well under the transfer size (constant, not linear).
	if streamAlloc >= uint64(size)/4 {
		t.Errorf("streaming allocated %d bytes for a %d byte transfer; expected ~constant", streamAlloc, size)
	}
	// Buffered must allocate on the order of the file size, confirming the
	// contrast that motivates the streaming design.
	if bufferAlloc < uint64(size) {
		t.Errorf("buffered allocated only %d bytes for %d; expected >= file size", bufferAlloc, size)
	}
}
