// Package storage implements the content-addressable chunk storage engine.
//
// Chunks are identified by the SHA-256 hash of their contents (content
// addressing). The same bytes always map to the same chunk ID, which gives us
// deduplication for free: writing identical data twice only stores it once.
//
// On disk, chunks are sharded by the first four hex characters of their hash to
// avoid putting millions of files in a single directory (a filesystem hotspot).
package storage

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"path/filepath"
)

// DefaultChunkSize is the default size of a single chunk (1 MiB).
//
// Files larger than this are split into multiple chunks by the gateway. The
// value is exported so callers and tests share a single source of truth; the
// peer accepts arbitrary chunk sizes, so this is only a chunking hint.
const DefaultChunkSize = 1 << 20 // 1 MiB

// Chunk is the metadata describing a single content-addressable chunk.
//
// It deliberately does not hold the chunk bytes: payloads always flow through
// io.Reader/io.Writer so that we never buffer a full chunk in memory.
type Chunk struct {
	// Hash is the lowercase hex-encoded SHA-256 of the chunk contents and
	// doubles as the chunk's unique ID.
	Hash string `json:"hash"`
	// Size is the chunk length in bytes.
	Size int64 `json:"size"`
}

// HashBytes returns the lowercase hex-encoded SHA-256 of b.
//
// This is a convenience for small in-memory payloads (e.g. tests). For chunks
// arriving over the network, prefer HashReader so the data is never fully
// buffered.
func HashBytes(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// HashReader streams r through a SHA-256 hasher and returns the hex digest and
// the number of bytes read.
//
// It uses io.Copy, which streams with a fixed internal buffer, so memory usage
// is O(1) regardless of how much data r yields.
func HashReader(r io.Reader) (hash string, size int64, err error) {
	h := sha256.New()
	n, err := io.Copy(h, r)
	if err != nil {
		return "", 0, fmt.Errorf("hashing reader: %w", err)
	}
	return hex.EncodeToString(h.Sum(nil)), n, nil
}

// ValidHash reports whether s is a well-formed SHA-256 hex digest: exactly 64
// lowercase hex characters. It is used to reject malformed chunk IDs before
// they are turned into filesystem paths.
func ValidHash(s string) bool {
	if len(s) != sha256.Size*2 {
		return false
	}
	for _, c := range s {
		switch {
		case c >= '0' && c <= '9':
		case c >= 'a' && c <= 'f':
		default:
			return false
		}
	}
	return true
}

// ChunkPath returns the on-disk path for a chunk hash under dataDir.
//
// It shards by the first four hex characters to avoid filesystem hotspots:
// hash "abc123..." maps to "<dataDir>/ab/c1/abc123...". The hash is assumed to
// be valid (see ValidHash); callers must validate untrusted input first.
func ChunkPath(dataDir, hash string) string {
	return filepath.Join(dataDir, hash[0:2], hash[2:4], hash)
}
