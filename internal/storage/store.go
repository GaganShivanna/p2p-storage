package storage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

// ErrNotFound is returned by Read and Delete when a chunk does not exist.
var ErrNotFound = errors.New("chunk not found")

// ErrHashMismatch is returned by Write when the data streamed in does not hash
// to the expected chunk ID. This protects the content-addressable invariant:
// the chunk's bytes must always match its hash.
var ErrHashMismatch = errors.New("chunk hash mismatch")

// ChunkStore is the storage engine contract used across the system.
//
// Implementations must stream data through the supplied io.Reader/io.Writer
// and never buffer a whole chunk in memory, so that arbitrarily large chunks
// can be handled with O(1) memory.
type ChunkStore interface {
	// Write stores the data from r under the given content hash. It must
	// verify that the streamed bytes hash to that value and return
	// ErrHashMismatch otherwise. Writing an existing chunk is a no-op
	// (deduplication).
	Write(ctx context.Context, hash string, r io.Reader) error
	// Read streams the chunk identified by hash to w. It returns ErrNotFound
	// if the chunk is absent.
	Read(ctx context.Context, hash string, w io.Writer) error
	// Has reports whether the chunk is present without reading it.
	Has(hash string) bool
	// Delete removes the chunk, returning ErrNotFound if it does not exist.
	Delete(hash string) error
	// List returns the hashes of all stored chunks.
	List() ([]string, error)
}

// DiskStore is a filesystem-backed ChunkStore.
//
// Chunks live under a sharded directory layout (see ChunkPath). Writes are
// streamed to a temporary file and atomically renamed into place, so a crash
// mid-write never leaves a partial chunk visible under its final hash.
type DiskStore struct {
	dataDir string
}

// compile-time assertion that DiskStore satisfies ChunkStore.
var _ ChunkStore = (*DiskStore)(nil)

// NewDiskStore creates a DiskStore rooted at dataDir, creating the directory
// (and a tmp/ subdirectory used for atomic writes) if necessary.
func NewDiskStore(dataDir string) (*DiskStore, error) {
	if dataDir == "" {
		return nil, errors.New("storage: dataDir must not be empty")
	}
	if err := os.MkdirAll(filepath.Join(dataDir, "tmp"), 0o755); err != nil {
		return nil, fmt.Errorf("creating data dir: %w", err)
	}
	return &DiskStore{dataDir: dataDir}, nil
}

// Write streams r to disk under hash, verifying integrity as it goes.
//
// The data is hashed while being copied (no second pass, no full-file buffer).
// If the computed digest does not match hash the temp file is discarded and
// ErrHashMismatch is returned. If the chunk already exists the write is skipped.
func (s *DiskStore) Write(ctx context.Context, hash string, r io.Reader) error {
	if !ValidHash(hash) {
		return fmt.Errorf("storage: invalid hash %q", hash)
	}
	if s.Has(hash) {
		return nil // already stored — dedupe
	}

	final := ChunkPath(s.dataDir, hash)
	if err := os.MkdirAll(filepath.Dir(final), 0o755); err != nil {
		return fmt.Errorf("creating shard dir: %w", err)
	}

	tmp, err := os.CreateTemp(filepath.Join(s.dataDir, "tmp"), "chunk-*")
	if err != nil {
		return fmt.Errorf("creating temp file: %w", err)
	}
	tmpName := tmp.Name()
	// Best-effort cleanup if we bail out before the rename succeeds.
	defer func() {
		tmp.Close()
		os.Remove(tmpName)
	}()

	// Tee the stream into a hasher so we verify content while writing once.
	h := sha256.New()
	if _, err := io.Copy(tmp, io.TeeReader(cancelReader(ctx, r), h)); err != nil {
		return fmt.Errorf("writing chunk %s: %w", hash, err)
	}
	if err := tmp.Sync(); err != nil {
		return fmt.Errorf("syncing chunk %s: %w", hash, err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("closing chunk %s: %w", hash, err)
	}

	if got := hex.EncodeToString(h.Sum(nil)); got != hash {
		return fmt.Errorf("%w: expected %s, got %s", ErrHashMismatch, hash, got)
	}

	if err := os.Rename(tmpName, final); err != nil {
		return fmt.Errorf("committing chunk %s: %w", hash, err)
	}
	return nil
}

// WriteAuto streams r to disk, computing its SHA-256 as it goes, and returns
// the resulting content hash and byte count. This is the ingestion primitive
// for content addressing: the chunk ID is derived from the data rather than
// supplied by the caller. Memory usage is O(1) — the data is hashed and written
// in a single streaming pass through a temp file that is atomically renamed
// into place.
func (s *DiskStore) WriteAuto(ctx context.Context, r io.Reader) (hash string, size int64, err error) {
	tmp, err := os.CreateTemp(filepath.Join(s.dataDir, "tmp"), "chunk-*")
	if err != nil {
		return "", 0, fmt.Errorf("creating temp file: %w", err)
	}
	tmpName := tmp.Name()
	committed := false
	defer func() {
		tmp.Close()
		if !committed {
			os.Remove(tmpName)
		}
	}()

	h := sha256.New()
	n, err := io.Copy(tmp, io.TeeReader(cancelReader(ctx, r), h))
	if err != nil {
		return "", 0, fmt.Errorf("writing chunk: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		return "", 0, fmt.Errorf("syncing chunk: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return "", 0, fmt.Errorf("closing chunk: %w", err)
	}

	hash = hex.EncodeToString(h.Sum(nil))
	final := ChunkPath(s.dataDir, hash)
	if _, statErr := os.Stat(final); statErr == nil {
		return hash, n, nil // already stored — dedupe, temp cleaned up by defer
	}
	if err := os.MkdirAll(filepath.Dir(final), 0o755); err != nil {
		return "", 0, fmt.Errorf("creating shard dir: %w", err)
	}
	if err := os.Rename(tmpName, final); err != nil {
		return "", 0, fmt.Errorf("committing chunk: %w", err)
	}
	committed = true
	return hash, n, nil
}

// Read streams the chunk to w using io.Copy, which never loads the full chunk
// into memory.
func (s *DiskStore) Read(ctx context.Context, hash string, w io.Writer) error {
	if !ValidHash(hash) {
		return fmt.Errorf("storage: invalid hash %q", hash)
	}
	f, err := os.Open(ChunkPath(s.dataDir, hash))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("%w: %s", ErrNotFound, hash)
		}
		return fmt.Errorf("opening chunk %s: %w", hash, err)
	}
	defer f.Close()

	if _, err := io.Copy(w, cancelReader(ctx, f)); err != nil {
		return fmt.Errorf("reading chunk %s: %w", hash, err)
	}
	return nil
}

// Has reports whether the chunk exists on disk.
func (s *DiskStore) Has(hash string) bool {
	if !ValidHash(hash) {
		return false
	}
	_, err := os.Stat(ChunkPath(s.dataDir, hash))
	return err == nil
}

// Delete removes a chunk from disk, returning ErrNotFound if absent.
func (s *DiskStore) Delete(hash string) error {
	if !ValidHash(hash) {
		return fmt.Errorf("storage: invalid hash %q", hash)
	}
	err := os.Remove(ChunkPath(s.dataDir, hash))
	if errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("%w: %s", ErrNotFound, hash)
	}
	if err != nil {
		return fmt.Errorf("deleting chunk %s: %w", hash, err)
	}
	return nil
}

// List walks the shard tree and returns every stored chunk hash. The tmp/
// staging directory is skipped.
func (s *DiskStore) List() ([]string, error) {
	var hashes []string
	tmpDir := filepath.Join(s.dataDir, "tmp")
	err := filepath.WalkDir(s.dataDir, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if path == tmpDir {
				return filepath.SkipDir
			}
			return nil
		}
		if name := d.Name(); ValidHash(name) {
			hashes = append(hashes, name)
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("listing chunks: %w", err)
	}
	return hashes, nil
}
