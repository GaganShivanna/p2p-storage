package storage

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"testing"
)

// newTestStore returns a DiskStore rooted at a per-test temp dir.
func newTestStore(t *testing.T) *DiskStore {
	t.Helper()
	s, err := NewDiskStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewDiskStore: %v", err)
	}
	return s
}

// putChunk writes data and returns its hash, failing the test on error.
func putChunk(t *testing.T, s *DiskStore, data []byte) string {
	t.Helper()
	hash := HashBytes(data)
	if err := s.Write(context.Background(), hash, bytes.NewReader(data)); err != nil {
		t.Fatalf("Write: %v", err)
	}
	return hash
}

func TestDiskStoreWriteReadRoundTrip(t *testing.T) {
	tests := []struct {
		name string
		data []byte
	}{
		{"empty", []byte{}},
		{"small", []byte("hello world")},
		{"binary", bytes.Repeat([]byte{0x00, 0xff, 0x7f}, 1000)},
		{"larger than copy buffer", bytes.Repeat([]byte("x"), 1<<20)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := newTestStore(t)
			hash := putChunk(t, s, tt.data)

			if !s.Has(hash) {
				t.Fatalf("Has(%s) = false after write", hash)
			}

			var buf bytes.Buffer
			if err := s.Read(context.Background(), hash, &buf); err != nil {
				t.Fatalf("Read: %v", err)
			}
			if !bytes.Equal(buf.Bytes(), tt.data) {
				t.Errorf("round-trip mismatch: got %d bytes, want %d", buf.Len(), len(tt.data))
			}
		})
	}
}

func TestDiskStoreHashMismatch(t *testing.T) {
	s := newTestStore(t)
	// Claim a hash that does not match the data.
	wrong := HashBytes([]byte("something else"))
	err := s.Write(context.Background(), wrong, strings.NewReader("actual data"))
	if !errors.Is(err, ErrHashMismatch) {
		t.Fatalf("Write with wrong hash: got %v, want ErrHashMismatch", err)
	}
	if s.Has(wrong) {
		t.Error("chunk should not be stored after hash mismatch")
	}
}

func TestDiskStoreDedupe(t *testing.T) {
	s := newTestStore(t)
	data := []byte("dedupe me")
	hash := putChunk(t, s, data)
	// Second write of identical content must succeed as a no-op.
	if err := s.Write(context.Background(), hash, bytes.NewReader(data)); err != nil {
		t.Fatalf("second Write: %v", err)
	}
	list, err := s.List()
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(list) != 1 {
		t.Errorf("expected 1 chunk after dedupe, got %d", len(list))
	}
}

func TestDiskStoreReadMissing(t *testing.T) {
	s := newTestStore(t)
	missing := HashBytes([]byte("never written"))
	err := s.Read(context.Background(), missing, io.Discard)
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("Read missing: got %v, want ErrNotFound", err)
	}
}

func TestDiskStoreDelete(t *testing.T) {
	s := newTestStore(t)
	hash := putChunk(t, s, []byte("delete me"))

	if err := s.Delete(hash); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if s.Has(hash) {
		t.Error("chunk still present after Delete")
	}
	if err := s.Delete(hash); !errors.Is(err, ErrNotFound) {
		t.Errorf("second Delete: got %v, want ErrNotFound", err)
	}
}

func TestDiskStoreListMultiple(t *testing.T) {
	s := newTestStore(t)
	want := map[string]bool{}
	for _, d := range [][]byte{[]byte("a"), []byte("b"), []byte("c")} {
		want[putChunk(t, s, d)] = true
	}
	list, err := s.List()
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(list) != len(want) {
		t.Fatalf("List returned %d, want %d", len(list), len(want))
	}
	for _, h := range list {
		if !want[h] {
			t.Errorf("unexpected hash in list: %s", h)
		}
	}
}

func TestDiskStoreWriteAuto(t *testing.T) {
	s := newTestStore(t)
	data := bytes.Repeat([]byte("content-addressed "), 5000)

	hash, size, err := s.WriteAuto(context.Background(), bytes.NewReader(data))
	if err != nil {
		t.Fatalf("WriteAuto: %v", err)
	}
	if hash != HashBytes(data) {
		t.Errorf("WriteAuto hash = %s, want %s", hash, HashBytes(data))
	}
	if size != int64(len(data)) {
		t.Errorf("WriteAuto size = %d, want %d", size, len(data))
	}

	var buf bytes.Buffer
	if err := s.Read(context.Background(), hash, &buf); err != nil {
		t.Fatalf("Read: %v", err)
	}
	if !bytes.Equal(buf.Bytes(), data) {
		t.Error("WriteAuto round-trip mismatch")
	}
}

func TestDiskStoreWriteCancelled(t *testing.T) {
	s := newTestStore(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // cancel before writing
	data := []byte("should not be written")
	err := s.Write(ctx, HashBytes(data), bytes.NewReader(data))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Write with cancelled ctx: got %v, want context.Canceled", err)
	}
}
