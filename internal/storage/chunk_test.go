package storage

import (
	"bytes"
	"path/filepath"
	"strings"
	"testing"
)

func TestHashBytes(t *testing.T) {
	tests := []struct {
		name string
		in   []byte
		want string
	}{
		{
			name: "empty",
			in:   []byte{},
			want: "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
		},
		{
			name: "abc",
			in:   []byte("abc"),
			want: "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := HashBytes(tt.in); got != tt.want {
				t.Fatalf("HashBytes(%q) = %s, want %s", tt.in, got, tt.want)
			}
		})
	}
}

func TestHashReaderMatchesHashBytes(t *testing.T) {
	data := []byte("the quick brown fox")
	want := HashBytes(data)
	got, size, err := HashReader(bytes.NewReader(data))
	if err != nil {
		t.Fatalf("HashReader returned error: %v", err)
	}
	if got != want {
		t.Errorf("HashReader = %s, want %s", got, want)
	}
	if size != int64(len(data)) {
		t.Errorf("HashReader size = %d, want %d", size, len(data))
	}
}

func TestValidHash(t *testing.T) {
	valid := HashBytes([]byte("abc"))
	tests := []struct {
		name string
		in   string
		want bool
	}{
		{"valid", valid, true},
		{"too short", "abc123", false},
		{"uppercase", strings.ToUpper(valid), false},
		{"non-hex", strings.Repeat("g", 64), false},
		{"empty", "", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := ValidHash(tt.in); got != tt.want {
				t.Errorf("ValidHash(%q) = %v, want %v", tt.in, got, tt.want)
			}
		})
	}
}

func TestChunkPath(t *testing.T) {
	hash := "abc123def456abc123def456abc123def456abc123def456abc123def4561234"
	want := filepath.Join("/data", "ab", "c1", hash)
	if got := ChunkPath("/data", hash); got != want {
		t.Errorf("ChunkPath = %s, want %s", got, want)
	}
}
