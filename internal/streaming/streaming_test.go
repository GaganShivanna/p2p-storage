package streaming

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"
)

func TestFrameWriterSendsBuffers(t *testing.T) {
	var got [][]byte
	w := NewFrameWriter(context.Background(), func(data []byte) error {
		// Copy: io.Copy reuses its buffer across Writes.
		got = append(got, append([]byte(nil), data...))
		return nil
	})
	src := bytes.Repeat([]byte("a"), DefaultFrameSize*2+100)
	n, err := io.Copy(w, bytes.NewReader(src))
	if err != nil {
		t.Fatalf("io.Copy: %v", err)
	}
	if n != int64(len(src)) {
		t.Fatalf("copied %d, want %d", n, len(src))
	}
	var total int
	for _, f := range got {
		total += len(f)
	}
	if total != len(src) {
		t.Errorf("frames totalled %d bytes, want %d", total, len(src))
	}
}

func TestFrameWriterCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	w := NewFrameWriter(ctx, func([]byte) error { return nil })
	if _, err := w.Write([]byte("x")); !errors.Is(err, context.Canceled) {
		t.Fatalf("Write after cancel: got %v, want context.Canceled", err)
	}
}

func TestFrameReaderReassembles(t *testing.T) {
	frames := [][]byte{[]byte("hello "), []byte("p2p "), []byte("world")}
	i := 0
	r := FrameReader(context.Background(), func() ([]byte, error) {
		if i >= len(frames) {
			return nil, io.EOF
		}
		f := frames[i]
		i++
		return f, nil
	})
	defer r.Close()

	out, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if string(out) != "hello p2p world" {
		t.Errorf("got %q", out)
	}
}

func TestFrameReaderPropagatesError(t *testing.T) {
	boom := errors.New("recv failed")
	r := FrameReader(context.Background(), func() ([]byte, error) {
		return nil, boom
	})
	defer r.Close()
	if _, err := io.ReadAll(r); !errors.Is(err, boom) {
		t.Fatalf("got %v, want %v", err, boom)
	}
}
