package storage

import (
	"context"
	"io"
)

// ctxReader wraps an io.Reader and aborts with the context's error as soon as
// the context is cancelled. It checks before each Read so that an in-flight
// transfer stops promptly when the caller cancels (e.g. mid-transfer
// cancellation requirement).
type ctxReader struct {
	ctx context.Context
	r   io.Reader
}

// cancelReader returns r wrapped so that Read returns ctx.Err() once ctx is
// done. The context is checked on every Read call between buffer copies, which
// is the natural granularity io.Copy operates at.
func cancelReader(ctx context.Context, r io.Reader) io.Reader {
	return &ctxReader{ctx: ctx, r: r}
}

// Read implements io.Reader, returning the context error if cancelled.
func (c *ctxReader) Read(p []byte) (int, error) {
	if err := c.ctx.Err(); err != nil {
		return 0, err
	}
	return c.r.Read(p)
}
