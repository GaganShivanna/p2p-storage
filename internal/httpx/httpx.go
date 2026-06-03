// Package httpx holds small HTTP helpers shared by the service entrypoints:
// metrics serving, graceful startup/shutdown, and logger construction.
package httpx

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Logger returns a JSON slog.Logger tagged with the given service name and
// installs it as the default logger.
func Logger(service string, attrs ...any) *slog.Logger {
	base := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	logger := base.With(append([]any{"service", service}, attrs...)...)
	slog.SetDefault(logger)
	return logger
}

// Addr formats a ":port" listen address.
func Addr(port int) string { return fmt.Sprintf(":%d", port) }

// MetricsHandler serves Prometheus metrics on GET /metrics.
func MetricsHandler() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.Handler())
	return mux
}

// Serve runs srv in the background, logging any non-graceful error. It returns
// immediately; use Shutdown (or share a context) to stop it.
func Serve(srv *http.Server, name string, logger *slog.Logger) {
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("server error", "server", name, "error", err)
		}
	}()
}

// Shutdown gracefully drains the given servers with a bounded timeout.
func Shutdown(timeout time.Duration, servers ...*http.Server) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	for _, s := range servers {
		_ = s.Shutdown(ctx)
	}
}
