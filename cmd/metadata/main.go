// Command metadata runs the metadata service: the cluster's registry of peers
// and the chunk-to-peer mapping.
//
// Phase 1 uses an in-memory store (internal/metadata.MemStore) exposed over a
// small JSON HTTP API. Redis/PostgreSQL backends replace the store in later
// phases without changing this entrypoint.
//
// Usage:
//
//	metadata --port 7000 --metrics-port 9092
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"os/signal"
	"syscall"
	"time"

	"github.com/GaganShivanna/p2p-storage/internal/httpx"
	"github.com/GaganShivanna/p2p-storage/internal/metadata"
	"github.com/GaganShivanna/p2p-storage/internal/metrics"
)

func main() {
	var (
		port        = flag.Int("port", 7000, "HTTP API port")
		metricsPort = flag.Int("metrics-port", 9092, "Prometheus metrics port")
	)
	flag.Parse()

	logger := httpx.Logger("metadata")
	store := metadata.NewMemStore()
	svc := &metaServer{store: store, log: logger}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	apiSrv := &http.Server{Addr: httpx.Addr(*port), Handler: svc.routes()}
	metricsSrv := &http.Server{Addr: httpx.Addr(*metricsPort), Handler: httpx.MetricsHandler()}

	// Keep the active-peers gauge fresh in the background.
	go svc.trackActivePeers(ctx)
	// Periodically evict peers that have stopped heartbeating.
	go svc.reapDeadPeers(ctx, store)

	httpx.Serve(apiSrv, "api", logger)
	httpx.Serve(metricsSrv, "metrics", logger)
	logger.Info("metadata service started", "api_port", *port, "metrics_port", *metricsPort)

	<-ctx.Done()
	logger.Info("shutdown signal received, draining connections")
	httpx.Shutdown(10*time.Second, apiSrv, metricsSrv)
	logger.Info("metadata service stopped")
}

// metaServer holds the HTTP handler dependencies.
type metaServer struct {
	store metadata.MetadataStore
	log   *slog.Logger
}

// routes wires the metadata HTTP API.
func (s *metaServer) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /peers", s.handleRegisterPeer)
	mux.HandleFunc("GET /peers", s.handleHealthyPeers)
	mux.HandleFunc("DELETE /peers/{id}", s.handleRemovePeer)
	mux.HandleFunc("POST /chunks/{hash}/peers/{peerID}", s.handleRecordChunk)
	mux.HandleFunc("GET /chunks/{hash}/peers", s.handleGetPeersForChunk)
	mux.HandleFunc("GET /chunks", s.handleAllChunks)
	mux.HandleFunc("GET /healthz", s.handleHealth)
	return mux
}

// handleRegisterPeer registers or refreshes a peer (a heartbeat).
func (s *metaServer) handleRegisterPeer(w http.ResponseWriter, r *http.Request) {
	var peer metadata.PeerInfo
	if err := json.NewDecoder(r.Body).Decode(&peer); err != nil {
		http.Error(w, "invalid body", http.StatusBadRequest)
		return
	}
	if err := s.store.RegisterPeer(peer); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// handleHealthyPeers lists peers seen within the health TTL.
func (s *metaServer) handleHealthyPeers(w http.ResponseWriter, r *http.Request) {
	peers, err := s.store.HealthyPeers()
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusOK, peers)
}

// handleRemovePeer deregisters a peer.
func (s *metaServer) handleRemovePeer(w http.ResponseWriter, r *http.Request) {
	if err := s.store.RemovePeer(r.PathValue("id")); err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// handleRecordChunk records that a peer holds a chunk.
func (s *metaServer) handleRecordChunk(w http.ResponseWriter, r *http.Request) {
	if err := s.store.RecordChunk(r.PathValue("hash"), r.PathValue("peerID")); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// handleGetPeersForChunk lists healthy peers holding a chunk.
func (s *metaServer) handleGetPeersForChunk(w http.ResponseWriter, r *http.Request) {
	peers, err := s.store.GetPeersForChunk(r.PathValue("hash"))
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusOK, peers)
}

// handleAllChunks returns the replication status of every known chunk.
func (s *metaServer) handleAllChunks(w http.ResponseWriter, r *http.Request) {
	chunks, err := s.store.AllChunks()
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusOK, chunks)
}

// handleHealth is a liveness probe.
func (s *metaServer) handleHealth(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// reapDeadPeers periodically evicts peers that have missed their heartbeat
// window so the registry reflects reality and under-replicated chunks surface.
func (s *metaServer) reapDeadPeers(ctx context.Context, store *metadata.MemStore) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if removed := store.ReapDeadPeers(); len(removed) > 0 {
				s.log.Warn("evicted dead peers", "peers", removed)
			}
		}
	}
}

// trackActivePeers periodically refreshes the active-peers gauge.
func (s *metaServer) trackActivePeers(ctx context.Context) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if peers, err := s.store.HealthyPeers(); err == nil {
				metrics.ActivePeers.Set(float64(len(peers)))
			}
		}
	}
}

// writeJSON encodes v as a JSON response with the given status code.
func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(v); err != nil && !errors.Is(err, http.ErrHandlerTimeout) {
		slog.Default().Error("encode response", "error", err)
	}
}
