// Command peer runs a single P2P storage peer node.
//
// A peer owns a content-addressable chunk store on local disk and exposes an
// HTTP API to store and retrieve chunks. Chunk payloads are always streamed
// (io.Copy under the hood), so memory use is O(1) regardless of chunk size. A
// separate port serves Prometheus metrics.
//
// Usage:
//
//	peer --id peer-1 --port 8080 --metadata-addr localhost:7000 --data-dir ./data/peer-1
package main

import (
	"context"
	"encoding/json"
	"flag"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/GaganShivanna/p2p-storage/internal/httpx"
	"github.com/GaganShivanna/p2p-storage/internal/metadata"
	"github.com/GaganShivanna/p2p-storage/internal/metrics"
	"github.com/GaganShivanna/p2p-storage/internal/networking"
	"github.com/GaganShivanna/p2p-storage/internal/storage"
	"github.com/GaganShivanna/p2p-storage/proto/p2ppb"
	"google.golang.org/grpc"
)

func main() {
	var (
		id           = flag.String("id", "peer-1", "unique peer identifier")
		port         = flag.Int("port", 8080, "HTTP API port for chunk transfer")
		grpcPort     = flag.Int("grpc-port", 8090, "gRPC PeerService port for streaming transfer")
		metricsPort  = flag.Int("metrics-port", 9090, "Prometheus metrics port")
		metadataAddr = flag.String("metadata-addr", "http://localhost:7000", "metadata service base URL")
		advertise    = flag.String("advertise-addr", "", "HTTP address other nodes use to reach this peer (default http://localhost:<port>)")
		advertiseGRPC = flag.String("advertise-grpc", "", "gRPC host:port advertised to peers (default localhost:<grpc-port>)")
		dataDir      = flag.String("data-dir", "./data", "directory for chunk storage")
	)
	flag.Parse()

	logger := httpx.Logger("peer", "peer_id", *id)

	store, err := storage.NewDiskStore(*dataDir)
	if err != nil {
		logger.Error("failed to init storage", "error", err)
		os.Exit(1)
	}
	advertiseAddr := *advertise
	if advertiseAddr == "" {
		advertiseAddr = "http://localhost" + httpx.Addr(*port)
	}
	grpcAddr := *advertiseGRPC
	if grpcAddr == "" {
		grpcAddr = "localhost" + httpx.Addr(*grpcPort)
	}
	logger.Info("storage ready", "data_dir", *dataDir, "metadata_addr", *metadataAddr)

	srv := &peerServer{id: *id, store: store, log: logger}

	// Root context cancelled on SIGINT/SIGTERM drives graceful shutdown.
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	mdClient := metadata.NewClient(*metadataAddr)
	go runHeartbeat(ctx, mdClient, metadata.PeerInfo{ID: *id, Addr: advertiseAddr, GRPCAddr: grpcAddr}, store, logger)

	// gRPC streaming transport (Phase 2 chunk transfer path).
	grpcSrv := grpc.NewServer()
	p2ppb.RegisterPeerServiceServer(grpcSrv, networking.NewPeerServer(*id, store, logger))
	grpcLis, err := net.Listen("tcp", httpx.Addr(*grpcPort))
	if err != nil {
		logger.Error("failed to listen for gRPC", "error", err)
		os.Exit(1)
	}
	go func() {
		if serr := grpcSrv.Serve(grpcLis); serr != nil {
			logger.Error("grpc server error", "error", serr)
		}
	}()

	apiSrv := &http.Server{Addr: httpx.Addr(*port), Handler: srv.routes()}
	metricsSrv := &http.Server{Addr: httpx.Addr(*metricsPort), Handler: httpx.MetricsHandler()}

	httpx.Serve(apiSrv, "api", logger)
	httpx.Serve(metricsSrv, "metrics", logger)
	logger.Info("peer started", "api_port", *port, "grpc_port", *grpcPort, "metrics_port", *metricsPort, "advertise", advertiseAddr, "grpc_addr", grpcAddr)

	<-ctx.Done()
	logger.Info("shutdown signal received, draining connections")
	grpcSrv.GracefulStop()
	httpx.Shutdown(10*time.Second, apiSrv, metricsSrv)
	logger.Info("peer stopped")
}

// runHeartbeat registers this peer with the metadata service immediately and
// then every 5s, matching the heartbeat cadence in CLAUDE.md. After three
// consecutive failures it logs a warning that the peer may be isolated; the
// loop keeps trying so the peer recovers automatically when metadata returns.
//
// After each (re)registration it re-announces the chunks it holds, so a peer
// that restarts — or whose record was evicted while it was unreachable — is
// re-associated with its chunks in the metadata index. This is what lets the
// system recover replica locations across restarts.
func runHeartbeat(ctx context.Context, c *metadata.Client, info metadata.PeerInfo, store *storage.DiskStore, logger *slog.Logger) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	var failures int
	announced := false
	beat := func() {
		hbCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		if err := c.RegisterPeer(hbCtx, info); err != nil {
			failures++
			announced = false // force re-announce once we recover
			if failures >= 3 {
				logger.Warn("heartbeat failing — peer may be isolated", "failures", failures, "error", err)
			}
			return
		}
		if failures > 0 {
			logger.Info("heartbeat recovered", "after_failures", failures)
		}
		failures = 0
		if !announced {
			announceInventory(ctx, c, info.ID, store, logger)
			announced = true
		}
	}

	beat() // register on startup
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			beat()
		}
	}
}

// announceInventory records every locally stored chunk with the metadata
// service so this peer is listed as a holder. Best-effort: failures are logged
// and retried on the next (re)announcement.
func announceInventory(ctx context.Context, c *metadata.Client, id string, store *storage.DiskStore, logger *slog.Logger) {
	hashes, err := store.List()
	if err != nil {
		logger.Error("listing chunks for announcement failed", "error", err)
		return
	}
	if len(hashes) == 0 {
		return
	}
	annCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var recorded int
	for _, h := range hashes {
		if err := c.RecordChunk(annCtx, h, id); err != nil {
			logger.Error("announcing chunk failed", "hash", h, "error", err)
			continue
		}
		recorded++
	}
	logger.Info("announced chunk inventory", "chunks", recorded)
}

// peerServer holds the dependencies shared by the HTTP handlers.
type peerServer struct {
	id    string
	store *storage.DiskStore
	log   *slog.Logger
}

// routes wires the peer's HTTP API.
func (s *peerServer) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /chunk", s.handleStore)
	mux.HandleFunc("GET /chunk/{hash}", s.handleGet)
	mux.HandleFunc("GET /chunks", s.handleList)
	mux.HandleFunc("GET /healthz", s.handleHealth)
	return mux
}

// handleStore ingests a chunk from the request body. The body is streamed
// straight to disk while its SHA-256 is computed; the resulting content hash is
// returned to the caller.
func (s *peerServer) handleStore(w http.ResponseWriter, r *http.Request) {
	hash, size, err := s.store.WriteAuto(r.Context(), r.Body)
	if err != nil {
		metrics.FailedTransfers.WithLabelValues("store").Inc()
		s.log.Error("store failed", "error", err)
		http.Error(w, "store failed", http.StatusInternalServerError)
		return
	}
	metrics.ThroughputBytes.WithLabelValues(metrics.DirectionUpload, s.id).Add(float64(size))
	s.log.Info("chunk stored", "hash", hash, "size", size)

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	_ = json.NewEncoder(w).Encode(storage.Chunk{Hash: hash, Size: size})
}

// handleGet streams a chunk back to the caller by hash.
func (s *peerServer) handleGet(w http.ResponseWriter, r *http.Request) {
	hash := r.PathValue("hash")
	if !storage.ValidHash(hash) {
		http.Error(w, "invalid hash", http.StatusBadRequest)
		return
	}
	if !s.store.Has(hash) {
		http.Error(w, "chunk not found", http.StatusNotFound)
		return
	}
	start := time.Now()
	w.Header().Set("Content-Type", "application/octet-stream")
	if err := s.store.Read(r.Context(), hash, w); err != nil {
		// Headers may already be sent; just record and log.
		metrics.FailedTransfers.WithLabelValues("read").Inc()
		s.log.Error("read failed", "hash", hash, "error", err)
		return
	}
	metrics.TransferLatency.WithLabelValues(metrics.DirectionDownload).Observe(time.Since(start).Seconds())
	s.log.Info("chunk served", "hash", hash)
}

// handleList returns all chunk hashes held by this peer.
func (s *peerServer) handleList(w http.ResponseWriter, r *http.Request) {
	hashes, err := s.store.List()
	if err != nil {
		http.Error(w, "list failed", http.StatusInternalServerError)
		return
	}
	if hashes == nil {
		hashes = []string{}
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"peer_id": s.id, "chunks": hashes})
}

// handleHealth is a liveness probe.
func (s *peerServer) handleHealth(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]string{"status": "ok", "peer_id": s.id})
}
