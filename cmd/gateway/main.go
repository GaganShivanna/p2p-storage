// Command gateway is the client-facing API node.
//
// On upload it splits the incoming stream into fixed-size chunks and stores each
// chunk on multiple peers (the replication factor) for fault tolerance, records
// placement in the metadata service, and returns a file manifest. On download it
// looks up the manifest and streams the chunks back in order, failing over
// across replicas if a holder is unavailable.
//
// A background replication manager continuously repairs under-replicated chunks
// after node failures. The file manifest is kept in memory (a durable manifest
// store comes with the Postgres metadata backend in a later phase).
//
// Usage:
//
//	gateway --port 8000 --metadata-addr http://localhost:7000 --replication 3
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/GaganShivanna/p2p-storage/internal/httpx"
	"github.com/GaganShivanna/p2p-storage/internal/metadata"
	"github.com/GaganShivanna/p2p-storage/internal/metrics"
	"github.com/GaganShivanna/p2p-storage/internal/networking"
	"github.com/GaganShivanna/p2p-storage/internal/replication"
	"github.com/GaganShivanna/p2p-storage/internal/storage"
	"github.com/google/uuid"
)

func main() {
	var (
		port           = flag.Int("port", 8000, "HTTP API port")
		metricsPort    = flag.Int("metrics-port", 9091, "Prometheus metrics port")
		metadataAddr   = flag.String("metadata-addr", "http://localhost:7000", "metadata service base URL")
		chunkSize      = flag.Int64("chunk-size", storage.DefaultChunkSize, "chunk size in bytes")
		replicationN   = flag.Int("replication", 3, "target replica count per chunk")
		repairInterval = flag.Duration("repair-interval", 10*time.Second, "how often the repair loop scans for under-replicated chunks")
	)
	flag.Parse()

	logger := httpx.Logger("gateway")
	pool := networking.NewPeerPool()
	defer pool.Close()
	md := metadata.NewClient(*metadataAddr)
	gw := &gateway{
		md:          md,
		pool:        pool,
		chunkSize:   *chunkSize,
		replication: *replicationN,
		log:         logger,
		manifests:   make(map[string][]string),
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// Background repair loop restores redundancy after node failures.
	repair := replication.NewManager(md, pool, *replicationN, *repairInterval, logger)
	go repair.Run(ctx)

	apiSrv := &http.Server{Addr: httpx.Addr(*port), Handler: gw.routes()}
	metricsSrv := &http.Server{Addr: httpx.Addr(*metricsPort), Handler: httpx.MetricsHandler()}

	httpx.Serve(apiSrv, "api", logger)
	httpx.Serve(metricsSrv, "metrics", logger)
	logger.Info("gateway started", "api_port", *port, "metrics_port", *metricsPort, "chunk_size", *chunkSize, "replication", *replicationN)

	<-ctx.Done()
	logger.Info("shutdown signal received, draining connections")
	httpx.Shutdown(10*time.Second, apiSrv, metricsSrv)
	logger.Info("gateway stopped")
}

// gateway holds shared dependencies and the in-memory file manifest table.
type gateway struct {
	md          *metadata.Client
	pool        *networking.PeerPool
	chunkSize   int64
	replication int
	log         *slog.Logger
	rr          atomic.Uint64 // round-robin counter for peer selection

	mu        sync.RWMutex
	manifests map[string][]string // fileID -> ordered chunk hashes
}

// routes wires the gateway HTTP API.
func (g *gateway) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /upload", g.handleUpload)
	mux.HandleFunc("GET /download/{fileID}", g.handleDownload)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	return mux
}

// handleUpload splits the request body into chunks and replicates each across
// multiple peers. A chunk is read into a bounded buffer (one chunk == 1 MiB by
// default, never the whole file) so it can be fanned out to several peers.
func (g *gateway) handleUpload(w http.ResponseWriter, r *http.Request) {
	peers, err := g.md.HealthyPeers(r.Context())
	if err != nil || len(peers) == 0 {
		metrics.FailedTransfers.WithLabelValues("no_peers").Inc()
		http.Error(w, "no healthy peers available", http.StatusServiceUnavailable)
		return
	}

	fileID := uuid.NewString()
	var hashes []string
	br := bufio.NewReaderSize(r.Body, 32*1024)

	for {
		// Read exactly one chunk's worth (bounded by chunkSize).
		buf, err := io.ReadAll(io.LimitReader(br, g.chunkSize))
		if err != nil {
			http.Error(w, "read error", http.StatusBadRequest)
			return
		}
		if len(buf) == 0 {
			break // end of stream
		}

		hash, holders, err := g.replicateChunk(r.Context(), peers, buf)
		if err != nil {
			metrics.FailedTransfers.WithLabelValues("store").Inc()
			g.log.Error("chunk replication failed", "error", err)
			http.Error(w, "chunk store failed", http.StatusBadGateway)
			return
		}
		for _, peerID := range holders {
			if err := g.md.RecordChunk(r.Context(), hash, peerID); err != nil {
				g.log.Error("record chunk failed", "hash", hash, "peer", peerID, "error", err)
			}
		}
		hashes = append(hashes, hash)
	}

	g.mu.Lock()
	g.manifests[fileID] = hashes
	g.mu.Unlock()

	g.log.Info("upload complete", "file_id", fileID, "chunks", len(hashes), "replication", g.replication)
	writeJSON(w, http.StatusCreated, map[string]any{"file_id": fileID, "chunk_hashes": hashes})
}

// replicateChunk stores buf on up to g.replication distinct peers concurrently
// and returns the content hash plus the IDs of peers that accepted it. It
// succeeds as long as at least one replica is written; partial failures are
// repaired later by the background manager.
func (g *gateway) replicateChunk(ctx context.Context, peers []metadata.PeerInfo, buf []byte) (string, []string, error) {
	want := g.replication
	if want > len(peers) {
		want = len(peers)
	}
	start := int(g.rr.Add(1))

	var (
		wg      sync.WaitGroup
		mu      sync.Mutex
		hash    string
		holders []string
	)
	for i := 0; i < want; i++ {
		peer := peers[(start+i)%len(peers)]
		wg.Add(1)
		go func() {
			defer wg.Done()
			h, err := g.storeChunkOnPeer(ctx, peer, bytes.NewReader(buf))
			if err != nil {
				g.log.Error("replica store failed", "peer", peer.ID, "error", err)
				return
			}
			mu.Lock()
			hash = h
			holders = append(holders, peer.ID)
			mu.Unlock()
		}()
	}
	wg.Wait()

	if len(holders) == 0 {
		return "", nil, fmt.Errorf("all %d replica writes failed", want)
	}
	return hash, holders, nil
}

// handleDownload streams a previously uploaded file back to the client in
// chunk order, fetching each chunk from a peer that holds it.
func (g *gateway) handleDownload(w http.ResponseWriter, r *http.Request) {
	fileID := r.PathValue("fileID")
	g.mu.RLock()
	hashes, ok := g.manifests[fileID]
	g.mu.RUnlock()
	if !ok {
		http.Error(w, "file not found", http.StatusNotFound)
		return
	}

	w.Header().Set("Content-Type", "application/octet-stream")
	for _, hash := range hashes {
		peers, err := g.md.GetPeersForChunk(r.Context(), hash)
		if err != nil || len(peers) == 0 {
			metrics.FailedTransfers.WithLabelValues("no_chunk_peer").Inc()
			g.log.Error("no peer for chunk", "hash", hash, "error", err)
			return // headers sent; cannot signal error cleanly mid-stream
		}
		if err := g.fetchChunkWithFailover(r.Context(), peers, hash, w); err != nil {
			metrics.FailedTransfers.WithLabelValues("fetch").Inc()
			g.log.Error("chunk fetch failed on all replicas", "hash", hash, "error", err)
			return
		}
	}
	g.log.Info("download complete", "file_id", fileID, "chunks", len(hashes))
}

// fetchChunkWithFailover tries each replica in turn until one serves the chunk.
// Each attempt is buffered (a chunk is bounded) before being written to w, so a
// failed replica never leaves partial bytes in the client response — failover
// stays clean.
func (g *gateway) fetchChunkWithFailover(ctx context.Context, peers []metadata.PeerInfo, hash string, w io.Writer) error {
	var lastErr error
	for _, peer := range peers {
		var buf bytes.Buffer
		if err := g.fetchChunkFromPeer(ctx, peer, hash, &buf); err != nil {
			lastErr = err
			g.log.Warn("replica fetch failed, failing over", "hash", hash, "peer", peer.ID, "error", err)
			continue
		}
		_, err := w.Write(buf.Bytes())
		return err
	}
	if lastErr == nil {
		lastErr = fmt.Errorf("no replicas available for chunk %s", hash)
	}
	return lastErr
}

// storeChunkOnPeer streams one chunk to a peer over the multiplexed gRPC
// StoreChunk RPC and returns the content hash the peer computed.
func (g *gateway) storeChunkOnPeer(ctx context.Context, peer metadata.PeerInfo, body io.Reader) (string, error) {
	client, err := g.pool.Client(peer.GRPCAddr)
	if err != nil {
		return "", err
	}
	meta, err := networking.StoreChunkStream(ctx, client, body)
	if err != nil {
		return "", err
	}
	metrics.ThroughputBytes.WithLabelValues(metrics.DirectionUpload, peer.ID).Add(float64(meta.GetSize()))
	return meta.GetHash(), nil
}

// fetchChunkFromPeer streams a chunk from a peer into w over the gRPC GetChunk
// RPC.
func (g *gateway) fetchChunkFromPeer(ctx context.Context, peer metadata.PeerInfo, hash string, w io.Writer) error {
	client, err := g.pool.Client(peer.GRPCAddr)
	if err != nil {
		return err
	}
	return networking.GetChunkStream(ctx, client, hash, "gateway", w)
}

// writeJSON encodes v as a JSON response with the given status code.
func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
