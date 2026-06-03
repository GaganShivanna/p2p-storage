package metadata

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"time"
)

// Client is an HTTP client for the metadata service. It lets peers register and
// heartbeat, and lets the gateway discover peers and record chunk placement.
type Client struct {
	baseURL string
	http    *http.Client
}

// NewClient returns a metadata Client targeting baseURL (e.g.
// "http://localhost:7000"). A short default timeout guards against a hung
// metadata service.
func NewClient(baseURL string) *Client {
	return &Client{
		baseURL: baseURL,
		http:    &http.Client{Timeout: 5 * time.Second},
	}
}

// RegisterPeer registers or refreshes a peer (used for heartbeats too).
func (c *Client) RegisterPeer(ctx context.Context, peer PeerInfo) error {
	body, err := json.Marshal(peer)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/peers", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	return c.do(req, nil)
}

// HealthyPeers returns peers seen within the health TTL.
func (c *Client) HealthyPeers(ctx context.Context) ([]PeerInfo, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+"/peers", nil)
	if err != nil {
		return nil, err
	}
	var peers []PeerInfo
	if err := c.do(req, &peers); err != nil {
		return nil, err
	}
	return peers, nil
}

// RecordChunk records that peerID holds the chunk identified by hash.
func (c *Client) RecordChunk(ctx context.Context, hash, peerID string) error {
	u := fmt.Sprintf("%s/chunks/%s/peers/%s", c.baseURL, url.PathEscape(hash), url.PathEscape(peerID))
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u, nil)
	if err != nil {
		return err
	}
	return c.do(req, nil)
}

// GetPeersForChunk returns the healthy peers known to hold hash.
func (c *Client) GetPeersForChunk(ctx context.Context, hash string) ([]PeerInfo, error) {
	u := fmt.Sprintf("%s/chunks/%s/peers", c.baseURL, url.PathEscape(hash))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	var peers []PeerInfo
	if err := c.do(req, &peers); err != nil {
		return nil, err
	}
	return peers, nil
}

// AllChunks returns the replication status of every known chunk.
func (c *Client) AllChunks(ctx context.Context) ([]ChunkStatus, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+"/chunks", nil)
	if err != nil {
		return nil, err
	}
	var chunks []ChunkStatus
	if err := c.do(req, &chunks); err != nil {
		return nil, err
	}
	return chunks, nil
}

// do executes req, treating any non-2xx status as an error and decoding the
// body into out when out is non-nil.
func (c *Client) do(req *http.Request, out any) error {
	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("metadata request %s: %w", req.URL.Path, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("metadata %s: status %d", req.URL.Path, resp.StatusCode)
	}
	if out != nil {
		if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
			return fmt.Errorf("decoding metadata response: %w", err)
		}
	}
	return nil
}
