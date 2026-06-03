package networking

import (
	"sync"

	"github.com/GaganShivanna/p2p-storage/proto/p2ppb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// PeerPool caches one gRPC client connection per peer address.
//
// Reusing a single *grpc.ClientConn per peer is what gives us multiplexing:
// gRPC runs every RPC as an independent HTTP/2 stream over that one TCP
// connection, so concurrent chunk transfers to the same peer share the
// connection instead of opening a socket per chunk.
type PeerPool struct {
	mu    sync.Mutex
	conns map[string]*grpc.ClientConn
}

// NewPeerPool returns an empty pool.
func NewPeerPool() *PeerPool {
	return &PeerPool{conns: make(map[string]*grpc.ClientConn)}
}

// Client returns a PeerServiceClient for addr (host:port), dialing and caching
// the connection on first use. grpc.NewClient is lazy: the TCP connection is
// established on the first RPC, not here.
func (p *PeerPool) Client(addr string) (p2ppb.PeerServiceClient, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	conn, ok := p.conns[addr]
	if !ok {
		var err error
		conn, err = grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return nil, err
		}
		p.conns[addr] = conn
	}
	return p2ppb.NewPeerServiceClient(conn), nil
}

// Close tears down all pooled connections.
func (p *PeerPool) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for addr, conn := range p.conns {
		_ = conn.Close()
		delete(p.conns, addr)
	}
}
