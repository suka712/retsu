package node

import (
	"context"
	"net"
	"sync"
	"time"

	"github.com/hashicorp/raft"
	pb "github.com/suka712/retsu/api/retsuv1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
)

const (
	// peerInterval is how often a node asks each other member about itself.
	peerInterval = time.Second
	peerTimeout  = time.Second
	// peerFresh is how old an answer may be and still describe a live node.
	peerFresh = 5 * time.Second
)

// peers knows what the other members last said about themselves.
type peers struct {
	n *Node

	mu    sync.Mutex
	conns map[string]*grpc.ClientConn // by Raft address
	known map[raft.ServerID]answer
}

type answer struct {
	*pb.HelloResponse
	at time.Time
}

func (a answer) fresh() bool { return a.HelloResponse != nil && time.Since(a.at) < peerFresh }

func newPeers(n *Node) *peers {
	return &peers{n: n, conns: map[string]*grpc.ClientConn{}, known: map[raft.ServerID]answer{}}
}

// run keeps asking until ctx ends.
func (p *peers) run(ctx context.Context) {
	t := time.NewTicker(peerInterval)
	defer t.Stop()
	defer p.forget(nil)
	for {
		servers := p.n.members()
		p.forget(servers)
		var wg sync.WaitGroup
		for _, s := range servers {
			if string(s.ID) == p.n.cfg.ID {
				continue
			}
			wg.Go(func() {
				r, err := p.ask(ctx, string(s.Address))
				if err != nil {
					p.n.log.Debug("peer did not answer", "id", s.ID, "err", err)
					return
				}
				p.mu.Lock()
				defer p.mu.Unlock()
				p.known[s.ID] = answer{r, time.Now()}
			})
		}
		wg.Wait()
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// ask greets a member over a connection that is kept for next time.
func (p *peers) ask(ctx context.Context, addr string) (*pb.HelloResponse, error) {
	p.mu.Lock()
	c := p.conns[addr]
	if c == nil {
		var err error
		if c, err = p.n.mux.connect(addr); err != nil {
			p.mu.Unlock()
			return nil, err
		}
		p.conns[addr] = c
	}
	p.mu.Unlock()
	return greet(ctx, c)
}

// askStranger greets a node that is not a member yet.
func (p *peers) askStranger(ctx context.Context, addr string) (*pb.HelloResponse, error) {
	c, err := p.n.mux.connect(addr)
	if err != nil {
		return nil, err
	}
	defer c.Close()
	return greet(ctx, c)
}

// greet fails against a version without the peer channel, which hangs up.
func greet(ctx context.Context, c *grpc.ClientConn) (*pb.HelloResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, peerTimeout)
	defer cancel()
	return pb.NewPeerClient(c).Hello(ctx, &pb.HelloRequest{})
}

// connect returns a client for the peer channel of the node at a Raft address.
// Encryption, if any, is the stream layer's business.
func (m *mux) connect(addr string) (*grpc.ClientConn, error) {
	return grpc.NewClient("passthrough:///"+addr,
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return m.dialPeer(addr, peerTimeout) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithConnectParams(grpc.ConnectParams{
			Backoff:           backoff.Config{BaseDelay: 100 * time.Millisecond, Multiplier: 2, Jitter: 0.2, MaxDelay: 3 * time.Second},
			MinConnectTimeout: peerTimeout,
		}),
		grpc.WithKeepaliveParams(keepalive.ClientParameters{Time: 10 * time.Second, Timeout: 2 * time.Second}))
}

// forget drops what is kept about nodes other than these.
func (p *peers) forget(except []raft.Server) {
	addrs, ids := map[string]bool{}, map[raft.ServerID]bool{}
	for _, s := range except {
		addrs[string(s.Address)], ids[s.ID] = true, true
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for addr, c := range p.conns {
		if !addrs[addr] {
			c.Close()
			delete(p.conns, addr)
		}
	}
	for id := range p.known {
		if !ids[id] {
			delete(p.known, id)
		}
	}
}

func (p *peers) last(id raft.ServerID) answer {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.known[id]
}

// peerServer answers other nodes.
type peerServer struct {
	pb.UnimplementedPeerServer
	n *Node
}

func servePeers(n *Node) *grpc.Server {
	s := grpc.NewServer(grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{MinTime: 5 * time.Second, PermitWithoutStream: true}))
	pb.RegisterPeerServer(s, peerServer{n: n})
	go s.Serve(n.mux.peers)
	return s
}

func (s peerServer) Hello(context.Context, *pb.HelloRequest) (*pb.HelloResponse, error) {
	return s.n.hello(), nil
}

func (n *Node) hello() *pb.HelloResponse {
	return &pb.HelloResponse{Id: n.cfg.ID, Version: n.fsm.MaxVersion}
}

func (n *Node) members() []raft.Server {
	return n.raft.GetConfiguration().Configuration().Servers
}
