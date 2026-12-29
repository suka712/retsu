// Package chaos breaks clusters while they work and checks that no promise was
// broken along the way.
package chaos

import (
	"bufio"
	"errors"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hashicorp/raft"
)

type link struct{ from, to string }

// network carries Raft traffic between nodes over loopback TCP and can cut any
// link in either direction. As in a real partition, nothing is reported to
// either side: bytes sent into a cut link vanish and reads hang.
type network struct {
	mu    sync.Mutex
	cut   map[link]bool
	rate  map[string]int    // bytes a second that a node can receive on a connection
	addrs map[string]string // address to node id
	conns map[*conn]struct{}
}

func newNetwork() *network {
	return &network{cut: map[link]bool{}, rate: map[string]int{}, addrs: map[string]string{}, conns: map[*conn]struct{}{}}
}

func (n *network) isCut(from, to string) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.cut[link{from, to}]
}

func (n *network) cutLink(from, to string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.cut[link{from, to}] = true
}

func (n *network) heal() {
	n.mu.Lock()
	defer n.mu.Unlock()
	clear(n.cut)
	for c := range n.conns {
		if c.lossy.Load() { // the stream has a hole in it
			c.Conn.Close()
		}
	}
}

// slow limits how fast a node receives. 0 lifts the limit.
func (n *network) slow(id string, rate int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.rate[id] = rate
}

type streamLayer struct {
	net.Listener
	n  *network
	id string
}

func (n *network) listen(id, addr string) (*streamLayer, error) {
	l, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	n.mu.Lock()
	n.addrs[l.Addr().String()] = id
	n.mu.Unlock()
	return &streamLayer{l, n, id}, nil
}

func (s *streamLayer) Dial(addr raft.ServerAddress, timeout time.Duration) (net.Conn, error) {
	s.n.mu.Lock()
	peer := s.n.addrs[string(addr)]
	s.n.mu.Unlock()
	if s.n.isCut(s.id, peer) || s.n.isCut(peer, s.id) {
		time.Sleep(min(timeout, 200*time.Millisecond))
		return nil, errors.New("dial timed out")
	}
	c, err := net.DialTimeout("tcp", string(addr), timeout)
	if err != nil {
		return nil, err
	}
	// Introduce ourselves, so the far side knows which link this is.
	if _, err := c.Write([]byte(s.id + "\n")); err != nil {
		c.Close()
		return nil, err
	}
	return s.n.wrap(&conn{Conn: c, r: bufio.NewReader(c), n: s.n, self: s.id, peer: peer}), nil
}

func (s *streamLayer) Accept() (net.Conn, error) {
	c, err := s.Listener.Accept()
	if err != nil {
		return nil, err
	}
	r := bufio.NewReader(c)
	peer, err := r.ReadString('\n') // sent at once by Dial
	if err != nil {
		c.Close()
		return c, nil // a dead connection; Raft will notice
	}
	return s.n.wrap(&conn{Conn: c, r: r, n: s.n, self: s.id, peer: strings.TrimSpace(peer)}), nil
}

type conn struct {
	net.Conn
	r          *bufio.Reader
	n          *network
	self, peer string
	lossy      atomic.Bool
}

func (n *network) wrap(c *conn) *conn {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.conns[c] = struct{}{}
	return c
}

func (c *conn) Read(p []byte) (int, error) { return c.r.Read(p) }

func (c *conn) Write(p []byte) (int, error) {
	if c.lossy.Load() || c.n.isCut(c.self, c.peer) {
		c.lossy.Store(true)
		return len(p), nil
	}
	c.n.mu.Lock()
	rate := c.n.rate[c.peer]
	c.n.mu.Unlock()
	if rate > 0 {
		time.Sleep(time.Duration(len(p)) * time.Second / time.Duration(rate))
	}
	return c.Conn.Write(p)
}

func (c *conn) Close() error {
	c.n.mu.Lock()
	delete(c.n.conns, c)
	c.n.mu.Unlock()
	return c.Conn.Close()
}
