// Package chaos breaks clusters while they work and checks that no promise was
// broken along the way.
package chaos

import (
	"bufio"
	"bytes"
	"errors"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hashicorp/raft"
	"github.com/suka712/retsu/test/ports"
)

type link struct{ from, to string }

// network carries Raft traffic between nodes over loopback TCP and can cut any
// link in either direction. As in a real partition, nothing is reported to
// either side: bytes sent into a cut link vanish and reads hang.
type network struct {
	mu    sync.Mutex
	cut   map[link]bool
	rate  map[string]int // bytes a second that a node can receive on a connection
	held  map[string]chan struct{}
	delay time.Duration     // one way, on every link; set before starting nodes
	addrs map[string]string // address to node id
	conns map[*conn]struct{}
}

func newNetwork() *network {
	return &network{cut: map[link]bool{}, rate: map[string]int{}, held: map[string]chan struct{}{}, addrs: map[string]string{}, conns: map[*conn]struct{}{}}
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

// hold keeps back what arrives at a node, as if it was frozen, until it is let go.
func (n *network) hold(id string) (letGo func()) {
	n.mu.Lock()
	defer n.mu.Unlock()
	gate := make(chan struct{})
	n.held[id] = gate
	return func() {
		n.mu.Lock()
		defer n.mu.Unlock()
		delete(n.held, id)
		close(gate)
	}
}

type streamLayer struct {
	net.Listener
	n  *network
	id string
}

func (n *network) listen(id, addr string) (*streamLayer, error) {
	l, err := ports.Again(addr)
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

	sending sync.Mutex
	late    chan packet // nil without a delay
	closed  bool
}

func (n *network) wrap(c *conn) *conn {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.conns[c] = struct{}{}
	if n.delay > 0 {
		c.late = make(chan packet, 4096)
		go c.deliver(n.delay)
	}
	return c
}

type packet struct {
	data []byte
	sent time.Time
}

// deliver passes on what was written once it has been on its way for long enough.
// As on a real network, many writes can be on their way at once.
func (c *conn) deliver(delay time.Duration) {
	for p := range c.late {
		time.Sleep(time.Until(p.sent.Add(delay)))
		if _, err := c.Conn.Write(p.data); err != nil {
			c.Conn.Close()
		}
	}
}

func (c *conn) Read(p []byte) (int, error) {
	k, err := c.r.Read(p)
	c.n.mu.Lock()
	gate := c.n.held[c.self]
	c.n.mu.Unlock()
	if gate != nil {
		<-gate
	}
	return k, err
}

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
	if c.late == nil {
		return c.Conn.Write(p)
	}
	c.sending.Lock()
	defer c.sending.Unlock()
	if c.closed {
		return 0, net.ErrClosed
	}
	c.late <- packet{bytes.Clone(p), time.Now()}
	return len(p), nil
}

func (c *conn) Close() error {
	if c.late != nil {
		c.sending.Lock()
		if !c.closed {
			c.closed = true
			close(c.late)
		}
		c.sending.Unlock()
	}
	c.n.mu.Lock()
	delete(c.n.conns, c)
	c.n.mu.Unlock()
	return c.Conn.Close()
}
