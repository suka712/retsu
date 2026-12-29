package node

import (
	"errors"
	"io"
	"net"
	"sync"
	"time"

	"github.com/hashicorp/raft"
)

// The Raft port carries more than Raft. A connection that opens with muxMarker
// names its channel in the next byte. Any other belongs to Raft, whose own
// opening byte is an RPC type, a small number. Versions without channels hang up
// on the marker, so they keep working as Raft peers and are known by their
// silence on the rest.
const (
	muxMarker   = 0xff
	channelPeer = 1
)

// mux is a Raft stream layer that also carries the peer channel.
type mux struct {
	raft.StreamLayer
	peers *channel
}

func newMux(s raft.StreamLayer) *mux {
	return &mux{StreamLayer: s, peers: &channel{addr: s.Addr(), conns: make(chan net.Conn), done: make(chan struct{})}}
}

func (m *mux) Accept() (net.Conn, error) {
	c, err := m.StreamLayer.Accept()
	if err != nil {
		return nil, err
	}
	return &muxConn{Conn: c, m: m}, nil
}

func (m *mux) Close() error {
	m.peers.Close()
	return m.StreamLayer.Close()
}

// dialPeer opens a connection on the peer channel.
func (m *mux) dialPeer(addr string, timeout time.Duration) (net.Conn, error) {
	c, err := m.StreamLayer.Dial(raft.ServerAddress(addr), timeout)
	if err != nil {
		return nil, err
	}
	if _, err := c.Write([]byte{muxMarker, channelPeer}); err != nil {
		c.Close()
		return nil, err
	}
	return c, nil
}

// muxConn is handed to Raft before anyone knows whose it is. Raft reads each
// connection on its own goroutine, so that is where it is sorted: Raft sees the
// end of a connection that turns out to be for someone else.
type muxConn struct {
	net.Conn
	m      *mux
	sorted bool
	taken  bool
}

func (c *muxConn) Read(p []byte) (int, error) {
	switch {
	case c.taken:
		return 0, io.EOF
	case c.sorted || len(p) == 0:
		return c.Conn.Read(p)
	}
	var b [1]byte
	if _, err := io.ReadFull(c.Conn, b[:]); err != nil {
		return 0, err
	}
	c.sorted = true
	if b[0] != muxMarker {
		p[0] = b[0]
		return 1, nil
	}
	if _, err := io.ReadFull(c.Conn, b[:]); err != nil {
		return 0, err
	}
	c.taken = b[0] == channelPeer && c.m.peers.deliver(c.Conn)
	return 0, io.EOF
}

func (c *muxConn) Close() error {
	if c.taken {
		return nil // no longer ours
	}
	return c.Conn.Close()
}

// channel is the listening side of one channel.
type channel struct {
	addr  net.Addr
	conns chan net.Conn
	done  chan struct{}
	once  sync.Once
}

func (l *channel) deliver(c net.Conn) bool {
	select {
	case l.conns <- c:
		return true
	case <-l.done:
		return false
	}
}

func (l *channel) Accept() (net.Conn, error) {
	select {
	case c := <-l.conns:
		return c, nil
	case <-l.done:
		return nil, net.ErrClosed
	}
}

func (l *channel) Addr() net.Addr { return l.addr }

func (l *channel) Close() error {
	l.once.Do(func() { close(l.done) })
	return nil
}

// tcpStream is an unencrypted stream layer.
type tcpStream struct {
	net.Listener
	advertise net.Addr
}

func listenTCP(listen string, advertise *net.TCPAddr) (*tcpStream, error) {
	if advertise.IP == nil || advertise.IP.IsUnspecified() {
		return nil, errors.New("other nodes cannot dial " + advertise.String())
	}
	l, err := net.Listen("tcp", listen)
	if err != nil {
		return nil, err
	}
	return &tcpStream{Listener: l, advertise: advertise}, nil
}

func (s *tcpStream) Addr() net.Addr { return s.advertise }

func (s *tcpStream) Dial(addr raft.ServerAddress, timeout time.Duration) (net.Conn, error) {
	return net.DialTimeout("tcp", string(addr), timeout)
}
