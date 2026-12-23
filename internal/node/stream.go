package node

import (
	"context"
	"crypto/tls"
	"net"
	"sync"
	"time"

	"github.com/hashicorp/raft"
)

const handshakeTimeout = 10 * time.Second

// tlsStream carries Raft traffic over mutual TLS. Whoever dials checks that the
// certificate names the address dialled; both ends check the CA.
type tlsStream struct {
	net.Listener
	advertise net.Addr
	config    *tls.Config
}

func listenTLS(listen string, advertise net.Addr, config *tls.Config) (*tlsStream, error) {
	l, err := net.Listen("tcp", listen)
	if err != nil {
		return nil, err
	}
	return &tlsStream{Listener: l, advertise: advertise, config: config}, nil
}

func (s *tlsStream) Addr() net.Addr { return s.advertise }

func (s *tlsStream) Dial(addr raft.ServerAddress, timeout time.Duration) (net.Conn, error) {
	return tls.DialWithDialer(&net.Dialer{Timeout: timeout}, "tcp", string(addr), s.config)
}

func (s *tlsStream) Accept() (net.Conn, error) {
	c, err := s.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return &serverConn{Conn: tls.Server(c, s.config)}, nil
}

// serverConn shakes hands on first read, so that a slow or hostile dialler holds
// up neither the accept loop nor, for longer than the timeout, a connection.
type serverConn struct {
	*tls.Conn
	once sync.Once
	err  error
}

func (c *serverConn) Read(p []byte) (int, error) {
	c.once.Do(func() {
		ctx, cancel := context.WithTimeout(context.Background(), handshakeTimeout)
		defer cancel()
		c.err = c.HandshakeContext(ctx)
	})
	if c.err != nil {
		return 0, c.err
	}
	return c.Conn.Read(p)
}
