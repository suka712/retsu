package node

import (
	"io"
	"net"
	"testing"
	"time"

	"github.com/hashicorp/raft"
)

func newTestMux(t *testing.T) *mux {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	m := newMux(&tcpStream{Listener: l, advertise: l.Addr()})
	t.Cleanup(func() { m.Close() })
	return m
}

// serveRaft reads every Raft connection as Raft does, one goroutine each, and
// reports what arrives until it ends.
func serveRaft(m *mux) <-chan string {
	got := make(chan string, 8)
	go func() {
		for {
			c, err := m.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				b, _ := io.ReadAll(c)
				got <- string(b)
			}()
		}
	}()
	return got
}

func TestMuxSortsConnections(t *testing.T) {
	m := newTestMux(t)
	raftGot := serveRaft(m)

	c, err := m.Dial(raft.ServerAddress(m.Addr().String()), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	c.Write([]byte("\x00raft"))
	c.Close()
	if got := <-raftGot; got != "\x00raft" {
		t.Fatalf("raft received %q", got)
	}

	p, err := m.dialPeer(m.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	s, err := m.peers.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if got := <-raftGot; got != "" {
		t.Fatalf("raft received %q from another channel", got)
	}
	// Raft has closed its end by now, which must not have closed ours.
	p.SetDeadline(time.Now().Add(5 * time.Second))
	go io.Copy(s, s)
	p.Write([]byte("hello"))
	b := make([]byte, 5)
	if _, err := io.ReadFull(p, b); err != nil || string(b) != "hello" {
		t.Fatalf("echo gave %q, %v", b, err)
	}
}

func TestMuxHangsUpOnUnknownChannel(t *testing.T) {
	m := newTestMux(t)
	serveRaft(m)
	c, err := net.Dial("tcp", m.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	c.SetDeadline(time.Now().Add(5 * time.Second))
	c.Write([]byte{muxMarker, 200})
	if _, err := c.Read(make([]byte, 1)); err != io.EOF {
		t.Fatalf("got %v, want a closed connection", err)
	}
}
