// Package ports finds ports for tests that take a node down and start it again.
package ports

import (
	"errors"
	"fmt"
	"net"
	"os"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// Each test process hands out its ports in turn, and starts somewhere else than others
// that run at the same time. So none is given to two nodes, even while one is down.
var last atomic.Uint32

func init() { last.Store(uint32(os.Getpid() * 1009)) }

// Listen listens on a free local port. Port 0 would give one from the range that the
// system also takes ports from for outgoing connections. While the node is down, any
// program's connection could take it, and the node could not come back.
func Listen(t testing.TB) net.Listener {
	t.Helper()
	var err error
	for range 100 {
		var l net.Listener
		if l, err = net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", 16000+last.Add(1)%16000)); err == nil {
			return l
		}
	}
	t.Fatal(err)
	return nil
}

// Again listens on a port that was in use until just now. Any process that this one is
// starting has a copy of its sockets for a moment, so the port may not be free yet.
func Again(addr string) (net.Listener, error) {
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		l, err := net.Listen("tcp", addr)
		if !errors.Is(err, syscall.EADDRINUSE) || time.Now().After(deadline) {
			return l, err
		}
	}
}

// Addr is the address of a port that is free, or will be in a moment.
func Addr(t testing.TB) string {
	t.Helper()
	l := Listen(t)
	defer l.Close()
	return l.Addr().String()
}
