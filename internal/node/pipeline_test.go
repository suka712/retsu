package node

import (
	"net"
	"testing"
	"time"

	"github.com/hashicorp/raft"
)

// TestPipelineReleasesTheSender acts out how Raft uses a pipeline when a follower
// rejects an append: the decoder quits at that reply while the sender carries on.
// The sender must get an error, rather than wait for a decoder that is gone.
func TestPipelineReleasesTheSender(t *testing.T) {
	transport := func() *raft.NetworkTransport {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		n := raft.NewNetworkTransportWithConfig(&raft.NetworkTransportConfig{
			MaxPool: 1, Timeout: time.Minute, MaxRPCsInFlight: 4, Stream: &tcpStream{Listener: l, advertise: l.Addr()},
		})
		t.Cleanup(func() { n.Close() })
		return n
	}
	leader, follower := transport(), transport()
	go func() {
		for rpc := range follower.Consumer() {
			rpc.Respond(&raft.AppendEntriesResponse{Term: 1, Success: false}, nil)
		}
	}()

	p, err := safeTransport{leader}.AppendEntriesPipeline("f", follower.LocalAddr())
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	go func() { // the decoder
		for f := range p.Consumer() {
			if !f.Response().Success {
				return
			}
		}
	}()
	released := make(chan struct{})
	go func() { // the sender
		defer close(released)
		for {
			if _, err := p.AppendEntries(&raft.AppendEntriesRequest{Term: 1, PrevLogEntry: 1}, new(raft.AppendEntriesResponse)); err != nil {
				return
			}
		}
	}()
	select {
	case <-released:
	case <-time.After(5 * time.Second):
		t.Fatal("the sender is stuck")
	}
}

func TestPaceFollowsTheNetwork(t *testing.T) {
	for _, c := range []struct {
		what          string
		commit, store time.Duration
		want          int
	}{
		{"one machine", 2 * time.Millisecond, time.Millisecond, 2},
		{"one rack, fast disks", 500 * time.Microsecond, 200 * time.Microsecond, 2},
		{"10 ms apart", 12 * time.Millisecond, time.Millisecond, 12},
		{"10 ms apart, slow disks", 40 * time.Millisecond, 20 * time.Millisecond, 2},
		{"another continent", 200 * time.Millisecond, time.Millisecond, maxInFlight},
	} {
		var p pace
		if got := p.inFlight(); got != minInFlight {
			t.Fatalf("starts at %d", got)
		}
		for i := range 100 {
			p.stored(c.store)
			p.committed(c.commit + time.Duration(i%10)*c.store) // some had to queue
		}
		if got := p.inFlight(); got != c.want {
			t.Errorf("%s: %d in flight, want %d", c.what, got, c.want)
		}
	}
}
