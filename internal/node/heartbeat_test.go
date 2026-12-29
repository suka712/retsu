package node

import (
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	pb "github.com/suka712/retsu/api/retsuv1"
	"github.com/suka712/retsu/test/ports"
	"google.golang.org/protobuf/proto"
)

// peer stands in for a node that agrees to everything.
func peer(t *testing.T, id string) (*raft.NetworkTransport, raft.Server) {
	addr := ports.Addr(t)
	trans, err := raft.NewTCPTransport(addr, nil, 2, time.Second, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { trans.Close() })
	header := raft.RPCHeader{ProtocolVersion: raft.ProtocolVersionMax, ID: []byte(id), Addr: []byte(addr)}
	go func() {
		for {
			select {
			case rpc := <-trans.Consumer():
				switch r := rpc.Command.(type) {
				case *raft.RequestPreVoteRequest:
					rpc.Respond(&raft.RequestPreVoteResponse{RPCHeader: header, Term: r.Term, Granted: true}, nil)
				case *raft.RequestVoteRequest:
					rpc.Respond(&raft.RequestVoteResponse{RPCHeader: header, Term: r.Term, Granted: true}, nil)
				case *raft.AppendEntriesRequest:
					rpc.Respond(&raft.AppendEntriesResponse{RPCHeader: header, Term: r.Term, Success: true}, nil)
				}
			case <-t.Context().Done():
				return
			}
		}
	}()
	return trans, raft.Server{ID: raft.ServerID(id), Address: raft.ServerAddress(addr)}
}

// openBetween starts a node with two such peers and returns it with what sends it a
// request from the first of them.
func openBetween(t *testing.T, timeout time.Duration) (*Node, func(*raft.AppendEntriesRequest) (raft.AppendEntriesResponse, error)) {
	b, bs := peer(t, "b")
	_, cs := peer(t, "c")
	self := Peer{ID: "a", RaftAddr: ports.Addr(t)}
	n, err := open(Config{
		ID: self.ID, DataDir: t.TempDir(), RaftAddr: self.RaftAddr, SegmentSize: 1 << 20, ElectionTimeout: timeout,
		Peers: []Peer{self, {ID: "b", RaftAddr: string(bs.Address)}, {ID: "c", RaftAddr: string(cs.Address)}},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { n.Kill() })
	return n, func(req *raft.AppendEntriesRequest) (resp raft.AppendEntriesResponse, err error) {
		req.RPCHeader = raft.RPCHeader{ProtocolVersion: raft.ProtocolVersionMax, ID: []byte("b"), Addr: []byte(bs.Address)}
		req.Leader = []byte(bs.Address)
		err = b.AppendEntries(raft.ServerID(self.ID), raft.ServerAddress(self.RaftAddr), req, &resp)
		return resp, err
	}
}

// TestDeposedLeaderWritesNothing tells a leader of a new one just before it gets work to
// do. What it would write in the new term could not be told from the new leader's own.
func TestDeposedLeaderWritesNothing(t *testing.T) {
	n, send := openBetween(t, 100*time.Millisecond)
	tick, err := proto.Marshal(&pb.Command{Ops: []*pb.Op{{Op: &pb.Op_Tick{Tick: &pb.Tick{}}}}})
	if err != nil {
		t.Fatal(err)
	}
	for range 20 {
		eventually(t, "it to lead", n.IsLeader)
		term := n.raft.CurrentTerm() + 1
		if resp, err := send(&raft.AppendEntriesRequest{Term: term}); err != nil || !resp.Success || resp.Term != term {
			t.Fatalf("heartbeat: %+v, %v", resp, err)
		}
		n.raft.Apply(tick, time.Second).Error()
		last := n.raft.LastIndex()
		for i := last; i > 0 && i+5 > last; i-- {
			var l raft.Log
			if err := n.wal.GetLog(i, &l); err != nil {
				t.Fatal(err)
			}
			if l.Term == term {
				t.Fatalf("entry %d has the term of another leader", i)
			}
		}
	}
}

// TestBusyFollowerAnswers has a follower wait for its disk. The leader must not take it
// for dead.
func TestBusyFollowerAnswers(t *testing.T) {
	n, send := openBetween(t, 500*time.Millisecond)
	eventually(t, "it to lead", n.IsLeader)
	term := n.raft.CurrentTerm() + 1
	if _, err := send(&raft.AppendEntriesRequest{Term: term}); err != nil {
		t.Fatal(err)
	}
	n.wal.mu.Lock() // has the next write wait
	letGo := sync.OnceFunc(n.wal.mu.Unlock)
	defer letGo()
	stored := make(chan error, 1)
	go func() {
		_, err := send(&raft.AppendEntriesRequest{Term: term, Entries: []*raft.Log{{Index: n.raft.LastIndex() + 1, Term: term, Type: raft.LogNoop}}})
		stored <- err
	}()
	time.Sleep(50 * time.Millisecond)
	for range 10 {
		if resp, err := send(&raft.AppendEntriesRequest{Term: term}); err != nil || !resp.Success || resp.Term != term {
			t.Fatalf("heartbeat: %+v, %v", resp, err)
		}
	}
	select {
	case err := <-stored:
		t.Fatalf("the write did not wait: %v", err)
	default:
	}
	letGo()
	if err := <-stored; err != nil {
		t.Fatal(err)
	}
}
