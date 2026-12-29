package node

import (
	"sync"

	"github.com/hashicorp/raft"
)

// heartbeats keeps them from changing Raft's state behind its back.
//
// Raft v1.8.0 handles heartbeats beside its main thread, so that a follower that is
// busy with its disk does not seem dead. But one from a new leader changes the term. If
// that happens to an old leader that is about to write, it writes in the new term, and
// nobody can tell those entries from the new leader's: the logs differ for good.
//
// So here Raft gets them all on its main thread, like everything else. Those that
// cannot change anything are answered at once, without it.
type heartbeats struct {
	readTransport
	beats chan raft.RPC
	rpcs  chan raft.RPC // for Raft
	done  chan struct{}
	once  sync.Once
}

func newHeartbeats(t readTransport) *heartbeats {
	h := &heartbeats{readTransport: t, beats: make(chan raft.RPC, 1), rpcs: make(chan raft.RPC), done: make(chan struct{})}
	go h.run()
	return h
}

func (h *heartbeats) Consumer() <-chan raft.RPC { return h.rpcs }

// SetHeartbeatHandler ignores Raft's own; see answer.
func (h *heartbeats) SetHeartbeatHandler(func(raft.RPC)) {}

func (h *heartbeats) Close() error {
	h.once.Do(func() { close(h.done) })
	return h.readTransport.Close()
}

func (h *heartbeats) run() {
	for {
		var rpc raft.RPC
		select {
		case rpc = <-h.readTransport.Consumer():
		case rpc = <-h.beats:
		case <-h.done:
			return
		}
		select {
		case h.rpcs <- rpc:
		case <-h.done:
			return
		}
	}
}

// answer has heartbeats answered for r from now on. Until then they wait for it.
func (h *heartbeats) answer(r *raft.Raft, id string) {
	header := raft.RPCHeader{ProtocolVersion: raft.ProtocolVersionMax, ID: []byte(id), Addr: []byte(h.LocalAddr())}
	h.readTransport.SetHeartbeatHandler(func(rpc raft.RPC) {
		req, ok := rpc.Command.(*raft.AppendEntriesRequest)
		if !ok || r.State() != raft.Follower || r.CurrentTerm() != req.Term {
			select {
			case h.beats <- rpc:
			case <-h.done:
			}
			return
		}
		rpc.Respond(&raft.AppendEntriesResponse{
			RPCHeader: header, Term: req.Term, LastLog: r.LastIndex(), Success: true,
		}, nil)
		// Raft still has to know that the leader is alive. One waiting is enough.
		rpc.RespChan = make(chan raft.RPCResponse, 1)
		select {
		case h.beats <- rpc:
		default:
		}
	})
}
