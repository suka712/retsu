package node

import (
	"context"
	"sync"
	"time"

	"github.com/hashicorp/raft"
)

// ReadBarrier returns once the local state holds everything that was
// acknowledged before the call, by this leader or any other. Two things could
// make it stale: a new leader does not know at first how much its predecessor
// had committed, and one that was cut off or frozen may have been replaced.
// Confirming both costs a round trip but writes nothing.
func (n *Node) ReadBarrier(ctx context.Context) error {
	term := n.raft.CurrentTerm()
	wait := func(done func() bool) error {
		for !done() {
			changed := n.answers.changed()
			if done() {
				break
			}
			if !n.IsLeader() || n.raft.CurrentTerm() != term {
				return n.NotLeader()
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-changed:
			case <-time.After(time.Millisecond):
			}
		}
		return nil
	}
	if !n.IsLeader() {
		return n.NotLeader()
	}
	if err := wait(func() bool { return n.caughtUp.Load() == term }); err != nil {
		return err
	}
	index := n.raft.CommitIndex()
	since := n.answers.begin()
	// This has a heartbeat sent to everyone at once. Raft is content with the next answer
	// to come in, though, which may be to one from before the call. If this node was
	// frozen, that can be from before it was replaced.
	if err := n.raft.VerifyLeader().Error(); err != nil {
		return n.raftError(err)
	}
	if err := wait(func() bool { return n.answers.majority(n.members(), raft.ServerID(n.cfg.ID), term, since) }); err != nil {
		return err
	}
	return wait(func() bool { return n.raft.AppliedIndex() >= index })
}

// answers knows for each peer the last of our heartbeats that it has answered. A read
// has them numbered: those sent before it began have a lower number than it.
type answers struct {
	mu     sync.Mutex
	number uint64
	last   map[raft.ServerID]beat
	news   chan struct{}
}

type beat struct{ term, number uint64 }

func newAnswers() *answers {
	return &answers{last: map[raft.ServerID]beat{}, news: make(chan struct{})}
}

func (a *answers) begin() uint64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.number++
	return a.number
}

func (a *answers) sending() uint64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.number
}

func (a *answers) add(from raft.ServerID, term, number uint64) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if old := a.last[from]; term < old.term || term == old.term && number <= old.number {
		return
	}
	a.last[from] = beat{term, number}
	close(a.news)
	a.news = make(chan struct{})
}

// changed is closed when there is another answer.
func (a *answers) changed() <-chan struct{} {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.news
}

// majority says whether most voters still had this term after the read began.
func (a *answers) majority(servers []raft.Server, self raft.ServerID, term, since uint64) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	voters, n := 0, 0
	for _, s := range servers {
		if s.Suffrage != raft.Voter {
			continue
		}
		voters++
		if x := a.last[s.ID]; s.ID == self || x.term == term && x.number >= since {
			n++
		}
	}
	return n > voters/2
}

// readTransport takes note of the answers to heartbeats.
type readTransport struct {
	safeTransport
	answers *answers
}

func (t readTransport) AppendEntries(id raft.ServerID, target raft.ServerAddress, req *raft.AppendEntriesRequest, resp *raft.AppendEntriesResponse) error {
	number := t.answers.sending()
	err := t.safeTransport.AppendEntries(id, target, req, resp)
	if err == nil && resp.Term == req.Term {
		t.answers.add(id, req.Term, number)
	}
	return err
}
