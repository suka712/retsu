package node

import (
	"context"
	"time"
)

// ReadBarrier returns once the local state holds everything that was
// acknowledged before the call, by this leader or any other. Two things could
// make it stale: a new leader does not know at first how much its predecessor
// had committed, and one that was cut off or frozen may have been replaced.
// Confirming both costs a round trip but writes nothing.
func (n *Node) ReadBarrier(ctx context.Context) error {
	wait := func(done func() bool) error {
		for !done() {
			if !n.IsLeader() {
				return n.NotLeader()
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Millisecond):
			}
		}
		return nil
	}
	if !n.IsLeader() {
		return n.NotLeader()
	}
	if err := wait(func() bool { return n.caughtUp.Load() == n.raft.CurrentTerm() }); err != nil {
		return err
	}
	index := n.raft.CommitIndex()
	if err := n.raft.VerifyLeader().Error(); err != nil {
		return n.raftError(err)
	}
	return wait(func() bool { return n.raft.AppliedIndex() >= index })
}
