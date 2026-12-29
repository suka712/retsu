package chaos

import (
	"context"
	"testing"
	"time"

	"github.com/suka712/retsu/internal/node"
)

// TestFrozenLeader has a leader wake up to answers to its last heartbeats, after the
// others have gone on without it. They must not convince it that it still leads.
//
// With a process that is really frozen this takes luck, as it mostly notices first how
// long it has heard from nobody. So here only what it receives is frozen.
func TestFrozenLeader(t *testing.T) {
	t.Parallel()
	c := startCluster(t, 3, func(i int, cfg *node.Config) {
		if i == 0 {
			cfg.ElectionTimeout = 10 * time.Second
		}
	})
	slow := c.members[0]
	waitFor(t, "the slow node to lead", func() bool {
		if l := c.leader(); l != slow {
			l.node.StepDown()
		}
		return slow.node.IsLeader()
	})
	read := func(n *node.Node) chan error {
		done := make(chan error, 1)
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			done <- n.ReadBarrier(ctx)
		}()
		return done
	}
	if err := <-read(slow.node); err != nil {
		t.Fatal(err)
	}

	letGo := c.net.hold(slow.cfg.ID)
	early := read(slow.node) // sends heartbeats
	time.Sleep(50 * time.Millisecond)
	c.split(func(m *member) bool { return m == slow })
	waitFor(t, "a new leader", func() bool {
		return <-read(c.members[1].node) == nil || <-read(c.members[2].node) == nil
	})
	late := read(slow.node)
	time.Sleep(50 * time.Millisecond)
	if !slow.node.IsLeader() {
		t.Error("the old leader noticed too soon for this to prove anything")
	}
	letGo()
	if err := <-early; err != nil {
		t.Errorf("the answers should do for the read that asked for them: %v", err)
	}
	if err := <-late; err == nil {
		t.Error("a read from the old leader passed although there was a new one before it")
	}
	c.net.heal()
	c.checkConverged()
}
