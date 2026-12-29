package chaos

import (
	"testing"
	"time"

	"github.com/suka712/retsu/internal/node"
)

// TestDeposedLeader cuts off a leader that is slow to notice. For a while there are two,
// and clients ask both. The old one must not answer from what it still has.
func TestDeposedLeader(t *testing.T) {
	t.Parallel()
	c := startCluster(t, 3, func(i int, cfg *node.Config) {
		if i == 0 {
			cfg.ElectionTimeout = 5 * time.Second
		}
	})
	slow := c.members[0]
	waitFor(t, "the slow node to lead", func() bool {
		if l := c.leader(); l != slow {
			l.node.StepDown()
		}
		return slow.node.IsLeader()
	})
	h := startHistory(t, c.addrs())
	time.Sleep(300 * time.Millisecond)
	c.split(func(m *member) bool { return m == slow })
	waitFor(t, "a new leader", func() bool { return c.members[1].node.IsLeader() || c.members[2].node.IsLeader() })
	time.Sleep(1200 * time.Millisecond)
	if !slow.node.IsLeader() {
		t.Error("the old leader noticed too soon for this to prove anything")
	}
	c.net.heal()
	time.Sleep(500 * time.Millisecond)
	h.finish()
	c.checkConverged()
}
