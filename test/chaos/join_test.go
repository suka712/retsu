package chaos

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/suka712/retsu"
	"github.com/suka712/retsu/internal/fsm"
)

// TestJoinDuringAnOutage adds a node while another is down. Until the new one
// has caught up it cannot help to form a majority, so it must not be needed for
// one: enqueues have to carry on throughout.
func TestJoinDuringAnOutage(t *testing.T) {
	t.Parallel()
	c := startCluster(t, 3, nil)
	c.leader()
	c.waitForVersion(fsm.Version)
	cl, err := retsu.Dial(c.addrs())
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	for range 80 {
		if _, err := cl.Enqueue(ctx, retsu.Job{Queue: "q", Payload: make([]byte, 256<<10)}); err != nil {
			t.Fatal(err)
		}
	}
	for _, m := range c.members {
		if !m.node.IsLeader() {
			c.kill(m)
			break
		}
	}

	n4 := c.join("n4", nil)
	c.net.slow("n4", 5<<20) // about four seconds to catch up
	added := make(chan error, 1)
	go func() { added <- cl.AddNode(ctx, "n4", n4.cfg.RaftAddr, n4.cfg.APIAddr) }()

	voter := func() bool {
		st, err := cl.Cluster(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for _, n := range st.Nodes {
			if n.Id == "n4" {
				return n.Voter
			}
		}
		return false
	}
	var worst time.Duration
	var joined time.Time
	for start := time.Now(); joined.IsZero() || time.Since(joined) < time.Second; time.Sleep(10 * time.Millisecond) {
		t0 := time.Now()
		if _, err := cl.Enqueue(ctx, retsu.Job{Queue: "q"}); err != nil {
			t.Fatal(err)
		}
		worst = max(worst, time.Since(t0))
		if joined.IsZero() && voter() {
			joined = time.Now()
			if n4.node.AppliedIndex() < 80 {
				t.Errorf("given a vote with only %d entries applied", n4.node.AppliedIndex())
			}
		}
		if time.Since(start) > 40*time.Second {
			t.Fatal("never given a vote")
		}
	}
	if err := <-added; err != nil {
		t.Error(err)
	}
	t.Logf("slowest enqueue %v", worst)
	if worst > time.Second {
		t.Errorf("an enqueue took %v while a node joined", worst)
	}
}

// TestLeaderLeaves asks the leader to step down, and then removes whichever node
// leads, twice, while jobs keep coming.
func TestLeaderLeaves(t *testing.T) {
	t.Parallel()
	c := startCluster(t, 3, nil)
	c.leader()
	w := startWorkload(t, c.addrs(), false)
	cl, err := retsu.Dial(c.addrs())
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	time.Sleep(500 * time.Millisecond)
	first := c.leader()
	if err := cl.StepDown(ctx); err != nil {
		t.Fatal(err)
	}
	if c.leader() == first {
		t.Error("the leader stepped down but still leads")
	}
	for left := 2; left > 0; left-- {
		time.Sleep(500 * time.Millisecond)
		l := c.leader()
		if err := cl.RemoveNode(ctx, l.cfg.ID); err != nil {
			t.Fatalf("remove %s with %d others: %v", l.cfg.ID, left, err)
		}
		c.kill(l)
		c.members = slices.DeleteFunc(c.members, func(m *member) bool { return m == l })
	}
	last := c.leader()
	if err := cl.RemoveNode(ctx, last.cfg.ID); err == nil {
		t.Error("removed the only node")
	}
	st, err := cl.Cluster(ctx)
	if err != nil || len(st.Nodes) != 1 || st.Nodes[0].Id != last.cfg.ID {
		t.Fatalf("members %v, %v", st, err)
	}
	w.finish()
}
