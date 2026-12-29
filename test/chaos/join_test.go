package chaos

import (
	"context"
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
