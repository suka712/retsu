package chaos

import (
	"bytes"
	"context"
	"slices"
	"testing"
	"time"

	"github.com/suka712/retsu"
	pb "github.com/suka712/retsu/api/retsuv1"
	"github.com/suka712/retsu/internal/fsm"
	"github.com/suka712/retsu/internal/node"
)

// TestPayloadsOutgrowMemory queues several times the payloads that a node may hold
// in memory. Every one must come back whole, also from a node that has restarted
// and from one that only ever got them in a snapshot.
func TestPayloadsOutgrowMemory(t *testing.T) {
	t.Parallel()
	const (
		limit = 4 << 20 // of which a quarter for payloads
		jobs  = 6000    // of 1 KB on average
	)
	c := startCluster(t, 3, func(_ int, cfg *node.Config) { cfg.MaxBytes, cfg.SnapshotBytes = limit, 1<<20 })
	c.leader()
	c.waitForVersion(fsm.Version)
	cl, err := retsu.Dial(c.addrs())
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	for n := 0; n < jobs; {
		var batch []retsu.Job
		for ; len(batch) < 50; n++ {
			batch = append(batch, retsu.Job{Queue: "q", Payload: body(n)})
		}
		if _, err := cl.EnqueueMany(ctx, batch); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, "a snapshot on every node", func() bool {
		for _, m := range c.members {
			if m.node.FSM().Disk.Size() < 2<<20 || m.node.Snapshots() == 0 {
				return false
			}
		}
		return true
	})
	for _, m := range c.members {
		if held := m.node.FSM().Held(); held > limit/4 {
			t.Errorf("%s holds %d bytes of payloads in memory, over %d", m.cfg.ID, held, limit/4)
		}
	}

	c.kill(c.members[0])
	c.restart(c.members[0])
	n4 := c.join("n4", nil)
	if err := cl.AddNode(ctx, "n4", n4.cfg.RaftAddr, n4.cfg.APIAddr); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "n4 to get a vote", func() bool {
		st, err := cl.Cluster(ctx)
		return err == nil && slices.ContainsFunc(st.Nodes, func(n *pb.Node) bool { return n.Id == "n4" && n.Voter })
	})
	c.checkConverged() // which reads every payload
	// With only these two left, each can be made to lead.
	for _, m := range c.members[1:3] {
		if err := cl.RemoveNode(ctx, m.cfg.ID); err != nil {
			t.Fatal(err)
		}
		c.kill(m)
	}
	c.members = []*member{c.members[0], n4}
	for range c.members {
		m := c.leader()
		t.Logf("%s leads", m.cfg.ID)
		js, err := cl.Lease(ctx, "q", "w", jobs, time.Minute, 0)
		if err != nil || len(js) == 0 {
			t.Fatalf("leased %d jobs, %v", len(js), err)
		}
		done := make([]*pb.Settlement, len(js))
		for i, j := range js {
			if !bytes.Equal(j.Payload, body(int(j.Id-1))) {
				t.Fatalf("job %d came back as %q", j.Id, j.Payload)
			}
			done[i] = &pb.Settlement{Id: j.Id, Token: j.Token, Action: pb.Settlement_ACTION_ACK}
		}
		if _, err := cl.Settle(ctx, done); err != nil {
			t.Fatal(err)
		}
		if err := cl.StepDown(ctx); err != nil {
			t.Fatal(err)
		}
		waitFor(t, "the other to lead", func() bool { return c.leader() != m })
	}
	c.checkConverged()
}

func waitFor(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(30 * time.Second); !ok(); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("still waiting for %s", what)
		}
	}
}
