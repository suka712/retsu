package chaos

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/suka712/retsu"
	pb "github.com/suka712/retsu/api/retsuv1"
	"github.com/suka712/retsu/internal/fsm"
	"github.com/suka712/retsu/internal/node"
)

// TestSmallestNodeSetsTheLimit fills a cluster in which one node allows jobs far
// less memory than the others. Enqueues must stop before that node is overrun,
// whoever leads, and start again once there is room.
func TestSmallestNodeSetsTheLimit(t *testing.T) {
	t.Parallel()
	const limit = 8 << 20
	c := startCluster(t, 3, func(i int, cfg *node.Config) {
		if i == 0 {
			cfg.MaxBytes = limit
		}
	})
	c.leader()
	c.waitForVersion(fsm.Version)
	cl, err := retsu.Dial(c.addrs())
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	batch := make([]retsu.Job, 100)
	for i := range batch {
		batch[i] = retsu.Job{Queue: "q", Payload: make([]byte, 1000)}
	}
	fill := func() (added int) {
		for {
			_, err := cl.EnqueueMany(ctx, batch)
			if errors.Is(err, retsu.ErrQueueFull) {
				return added
			}
			if err != nil {
				t.Fatal(err)
			}
			if added += len(batch); added > 100_000 {
				t.Fatal("never full")
			}
		}
	}
	if n := fill(); n < 5000 || c.members[0].node.FSM().Bytes() > limit {
		t.Fatalf("full after %d jobs that take up %d bytes", n, c.members[0].node.FSM().Bytes())
	}

	js, err := cl.Lease(ctx, "q", "w", 1000, time.Minute, 0)
	if err != nil {
		t.Fatal(err)
	}
	done := make([]*pb.Settlement, len(js))
	for i, j := range js {
		done[i] = &pb.Settlement{Id: j.Id, Token: j.Token, Action: pb.Settlement_ACTION_ACK}
	}
	if _, err := cl.Settle(ctx, done); err != nil {
		t.Fatal(err)
	}
	if n := fill(); n < len(js)*9/10-len(batch) || n > len(js)+2*len(batch) {
		t.Errorf("room for %d jobs after %d finished", n, len(js))
	}
	c.checkConverged()
}
