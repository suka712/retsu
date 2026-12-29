package chaos

import (
	"context"
	"errors"
	"sync/atomic"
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
	n, small := fill(), c.members[0].node.FSM()
	size, held := small.Size(), small.Held()
	if size.Records+held > limit {
		t.Errorf("%d jobs take up %d bytes of memory, over the limit of %d", n, size.Records+held, limit)
	}
	if size.Payloads < 2*limit {
		t.Errorf("full with %d bytes of payloads; most should be on disk, so there is room for more", size.Payloads)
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

// TestLowDiskStopsEnqueues has a follower run out of disk. The cluster must take no
// more jobs, hand out those it has, and carry on once there is space again.
func TestLowDiskStopsEnqueues(t *testing.T) {
	t.Parallel()
	var free atomic.Int64
	free.Store(500 << 30)
	c := startCluster(t, 3, func(_ int, cfg *node.Config) {
		cfg.DiskSpace = func() (int64, int64) { return 500 << 30, 1000 << 30 }
	})
	leader := c.leader()
	small := c.members[0]
	if small == leader {
		small = c.members[1]
	}
	c.kill(small)
	small.cfg.DiskSpace = func() (int64, int64) { return free.Load(), 1000 << 30 }
	c.restart(small)
	cl, err := retsu.Dial(c.addrs())
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	enqueue := func() error {
		_, err := cl.Enqueue(ctx, retsu.Job{Queue: "q"})
		return err
	}
	if err := enqueue(); err != nil {
		t.Fatal(err)
	}
	free.Store(900 << 20)
	waitFor(t, "enqueues to be refused", func() bool { return errors.Is(enqueue(), retsu.ErrQueueFull) })
	js, err := cl.Lease(ctx, "q", "w", 1, time.Minute, 0)
	if err != nil || len(js) != 1 {
		t.Fatalf("leased %d jobs, %v", len(js), err)
	}
	if ok, err := cl.Settle(ctx, []*pb.Settlement{{Id: js[0].Id, Token: js[0].Token, Action: pb.Settlement_ACTION_ACK}}); err != nil || !ok[0] {
		t.Fatalf("could not finish a job: %v", err)
	}
	free.Store(2 << 30)
	waitFor(t, "enqueues to be accepted", func() bool { return enqueue() == nil })
}
