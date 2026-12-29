package chaos

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/suka712/retsu"
	pb "github.com/suka712/retsu/api/retsuv1"
	"github.com/suka712/retsu/internal/fsm"
	"github.com/suka712/retsu/internal/node"
)

// skewed gives each node a clock that can be set wrong while it runs.
type skewed []atomic.Int64

func (s skewed) tune(i int, cfg *node.Config) {
	cfg.Now = func() time.Time { return time.Now().Add(time.Duration(s[i].Load())) }
}

func (c *cluster) index(m *member) int {
	for i := range c.members {
		if c.members[i] == m {
			return i
		}
	}
	return -1
}

// TestClockJumps sets the leader's clock an hour wrong, then moves leadership.
// Leases must not end early, and delayed jobs must not be held up.
func TestClockJumps(t *testing.T) {
	for name, jump := range map[string]time.Duration{"ahead": time.Hour, "behind": -time.Hour} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			clocks := make(skewed, 3)
			c := startCluster(t, 3, clocks.tune)
			c.leader()
			c.waitForVersion(fsm.Version)
			cl, err := retsu.Dial(c.addrs())
			if err != nil {
				t.Fatal(err)
			}
			defer cl.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()

			if _, err := cl.Enqueue(ctx, retsu.Job{Queue: "long"}); err != nil {
				t.Fatal(err)
			}
			held, err := cl.Lease(ctx, "long", "w", 1, time.Minute, time.Second)
			if err != nil || len(held) != 1 {
				t.Fatal(held, err)
			}
			// A delayed job must take about as long as it asked for.
			delayed := func(when string) {
				t.Helper()
				start := time.Now()
				if _, err := cl.Enqueue(ctx, retsu.Job{Queue: "delayed", Delay: 500 * time.Millisecond}); err != nil {
					t.Fatal(when, err)
				}
				js, err := cl.Lease(ctx, "delayed", "w", 1, time.Minute, 5*time.Second)
				took := time.Since(start)
				if err != nil || len(js) != 1 || took < 400*time.Millisecond || took > 3*time.Second {
					t.Errorf("%s: a job delayed by 500ms took %v (%d jobs, %v)", when, took, len(js), err)
				}
			}
			delayed("before the jump")
			bad := c.leader()
			clocks[c.index(bad)].Store(int64(jump))
			delayed("while the wrong clock leads")
			c.kill(bad)
			c.leader()
			delayed("once another node leads")

			ok, err := cl.Settle(ctx, []*pb.Settlement{{Id: held[0].Id, Token: held[0].Token, Action: pb.Settlement_ACTION_ACK}})
			if err != nil || !ok[0] {
				t.Errorf("a one-minute lease ended early: %v, %v", ok, err)
			}
		})
	}
}

// When every clock has moved on, as after an outage, late jobs are due at once.
func TestTimeFollowsAnOutage(t *testing.T) {
	t.Parallel()
	ctx, cl, clocks := startSkewed(t)
	if _, err := cl.Enqueue(ctx, retsu.Job{Queue: "q", Delay: time.Hour}); err != nil {
		t.Fatal(err)
	}
	for i := range clocks {
		clocks[i].Store(int64(2 * time.Hour))
	}
	if js, err := cl.Lease(ctx, "q", "w", 1, time.Minute, 5*time.Second); err != nil || len(js) != 1 {
		t.Errorf("the job never came due: %v, %v", js, err)
	}
}

// When most clocks fall behind the log, as they also seem to if an earlier
// version let it run ahead, time must keep moving.
func TestTimeNeverStops(t *testing.T) {
	t.Parallel()
	ctx, cl, clocks := startSkewed(t)
	for i := range clocks[:2] {
		clocks[i].Store(int64(-time.Hour))
	}
	time.Sleep(2500 * time.Millisecond) // for the nodes to compare clocks again
	if _, err := cl.Enqueue(ctx, retsu.Job{Queue: "q", Delay: 500 * time.Millisecond}); err != nil {
		t.Fatal(err)
	}
	if js, err := cl.Lease(ctx, "q", "w", 1, time.Minute, 5*time.Second); err != nil || len(js) != 1 {
		t.Errorf("the job never came due: %v, %v", js, err)
	}
}

func startSkewed(t *testing.T) (context.Context, *retsu.Client, skewed) {
	clocks := make(skewed, 3)
	c := startCluster(t, 3, clocks.tune)
	c.leader()
	c.waitForVersion(fsm.Version)
	cl, err := retsu.Dial(c.addrs())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(func() { cancel(); cl.Close() })
	return ctx, cl, clocks
}
