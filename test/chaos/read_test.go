package chaos

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/suka712/retsu"
	pb "github.com/suka712/retsu/api/retsuv1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// TestNewLeaderKnowsEveryJob kills the leader as soon as it has accepted a job
// and asks the others for that job until one of them, as the new leader, answers.
// It may take its time, but it must not say that there is no such job.
func TestNewLeaderKnowsEveryJob(t *testing.T) {
	t.Parallel()
	c := startCluster(t, 3, nil)
	c.leader()
	cl, err := retsu.Dial(c.addrs())
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	for range 5 {
		old := c.leader()
		r, err := cl.Enqueue(ctx, retsu.Job{Queue: "q"})
		if err != nil {
			t.Fatal(err)
		}
		c.kill(old)
		// Draw out the moment in which a new leader finds out what is committed.
		for _, m := range c.members {
			c.net.slow(m.cfg.ID, 4000)
		}
		var wg sync.WaitGroup
		actx, answered := context.WithTimeout(ctx, 15*time.Second)
		defer answered()
		for _, m := range c.members {
			if m == old {
				continue
			}
			conn, err := grpc.NewClient(m.cfg.APIAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			wg.Go(func() {
				for actx.Err() == nil {
					_, err := pb.NewRetsuClient(conn).GetJob(actx, &pb.GetJobRequest{Id: r.ID})
					if err == nil {
						answered()
					} else if status.Code(err) == codes.NotFound {
						t.Errorf("new leader denies job %d, which was accepted", r.ID)
						answered()
					}
					time.Sleep(time.Millisecond)
				}
			})
		}
		wg.Wait()
		if ctx.Err() != nil || actx.Err() == context.DeadlineExceeded {
			t.Fatal("nobody answered")
		}
		for _, m := range c.members {
			c.net.slow(m.cfg.ID, 0)
		}
		c.restart(old)
	}
}
