package chaos

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/suka712/retsu"
	"github.com/suka712/retsu/internal/fsm"
)

// TestRateOutlivesLeaders kills the leader again and again while workers empty a
// queue with a rate limit. No leader may start counting afresh.
func TestRateOutlivesLeaders(t *testing.T) {
	t.Parallel()
	const (
		jobs   = 250
		period = 20 * time.Millisecond // per job
		burst  = 3
	)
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
	if err := cl.ConfigureQueue(ctx, "q", retsu.QueueConfig{RateLimit: 1, RatePeriod: period, RateBurst: burst}); err != nil {
		t.Fatal(err)
	}
	batch := make([]retsu.Job, jobs)
	for i := range batch {
		batch[i].Queue = "q"
	}
	if _, err := cl.EnqueueMany(ctx, batch); err != nil {
		t.Fatal(err)
	}
	stop := make(chan struct{})
	killed := make(chan int)
	go func() {
		n := 0
		defer func() { killed <- n }()
		for {
			select {
			case <-stop:
				return
			case <-time.After(1200 * time.Millisecond):
			}
			l := c.leader()
			c.kill(l)
			c.restart(l)
			n++
		}
	}()

	// The time in a lease is the cluster's, so it can be checked to the millisecond.
	const lease = time.Hour
	var at []int64
	for len(at) < jobs && ctx.Err() == nil {
		js, err := cl.Lease(ctx, "q", "w", 10, lease, time.Second)
		if err != nil {
			continue // a leader is gone; any jobs it had just leased are missed here
		}
		for _, j := range js {
			at = append(at, j.LeaseUntilMs-lease.Milliseconds())
		}
		if len(js) == 0 && len(at) > jobs*9/10 {
			break
		}
	}
	close(stop)
	n := <-killed
	if len(at) < jobs*9/10 || n < 3 {
		t.Fatalf("saw %d of %d jobs and killed %d leaders", len(at), jobs, n)
	}
	slices.Sort(at)
	for i := range at {
		for k := i + 1; k < len(at); k++ {
			// Half a slice of time more, as jobs may be handed out that much late.
			if most := float64(at[k]-at[i])/float64(period.Milliseconds()) + burst + 0.5; float64(k-i+1) > most {
				t.Fatalf("%d jobs within %d ms, over %.1f", k-i+1, at[k]-at[i], most)
			}
		}
	}
	took := time.Duration(at[len(at)-1]-at[0]) * time.Millisecond
	t.Logf("%d jobs in %v with %d leaders killed; %v would be the limit", len(at), took, n, jobs*period)
}
