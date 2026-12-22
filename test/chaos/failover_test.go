package chaos

import (
	"context"
	"flag"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/suka712/retsu"
)

var (
	failovers       = flag.Int("chaos.failovers", 0, "leader kills to time in TestFailoverTime; 0 skips it")
	electionTimeout = flag.Duration("chaos.election-timeout", time.Second, "server setting for TestFailoverTime")
)

// TestFailoverTime measures how long enqueues stall when the leader is killed.
// It does not run in parallel: other load would distort it.
func TestFailoverTime(t *testing.T) {
	if *failovers == 0 {
		t.Skip("set -chaos.failovers to measure")
	}
	p := startProcesses(t, 3, "-election-timeout", electionTimeout.String())
	p.leader()

	// Probe steadily from several clients, so that one unlucky client backing
	// off does not stand in for the cluster, nor hide behind the others.
	const clients = 8
	ctx, stop := context.WithCancel(context.Background())
	acks := make([][]time.Time, clients)
	var wg sync.WaitGroup
	for i := range clients {
		c, err := retsu.Dial(p.addrs)
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		wg.Go(func() {
			for ctx.Err() == nil {
				if _, err := c.Enqueue(ctx, retsu.Job{Queue: "probe"}); err == nil {
					acks[i] = append(acks[i], time.Now())
				}
				time.Sleep(5 * time.Millisecond)
			}
		})
	}
	var kills []time.Time
	var elections []time.Duration
	for range *failovers {
		time.Sleep(700 * time.Millisecond)
		l := p.leader()
		p.kill(l)
		kills = append(kills, time.Now())
		p.leader()
		elections = append(elections, time.Since(kills[len(kills)-1]).Round(time.Millisecond))
		time.Sleep(time.Second)
		p.start(l)
	}
	time.Sleep(time.Second)
	stop()
	wg.Wait()

	var stalls []time.Duration
	for _, k := range kills {
		for _, a := range acks {
			i := slices.IndexFunc(a, k.Before)
			if i < 0 {
				t.Fatal("a client never recovered")
			}
			stalls = append(stalls, a[i].Sub(k).Round(time.Millisecond))
		}
	}
	slices.Sort(stalls)
	slices.Sort(elections)
	n := len(stalls)
	t.Logf("new leader after: median %v, worst %v", elections[len(elections)/2], elections[len(elections)-1])
	t.Logf("client's next enqueue after: median %v, p90 %v, worst %v", stalls[n/2], stalls[n*9/10], stalls[n-1])
}
