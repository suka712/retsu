package chaos

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/suka712/retsu"
	"github.com/suka712/retsu/internal/node"
)

// BenchmarkRoundTrip enqueues to three nodes that are 10 ms apart, there and back.
// Give it -benchtime 5s or so, and TMPDIR on a real disk.
func BenchmarkRoundTrip(b *testing.B) {
	for _, callers := range []int{1, 64, 256, 1024} {
		b.Run(fmt.Sprint("callers=", callers), func(b *testing.B) {
			wire := newNetwork()
			wire.delay = 5 * time.Millisecond
			c := startClusterOn(b, wire, 3, func(_ int, cfg *node.Config) {
				cfg.ElectionTimeout, cfg.SegmentSize = time.Second, 64<<20
			})
			// Callers sit beside the leader, as in the README's measurements.
			cl, err := retsu.Dial([]string{c.leader().cfg.APIAddr})
			if err != nil {
				b.Fatal(err)
			}
			defer cl.Close()
			job := retsu.Job{Queue: "q", Payload: make([]byte, 128)}
			if _, err := cl.Enqueue(context.Background(), job); err != nil {
				b.Fatal(err)
			}
			var (
				mu   sync.Mutex
				took []time.Duration
				wg   sync.WaitGroup
			)
			next := make(chan struct{}, callers)
			for range callers {
				wg.Go(func() {
					var mine []time.Duration
					for range next {
						t := time.Now()
						if _, err := cl.Enqueue(context.Background(), job); err != nil {
							b.Error(err)
							return
						}
						mine = append(mine, time.Since(t))
					}
					mu.Lock()
					took = append(took, mine...)
					mu.Unlock()
				})
			}
			for b.Loop() {
				next <- struct{}{}
			}
			close(next)
			wg.Wait()
			slices.Sort(took)
			b.ReportMetric(0, "ns/op")
			b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "jobs/s")
			b.ReportMetric(float64(took[len(took)/2].Microseconds())/1000, "p50-ms")
			b.ReportMetric(float64(took[len(took)*99/100].Microseconds())/1000, "p99-ms")
		})
	}
}

// BenchmarkDelivery times a job from being enqueued to reaching a worker that was
// waiting for it, with nodes 10 ms apart. Run it as BenchmarkRoundTrip.
func BenchmarkDelivery(b *testing.B) {
	wire := newNetwork()
	wire.delay = 5 * time.Millisecond
	c := startClusterOn(b, wire, 3, func(_ int, cfg *node.Config) {
		cfg.ElectionTimeout, cfg.SegmentSize = time.Second, 64<<20
	})
	cl, err := retsu.Dial([]string{c.leader().cfg.APIAddr})
	if err != nil {
		b.Fatal(err)
	}
	defer cl.Close()
	ctx, stop := context.WithCancel(context.Background())
	var worker sync.WaitGroup
	got := make(chan time.Time, 1)
	w := &retsu.Worker{Client: cl, Queue: "q", Handler: func(context.Context, *retsu.Task) error {
		got <- time.Now()
		return nil
	}}
	worker.Go(func() { w.Run(ctx) })
	defer worker.Wait()
	defer stop()
	var took []time.Duration
	for b.Loop() {
		start := time.Now()
		if _, err := cl.Enqueue(ctx, retsu.Job{Queue: "q", Payload: make([]byte, 128)}); err != nil {
			b.Fatal(err)
		}
		took = append(took, (<-got).Sub(start))
		time.Sleep(30 * time.Millisecond) // let the worker settle and wait again
	}
	slices.Sort(took)
	b.ReportMetric(0, "ns/op")
	b.ReportMetric(float64(took[len(took)/2].Microseconds())/1000, "p50-ms")
	b.ReportMetric(float64(took[len(took)*99/100].Microseconds())/1000, "p99-ms")
}
