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
