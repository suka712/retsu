package main

import (
	"context"
	"encoding/binary"
	"errors"
	"flag"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/suka712/retsu"
)

type latencies struct {
	mu sync.Mutex
	d  []time.Duration
}

func (l *latencies) add(d time.Duration) {
	l.mu.Lock()
	l.d = append(l.d, d)
	l.mu.Unlock()
}

func (l *latencies) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.d) == 0 {
		return "no samples"
	}
	slices.Sort(l.d)
	at := func(q float64) time.Duration { return l.d[int(q*float64(len(l.d)-1))].Round(10 * time.Microsecond) }
	return fmt.Sprintf("p50 %v  p90 %v  p99 %v  p99.9 %v  max %v", at(.5), at(.9), at(.99), at(.999), at(1))
}

func runBench(ctx context.Context, fs *flag.FlagSet, args []string) error {
	mode := fs.String("mode", "e2e", "enqueue: producers only. e2e: producers and workers flat out.\nlatency: jobs arrive at -rate regardless of how fast they are handled")
	dur := fs.Duration("time", 10*time.Second, "how long to run")
	producers := fs.Int("producers", 64, "concurrent enqueue calls")
	batch := fs.Int("batch", 1, "jobs per enqueue call")
	size := fs.Int("size", 128, "payload bytes")
	workers := fs.Int("workers", 4, "workers")
	conc := fs.Int("concurrency", 256, "jobs in progress per worker")
	rate := fs.Int("rate", 1000, "jobs per second, for -mode latency")
	backlog := fs.Int("backlog", 20_000, "producers pause while more jobs than this are unfinished, for -mode e2e")
	fs.Parse(args)
	if *size < 8 {
		return errors.New("-size must be at least 8")
	}
	c, err := dial()
	if err != nil {
		return err
	}
	defer c.Close()
	name := fmt.Sprint("bench-", time.Now().UnixNano())

	var (
		enqueued, completed atomic.Int64
		failed              atomic.Int64
		firstError          sync.Once
		calls, delivery     latencies
		producing, consumer sync.WaitGroup
	)
	job := func(stamp time.Time) retsu.Job {
		p := make([]byte, *size)
		binary.LittleEndian.PutUint64(p, uint64(stamp.UnixNano()))
		return retsu.Job{Queue: name, Kind: "bench", Payload: p}
	}

	wctx, stopWorkers := context.WithCancel(ctx)
	defer stopWorkers()
	if *mode != "enqueue" {
		for range *workers {
			w := &retsu.Worker{Client: c, Queue: name, Concurrency: *conc, Handler: func(_ context.Context, t *retsu.Task) error {
				delivery.add(time.Since(time.Unix(0, int64(binary.LittleEndian.Uint64(t.Payload)))))
				completed.Add(1)
				return nil
			}}
			consumer.Go(func() { w.Run(wctx) })
		}
	}

	pctx, stopProducers := context.WithTimeout(ctx, *dur)
	defer stopProducers()
	start := time.Now()
	send := func(stamp time.Time) {
		jobs := make([]retsu.Job, *batch)
		for i := range jobs {
			jobs[i] = job(stamp)
		}
		t := time.Now()
		// Not pctx: a call cut off at the end would count for nothing.
		if _, err := c.EnqueueMany(ctx, jobs); err != nil {
			failed.Add(1)
			firstError.Do(func() { fmt.Println("enqueue failed:", err) })
			time.Sleep(10 * time.Millisecond)
			return
		}
		calls.add(time.Since(t))
		enqueued.Add(int64(len(jobs)))
	}
	switch *mode {
	case "enqueue", "e2e":
		for range *producers {
			producing.Go(func() {
				for pctx.Err() == nil {
					if *mode == "e2e" && enqueued.Load()-completed.Load() > int64(*backlog) {
						time.Sleep(time.Millisecond)
						continue
					}
					send(time.Now())
				}
			})
		}
	case "latency":
		// Each job is timed from when it was due to be sent, so a stall is
		// charged to every job it held up.
		*batch = 1
		gap := time.Second / time.Duration(*rate)
		for i := 0; pctx.Err() == nil; i++ {
			due := start.Add(time.Duration(i) * gap)
			time.Sleep(time.Until(due))
			producing.Go(func() { send(due) })
		}
	default:
		return fmt.Errorf("unknown mode %q", *mode)
	}
	producing.Wait()
	sent := time.Since(start)
	fmt.Printf("enqueued   %d jobs, %.0f/s\n", enqueued.Load(), float64(enqueued.Load())/sent.Seconds())
	fmt.Printf("  call     %v\n", &calls)
	if n := failed.Load(); n > 0 {
		fmt.Printf("  FAILED   %d calls; the numbers above mean little\n", n)
	}
	if *mode == "enqueue" {
		return nil
	}
	for completed.Load() < enqueued.Load() && ctx.Err() == nil {
		time.Sleep(time.Millisecond)
	}
	took := time.Since(start)
	stopWorkers()
	consumer.Wait()
	fmt.Printf("completed  %d jobs, %.0f/s\n", completed.Load(), float64(completed.Load())/took.Seconds())
	fmt.Printf("  delivery %v\n", &delivery)
	return nil
}
