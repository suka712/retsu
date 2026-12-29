package chaos

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"runtime/pprof"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/suka712/retsu"
	pb "github.com/suka712/retsu/api/retsuv1"
)

const (
	queueName = "chaos"
	// maxBacklog pauses producers, so that the queue drains soon after they
	// stop however long the test ran.
	maxBacklog = 2000
)

// workload enqueues numbered jobs and handles them, recording what the cluster
// promised and what it delivered.
type workload struct {
	t       *testing.T
	clients []*retsu.Client
	next    atomic.Int64
	stop    context.CancelFunc
	wg      sync.WaitGroup
	workers context.CancelFunc
	wwg     sync.WaitGroup

	mu        sync.Mutex
	accepted  map[int]uint64 // number to job id, for enqueues that succeeded
	uncertain int
	runs      map[int]map[uint64]int // number to job id to times handled
	succeeded map[int]bool
	tokens    map[uint64]bool
	total     int
	after     map[int][]int // number to those of the jobs that it runs after
	workflows bool
}

// startWorkload adds workflows only if told to, as they need a cluster of version 4.
func startWorkload(t *testing.T, addrs []string, workflows bool, opts ...retsu.Option) *workload {
	w := &workload{
		t: t, accepted: map[int]uint64{}, runs: map[int]map[uint64]int{},
		succeeded: map[int]bool{}, tokens: map[uint64]bool{}, after: map[int][]int{},
		workflows: workflows,
	}
	client := func() *retsu.Client {
		c, err := retsu.Dial(addrs, opts...)
		if err != nil {
			t.Fatal(err)
		}
		w.clients = append(w.clients, c)
		return c
	}
	quiet := slog.New(slog.DiscardHandler)
	wctx, stopWorkers := context.WithCancel(context.Background())
	w.workers = stopWorkers
	for range 3 {
		worker := &retsu.Worker{Client: client(), Queue: queueName, Handler: w.handle, Concurrency: 32, Lease: 2 * time.Second, Logger: quiet}
		w.wwg.Go(func() { worker.Run(wctx) })
	}
	ctx, stop := context.WithCancel(context.Background())
	w.stop = stop
	for range 4 {
		c := client()
		for range 8 {
			w.wg.Go(func() { w.produce(ctx, c) })
		}
	}
	return w
}

// body is the payload of job n: its number, and up to 2 KB that follow from it.
func body(n int) []byte {
	b := []byte(strconv.Itoa(n) + " ")
	return append(b, bytes.Repeat([]byte{byte('a' + n%26)}, n*n%2000)...)
}

func (w *workload) produce(ctx context.Context, c *retsu.Client) {
	for ctx.Err() == nil {
		w.mu.Lock()
		full := len(w.accepted)-len(w.succeeded) > maxBacklog
		w.mu.Unlock()
		if full {
			time.Sleep(5 * time.Millisecond)
			continue
		}
		// One in ten is a workflow, in which each job may run after any before it.
		size := 1
		if w.workflows && rand.IntN(10) == 0 {
			size += rand.IntN(5)
		}
		last := int(w.next.Add(int64(size)))
		jobs, first := make([]retsu.Job, size), last-size+1
		w.mu.Lock()
		for i := range jobs {
			n := first + i
			jobs[i] = retsu.Job{Queue: queueName, Payload: body(n), MaxAttempts: 1000, Priority: n % 10}
			for before := range i {
				if rand.IntN(2) == 0 {
					jobs[i].AfterIndex = append(jobs[i].AfterIndex, before)
					w.after[n] = append(w.after[n], first+before)
				}
			}
		}
		w.mu.Unlock()
		// Not ctx: every enqueue started is seen through.
		ectx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		r, err := c.EnqueueMany(ectx, jobs)
		cancel()
		w.mu.Lock()
		if err != nil {
			w.uncertain += size
			w.t.Logf("enqueue %d to %d: %v", first, last, err)
		} else {
			for i := range r {
				w.accepted[first+i] = r[i].ID
			}
		}
		w.mu.Unlock()
		time.Sleep(rand.N(10 * time.Millisecond))
	}
}

func (w *workload) handle(ctx context.Context, t *retsu.Task) error {
	number, _, _ := strings.Cut(string(t.Payload), " ")
	n, err := strconv.Atoi(number)
	if err != nil || !bytes.Equal(t.Payload, body(n)) {
		w.t.Errorf("corrupt payload %q", t.Payload)
		return nil
	}
	w.mu.Lock()
	if w.tokens[t.Token] {
		w.t.Errorf("token %d granted twice", t.Token)
	}
	w.tokens[t.Token] = true
	if w.runs[n] == nil {
		w.runs[n] = map[uint64]int{}
	}
	w.runs[n][t.ID]++
	w.total++
	for _, before := range w.after[n] {
		if !w.succeeded[before] {
			w.t.Errorf("job %d ran before job %d had finished", n, before)
		}
	}
	w.mu.Unlock()

	switch r := rand.IntN(100); {
	case r < 3:
		return retsu.RetryAfter(errors.New("flaky"), 50*time.Millisecond)
	case r < 5:
		time.Sleep(3 * time.Second) // outlives the lease, so renewal matters
	default:
		time.Sleep(rand.N(5 * time.Millisecond))
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	w.mu.Lock()
	w.succeeded[n] = true
	w.mu.Unlock()
	return nil
}

// finish stops producing, waits for the healed cluster to drain, and checks
// every promise.
func (w *workload) finish() *pb.QueueInfo {
	w.t.Helper()
	w.stop()
	w.wg.Wait()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	var q *pb.QueueInfo
	for {
		qs, err := w.clients[0].Queues(ctx)
		if err != nil {
			pprof.Lookup("goroutine").WriteTo(os.Stderr, 2) // where is it stuck?
			w.t.Fatalf("cluster did not recover: %v", err)
		}
		for _, x := range qs {
			if x.Name == queueName {
				q = x
			}
		}
		if q != nil && q.Ready+q.Scheduled+q.Waiting+q.Leased == 0 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	w.workers()
	w.wwg.Wait()
	for _, c := range w.clients {
		c.Close()
	}

	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.accepted) == 0 {
		w.t.Fatal("no jobs were accepted; the test proved nothing")
	}
	lost, doubled := 0, 0
	for n := range w.accepted {
		if !w.succeeded[n] {
			lost++
		}
	}
	for n, ids := range w.runs {
		if len(ids) > 1 {
			doubled++
		}
		if id, ok := w.accepted[n]; ok && ids[id] == 0 {
			w.t.Errorf("job %d: told id %d, but ran as %v", n, id, ids)
		}
	}
	if lost > 0 {
		w.t.Errorf("LOST: %d accepted jobs never completed", lost)
	}
	if doubled > 0 {
		w.t.Errorf("DUPLICATED: %d enqueues created more than one job", doubled)
	}
	// Enqueues that gave up are the only slack allowed between what we were
	// told and what the cluster holds.
	if n := int(q.EnqueuedTotal); n < len(w.accepted) || n > len(w.accepted)+w.uncertain {
		w.t.Errorf("cluster holds %d jobs; accepted %d, uncertain %d", n, len(w.accepted), w.uncertain)
	}
	if q.CompletedTotal != q.EnqueuedTotal || q.Dead != 0 {
		w.t.Errorf("enqueued %d but completed %d, dead %d", q.EnqueuedTotal, q.CompletedTotal, q.Dead)
	}
	w.t.Logf("%d jobs accepted, %d uncertain, 0 tolerated losses; handled %d times (%d redeliveries, %d leases expired)",
		len(w.accepted), w.uncertain, w.total, w.total-len(w.runs), q.ExpiredTotal)
	return q
}

// nemesis runs random faults until the deadline, returning how many of each.
func nemesis(t *testing.T, d time.Duration, faults map[string]func(r *rand.Rand)) {
	seed := uint64(time.Now().UnixNano())
	t.Logf("seed %d", seed)
	r := rand.New(rand.NewPCG(seed, 0))
	names := make([]string, 0, len(faults))
	for name := range faults {
		names = append(names, name)
	}
	counts := map[string]int{}
	// Go through every kind before repeating any, in a new order each round.
	for start, i := time.Now(), 0; time.Since(start) < d; i++ {
		if i%len(names) == 0 {
			r.Shuffle(len(names), func(a, b int) { names[a], names[b] = names[b], names[a] })
		}
		name := names[i%len(names)]
		faults[name](r)
		counts[name]++
		time.Sleep(300*time.Millisecond + time.Duration(r.IntN(700))*time.Millisecond)
	}
	t.Log("faults: " + fmt.Sprint(counts))
}
