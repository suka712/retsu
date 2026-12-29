package node

import (
	"context"
	"errors"
	"sync"
	"syscall"
	"testing"
	"time"

	pb "github.com/suka712/retsu/api/retsuv1"
	"github.com/suka712/retsu/test/ports"
)

// open is Open, except that it waits for a port that was in use until just now. See
// ports.Again.
func open(cfg Config) (*Node, error) {
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		n, err := Open(cfg)
		if !errors.Is(err, syscall.EADDRINUSE) || time.Now().After(deadline) {
			return n, err
		}
	}
}

// openOne starts a cluster of one and waits until it leads.
func openOne(t *testing.T, set ...func(*Config)) *Node {
	t.Helper()
	addr := ports.Addr(t)
	cfg := Config{
		ID: "n1", DataDir: t.TempDir(), RaftAddr: addr, SegmentSize: 1 << 20,
		Peers: []Peer{{ID: "n1", RaftAddr: addr}}, ElectionTimeout: 100 * time.Millisecond,
	}
	for _, f := range set {
		f(&cfg)
	}
	n, err := open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { n.Kill() })
	eventually(t, "a leader", func() bool {
		_, ok := n.Now()
		return ok && n.IsLeader() && n.fsm.Version() == n.fsm.MaxVersion
	})
	return n
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); !ok(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("still waiting for %s", what)
		}
	}
}

func (n *Node) put(t *testing.T, op *pb.Op) {
	t.Helper()
	if _, err := n.Propose(t.Context(), op); err != nil {
		t.Fatal(err)
	}
}

func enqueueOp(jobs ...*pb.NewJob) *pb.Op {
	return &pb.Op{Op: &pb.Op_Enqueue{Enqueue: &pb.EnqueueRequest{Jobs: jobs}}}
}

// consumer asks for jobs and waits; its answer arrives on the channel.
func (n *Node) consumer(t *testing.T, queue string, wait time.Duration) <-chan []*pb.LeasedJob {
	t.Helper()
	got := make(chan []*pb.LeasedJob, 1)
	go func() {
		res, err := n.Lease(context.Background(), &pb.LeaseRequest{Queue: queue, Worker: "w", MaxJobs: 5, LeaseMs: 60_000, WaitMs: wait.Milliseconds()})
		if err != nil {
			t.Error(err)
		}
		got <- res.GetJobs()
	}()
	eventually(t, "the consumer to wait", func() bool { return !n.waiters.empty() })
	return got
}

func TestLeaseRidesWithTheJob(t *testing.T) {
	n := openOne(t)
	got := n.consumer(t, "q", 10*time.Second)
	before := n.raft.LastIndex()
	n.put(t, enqueueOp(&pb.NewJob{Queue: "q"}))
	if jobs := <-got; len(jobs) != 1 {
		t.Fatalf("got %d jobs, want 1", len(jobs))
	}
	if used := n.raft.LastIndex() - before; used != 1 {
		t.Errorf("enqueue and lease took %d log entries, want 1", used)
	}
}

func TestLeaseThatRodeForNothingWaitsOn(t *testing.T) {
	n := openOne(t)
	key := &pb.NewJob{Queue: "q", UniqueKey: "k", UniqueTtlMs: 60_000}
	n.put(t, enqueueOp(key))
	if jobs := n.take(t, "q"); len(jobs) != 1 {
		t.Fatalf("got %d jobs, want 1", len(jobs))
	}
	got := n.consumer(t, "q", 10*time.Second)
	n.put(t, enqueueOp(key)) // a duplicate: there is nothing to lease
	eventually(t, "the consumer to wait again", func() bool { return !n.waiters.empty() })
	select {
	case jobs := <-got:
		t.Fatalf("consumer stopped waiting with %d jobs", len(jobs))
	default:
	}
	n.put(t, enqueueOp(&pb.NewJob{Queue: "q"}))
	if jobs := <-got; len(jobs) != 1 {
		t.Fatalf("got %d jobs, want 1", len(jobs))
	}
}

// take leases jobs that are already there.
func (n *Node) take(t *testing.T, queue string) []*pb.LeasedJob {
	t.Helper()
	res, err := n.Lease(t.Context(), &pb.LeaseRequest{Queue: queue, Worker: "w", MaxJobs: 5, LeaseMs: 60_000})
	if err != nil {
		t.Fatal(err)
	}
	return res.Jobs
}

// Leases must not ride for jobs that nobody may have yet.
func TestLeaseStaysBehind(t *testing.T) {
	n := openOne(t)
	n.put(t, &pb.Op{Op: &pb.Op_PutQueue{PutQueue: &pb.PutQueueRequest{Name: "paused", Config: &pb.QueueConfig{Paused: true}}}})
	n.put(t, &pb.Op{Op: &pb.Op_PutQueue{PutQueue: &pb.PutQueueRequest{Name: "busy", Config: &pb.QueueConfig{MaxInFlight: 1}}}})
	n.put(t, enqueueOp(&pb.NewJob{Queue: "busy"}))
	n.take(t, "busy")
	for _, q := range []string{"paused", "busy", "later"} {
		n.waiters.add(&pb.LeaseRequest{Queue: q, MaxJobs: 1})
		job := &pb.NewJob{Queue: q}
		if q == "later" {
			job.DelayMs = 60_000
		}
		if rode := n.ride([]*proposal{{op: enqueueOp(job)}}, 0); len(rode) != 0 {
			t.Errorf("queue %q: %d leases rode along, want none", q, len(rode))
		}
	}
}

// TestRateLimitWakesConsumers has consumers wait on a queue that lets through a job
// every 50 ms. Nothing else happens there that would wake them.
func TestRateLimitWakesConsumers(t *testing.T) {
	n := openOne(t)
	n.put(t, &pb.Op{Op: &pb.Op_PutQueue{PutQueue: &pb.PutQueueRequest{Name: "q", Config: &pb.QueueConfig{RateJobs: 20, RateBurst: 1}}}})
	const jobs = 10
	for range jobs {
		n.put(t, enqueueOp(&pb.NewJob{Queue: "q"}))
	}
	start := time.Now()
	var wg sync.WaitGroup
	for range jobs {
		wg.Go(func() {
			res, err := n.Lease(t.Context(), &pb.LeaseRequest{Queue: "q", Worker: "w", MaxJobs: 5, LeaseMs: 60_000, WaitMs: 10_000})
			if err != nil || len(res.Jobs) != 1 {
				t.Errorf("a consumer got %v, %v", res, err)
			}
		})
	}
	wg.Wait()
	// The first goes at once and the second may be 20 ms early.
	if took := time.Since(start); took < 420*time.Millisecond || took > 2*time.Second {
		t.Errorf("%d jobs took %v, want about 450ms", jobs, took)
	}
}

// TestStopWhileBecomingLeader stops nodes at about the time that they catch up with
// the log. Raft may then never answer, which must not keep them from stopping.
func TestStopWhileBecomingLeader(t *testing.T) {
	t.Parallel()
	for i := range 40 {
		t.Run("", func(t *testing.T) {
			t.Parallel()
			n := openOne(t)
			cfg := n.cfg
			n.Kill()
			n, err := open(cfg)
			if err != nil {
				t.Fatal(err)
			}
			for !n.IsLeader() {
				time.Sleep(100 * time.Microsecond)
			}
			time.Sleep(time.Duration(i) * 100 * time.Microsecond)
			stopped := make(chan struct{})
			go func() { n.Kill(); close(stopped) }()
			select {
			case <-stopped:
			case <-time.After(10 * time.Second):
				t.Fatal("the node does not stop")
			}
		})
	}
}
