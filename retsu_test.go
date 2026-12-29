package retsu_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/suka712/retsu"
	pb "github.com/suka712/retsu/api/retsuv1"
	"github.com/suka712/retsu/internal/node"
	"github.com/suka712/retsu/internal/server"
)

func freeAddr(t testing.TB) string {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

// startNode runs a node with its API; peers nil makes it a cluster of one.
func startNode(t testing.TB, id string, tokens server.Tokens, peers []node.Peer, join bool) (*node.Node, node.Peer) {
	self := node.Peer{ID: id, RaftAddr: freeAddr(t), APIAddr: freeAddr(t)}
	for _, p := range peers {
		if p.ID == id {
			self = p
		}
	}
	if peers == nil && !join {
		peers = []node.Peer{self}
	}
	n, err := node.Open(node.Config{ID: id, DataDir: t.TempDir(), RaftAddr: self.RaftAddr, APIAddr: self.APIAddr,
		Peers: peers, ElectionTimeout: 200 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	l, err := net.Listen("tcp", self.APIAddr)
	if err != nil {
		t.Fatal(err)
	}
	s := server.New(n, tokens)
	go s.Serve(l)
	t.Cleanup(func() { s.Stop(); n.Kill() })
	return n, self
}

func dial(t testing.TB, addr string, opts ...retsu.Option) (*retsu.Client, context.Context) {
	c, err := retsu.Dial([]string{addr}, opts...)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(func() { cancel(); c.Close() })
	return c, ctx
}

func single(t *testing.T) (*retsu.Client, context.Context) {
	t.Parallel()
	_, p := startNode(t, "n1", server.Tokens{}, nil, false)
	return dial(t, p.APIAddr)
}

// work runs a worker until the test ends or stop is called, which waits for it.
func work(t *testing.T, w retsu.Worker) (stop func()) {
	w.Queue, w.Logger = "q", slog.New(slog.DiscardHandler)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := w.Run(ctx); err != nil {
			t.Error(err)
		}
	}()
	stop = func() { cancel(); <-done }
	t.Cleanup(stop)
	return stop
}

func eventually(t *testing.T, what string, f func() bool) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		if f() {
			return
		}
	}
	t.Fatalf("timed out waiting: %s", what)
}

func gone(ctx context.Context, c *retsu.Client, id uint64) func() bool {
	return func() bool { _, err := c.Job(ctx, id); return errors.Is(err, retsu.ErrNotFound) }
}

func must(t *testing.T, r retsu.Receipt, err error) uint64 {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
	return r.ID
}

func TestWorkerRetriesUntilSuccess(t *testing.T) {
	c, ctx := single(t)
	var attempts []int
	work(t, retsu.Worker{Client: c, Concurrency: 1, Handler: func(_ context.Context, task *retsu.Task) error {
		attempts = append(attempts, task.Attempt)
		switch task.Attempt {
		case 1:
			return retsu.RetryAfter(errors.New("busy"), 10*time.Millisecond)
		case 2:
			panic("bug")
		}
		return nil
	}})
	if err := c.ConfigureQueue(ctx, "q", retsu.QueueConfig{BackoffBase: 10 * time.Millisecond}); err != nil {
		t.Fatal(err)
	}
	r, err := c.Enqueue(ctx, retsu.Job{Queue: "q"})
	id := must(t, r, err)
	eventually(t, "job completes", gone(ctx, c, id))
	if fmt.Sprint(attempts) != "[1 2 3]" {
		t.Fatalf("attempts %v", attempts)
	}
}

func TestDeadLetterAndRequeue(t *testing.T) {
	c, ctx := single(t)
	var fixed atomic.Bool
	work(t, retsu.Worker{Client: c, Handler: retsu.Kinds(map[string]retsu.Handler{
		"a": func(context.Context, *retsu.Task) error {
			if fixed.Load() {
				return nil
			}
			return retsu.Permanent(errors.New("bad input \xff"))
		},
	})})
	r, err := c.Enqueue(ctx, retsu.Job{Queue: "q", Kind: "a"})
	id := must(t, r, err)
	var dead []*pb.Job
	eventually(t, "job dies", func() bool {
		dead, _ = c.Jobs(ctx, "q", pb.JobState_JOB_STATE_DEAD, 0, 10)
		return len(dead) == 1
	})
	if dead[0].LastError != "bad input " || dead[0].Attempt != 1 {
		t.Fatalf("dead job %v", dead[0])
	}
	fixed.Store(true)
	if n, err := c.RequeueDead(ctx, "q"); n != 1 || err != nil {
		t.Fatal(n, err)
	}
	eventually(t, "job completes", gone(ctx, c, id))
}

func TestLongJobKeepsItsLease(t *testing.T) {
	c, ctx := single(t)
	var runs atomic.Int32
	for range 2 {
		work(t, retsu.Worker{Client: c, Lease: 300 * time.Millisecond, Handler: func(ctx context.Context, _ *retsu.Task) error {
			runs.Add(1)
			select {
			case <-time.After(1500 * time.Millisecond):
				return nil
			case <-ctx.Done():
				return context.Cause(ctx)
			}
		}})
	}
	time.Sleep(500 * time.Millisecond) // so the lease is granted late in a long poll
	r, err := c.Enqueue(ctx, retsu.Job{Queue: "q"})
	id := must(t, r, err)
	eventually(t, "job completes", gone(ctx, c, id))
	if runs.Load() != 1 {
		t.Fatalf("ran %d times", runs.Load())
	}
}

func TestCancelStopsHandler(t *testing.T) {
	c, ctx := single(t)
	started, cause := make(chan struct{}), make(chan error, 1)
	work(t, retsu.Worker{Client: c, Lease: 300 * time.Millisecond, Handler: func(ctx context.Context, _ *retsu.Task) error {
		close(started)
		<-ctx.Done()
		cause <- context.Cause(ctx)
		return ctx.Err()
	}})
	r, err := c.Enqueue(ctx, retsu.Job{Queue: "q"})
	id := must(t, r, err)
	<-started
	if err := c.Cancel(ctx, id); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-cause:
		if !errors.Is(err, retsu.ErrLeaseLost) {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("handler never told")
	}
}

func TestShutdownFinishesOrReleases(t *testing.T) {
	c, ctx := single(t)
	started := make(chan struct{}, 2)
	stop := work(t, retsu.Worker{Client: c, ShutdownTimeout: 500 * time.Millisecond, Handler: func(ctx context.Context, task *retsu.Task) error {
		started <- struct{}{}
		if task.Kind == "quick" {
			time.Sleep(200 * time.Millisecond)
			return ctx.Err()
		}
		<-ctx.Done()
		return ctx.Err()
	}})
	r, err := c.Enqueue(ctx, retsu.Job{Queue: "q", Kind: "quick"})
	quick := must(t, r, err)
	r, err = c.Enqueue(ctx, retsu.Job{Queue: "q", Kind: "stuck"})
	stuck := must(t, r, err)
	<-started
	<-started
	stop()
	if !gone(ctx, c, quick)() {
		t.Error("job that could finish did not")
	}
	j, err := c.Job(ctx, stuck)
	if err != nil || j.State != pb.JobState_JOB_STATE_READY || j.Attempt != 0 {
		t.Errorf("stuck job not handed back: %v %v", j, err)
	}
}

func TestAbandonedLongPollLosesNoJobs(t *testing.T) {
	c, ctx := single(t)
	// Consumers that hang up at about the moment a job arrives. The server hands
	// back what it can, but a reply already on the wire is lost with its lease.
	for i := range 50 {
		pctx, cancel := context.WithCancel(ctx)
		var wg sync.WaitGroup
		var got []*pb.LeasedJob
		wg.Go(func() { got, _ = c.Lease(pctx, "q", "w", 1, 2*time.Second, time.Second) })
		wg.Go(func() { c.Enqueue(ctx, retsu.Job{Queue: "q"}) })
		time.Sleep(time.Duration(i%10) * 300 * time.Microsecond)
		cancel()
		wg.Wait()
		for _, j := range got {
			c.Settle(ctx, []*pb.Settlement{{Id: j.Id, Token: j.Token, Action: pb.Settlement_ACTION_RELEASE}})
		}
	}
	eventually(t, "every job is available again", func() bool {
		qs, _ := c.Queues(ctx)
		return len(qs) == 1 && qs[0].Ready == 50
	})
}

func TestEveryConsumerIsWoken(t *testing.T) {
	c, ctx := single(t)
	const n = 40
	var got sync.Map
	var wg sync.WaitGroup
	for range n {
		wg.Go(func() {
			js, err := c.Lease(ctx, "q", "w", 1, time.Minute, 10*time.Second)
			if err != nil || len(js) != 1 {
				t.Errorf("got %d jobs, err %v", len(js), err)
				return
			}
			got.Store(js[0].Id, true)
		})
	}
	time.Sleep(100 * time.Millisecond)
	start := time.Now()
	if _, err := c.EnqueueMany(ctx, queued(n)); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
	if d := time.Since(start); d > 3*time.Second {
		t.Errorf("wakeups took %v", d)
	}
	count := 0
	got.Range(func(any, any) bool { count++; return true })
	if count != n {
		t.Fatalf("%d distinct jobs, want %d", count, n)
	}
}

func queued(n int) []retsu.Job {
	js := make([]retsu.Job, n)
	for i := range js {
		js[i].Queue = "q"
	}
	return js
}

func TestScheduleFires(t *testing.T) {
	c, ctx := single(t)
	var ran atomic.Int32
	work(t, retsu.Worker{Client: c, Handler: func(_ context.Context, task *retsu.Task) error {
		if task.Kind == "nightly" && string(task.Payload) == "x" {
			ran.Add(1)
		}
		return nil
	}})
	s := retsu.Schedule{Name: "s", Cron: "@every 1s", Timezone: "Asia/Ho_Chi_Minh", Job: retsu.Job{Queue: "q", Kind: "nightly", Payload: []byte("x")}}
	if _, err := c.PutSchedule(ctx, s); err != nil {
		t.Fatal(err)
	}
	eventually(t, "two fires", func() bool { return ran.Load() >= 2 })
	if err := c.DeleteSchedule(ctx, "s"); err != nil {
		t.Fatal(err)
	}
	for _, cron := range []string{"nonsense", "0 0 30 2 *"} {
		s.Cron = cron
		if _, err := c.PutSchedule(ctx, s); err == nil {
			t.Errorf("accepted %q", cron)
		}
	}
}

func TestTokens(t *testing.T) {
	t.Parallel()
	n, p := startNode(t, "n1", server.Tokens{Admin: "boss", Worker: "hand", Metrics: "eye"}, nil, false)
	admin, ctx := dial(t, p.APIAddr, retsu.WithToken("boss"))
	hand, _ := dial(t, p.APIAddr, retsu.WithToken("hand"))
	if err := admin.ConfigureQueue(ctx, "q", retsu.QueueConfig{}); err != nil {
		t.Error("admin: ", err)
	}

	// A worker's token must be enough to produce and to work...
	r, err := hand.Enqueue(ctx, retsu.Job{Queue: "q"})
	id := must(t, r, err)
	work(t, retsu.Worker{Client: hand, Handler: func(context.Context, *retsu.Task) error { return nil }})
	eventually(t, "job completes", gone(ctx, admin, id))
	// ...and for nothing else.
	_, listed := hand.Jobs(ctx, "q", 0, 0, 1)
	for what, err := range map[string]error{
		"list jobs": listed, "delete a queue": hand.DeleteQueue(ctx, "q", true), "remove a node": hand.RemoveNode(ctx, "n1"),
	} {
		if err == nil || !strings.Contains(err.Error(), "admin token") {
			t.Errorf("a worker's attempt to %s gave %v", what, err)
		}
	}

	for _, opts := range [][]retsu.Option{nil, {retsu.WithToken("wrong")}, {retsu.WithToken("eye")}} {
		bad, ctx := dial(t, p.APIAddr, opts...)
		if _, err := bad.Enqueue(ctx, retsu.Job{Queue: "q"}); err == nil || !strings.Contains(err.Error(), "wrong token") {
			t.Errorf("got %v", err)
		}
	}

	h := httptest.NewServer(server.HTTP(n, server.Tokens{Metrics: "eye"}))
	defer h.Close()
	get := func(path string, auth func(*http.Request)) int {
		req, _ := http.NewRequest("GET", h.URL+path, nil)
		auth(req)
		res, err := h.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		return res.StatusCode
	}
	bearer := func(token string) func(*http.Request) {
		return func(r *http.Request) { r.Header.Set("Authorization", "Bearer "+token) }
	}
	for _, c := range []struct {
		path string
		auth func(*http.Request)
		want int
	}{
		{"/metrics", func(*http.Request) {}, 401},
		{"/metrics", bearer("boss"), 401},
		{"/metrics", bearer("eye"), 200},
		{"/metrics", func(r *http.Request) { r.SetBasicAuth("anyone", "eye") }, 200},
		{"/metrics", func(r *http.Request) { r.SetBasicAuth("eye", "") }, 401},
		{"/healthz", func(*http.Request) {}, 200},
		{"/readyz", func(*http.Request) {}, 200},
	} {
		if got := get(c.path, c.auth); got != c.want {
			t.Errorf("%s gave %d, want %d", c.path, got, c.want)
		}
	}
}

func TestLimitsAreEnforced(t *testing.T) {
	c, ctx := single(t)
	for name, j := range map[string]retsu.Job{
		"no queue": {}, "priority": {Queue: "q", Priority: 10}, "negative priority": {Queue: "q", Priority: -1},
		"payload": {Queue: "q", Payload: make([]byte, server.MaxPayload+1)},
	} {
		if _, err := c.Enqueue(ctx, j); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	// Large jobs must still fit in a reply when leased together.
	for range 20 {
		if _, err := c.Enqueue(ctx, retsu.Job{Queue: "q", Payload: make([]byte, server.MaxPayload)}); err != nil {
			t.Fatal(err)
		}
	}
	total := 0
	for total < 20 {
		js, err := c.Lease(ctx, "q", "w", 100, time.Minute, 0)
		if err != nil || len(js) == 0 {
			t.Fatal(len(js), err)
		}
		total += len(js)
	}
}

func TestQueueFull(t *testing.T) {
	c, ctx := single(t)
	if err := c.ConfigureQueue(ctx, "q", retsu.QueueConfig{MaxJobs: 5}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.EnqueueMany(ctx, queued(5)); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Enqueue(ctx, retsu.Job{Queue: "q"}); !errors.Is(err, retsu.ErrQueueFull) {
		t.Fatalf("got %v", err)
	}
	if _, err := c.Enqueue(ctx, retsu.Job{Queue: "other"}); err != nil {
		t.Fatal("another queue was affected: ", err)
	}
	work(t, retsu.Worker{Client: c, Handler: func(context.Context, *retsu.Task) error { return nil }})
	eventually(t, "room again", func() bool { _, err := c.Enqueue(ctx, retsu.Job{Queue: "q"}); return err == nil })
}

// TestWorkflow adds a whole workflow in one call: fetch two parts, then add them up
// from their results.
func TestWorkflow(t *testing.T) {
	c, ctx := single(t)
	if err := c.ConfigureQueue(ctx, "q", retsu.QueueConfig{DoneRetention: time.Hour, BackoffBase: time.Millisecond}); err != nil {
		t.Fatal(err)
	}
	jobs, err := c.EnqueueMany(ctx, []retsu.Job{
		{Queue: "q", Kind: "fetch", Payload: []byte("20")},
		{Queue: "q", Kind: "fetch", Payload: []byte("22")},
		{Queue: "q", Kind: "sum", AfterIndex: []int{0, 1}},
	})
	if err != nil {
		t.Fatal(err)
	}
	last, err := c.Enqueue(ctx, retsu.Job{Queue: "q", Kind: "report", After: []uint64{jobs[2].ID}, WhenDead: retsu.DieToo})
	if err != nil {
		t.Fatal(err)
	}
	w := &retsu.Worker{Client: c, Queue: "q", Handler: retsu.Kinds(map[string]retsu.Handler{
		"fetch": func(_ context.Context, t *retsu.Task) error {
			if t.Attempt == 1 {
				return errors.New("try again")
			}
			t.Result = t.Payload
			return nil
		},
		"sum": func(ctx context.Context, t *retsu.Task) error {
			sum := 0
			for _, id := range t.After {
				j, err := c.Job(ctx, id)
				if err != nil {
					return retsu.Permanent(err)
				}
				n, _ := strconv.Atoi(string(j.Result))
				sum += n
			}
			t.Result = strconv.AppendInt(nil, int64(sum), 10)
			return nil
		},
		"report": func(context.Context, *retsu.Task) error { return retsu.Permanent(errors.New("no paper")) },
	})}
	run, stop := context.WithCancel(ctx)
	defer stop()
	go w.Run(run)
	for {
		j, err := c.Job(ctx, last.ID)
		if err != nil {
			t.Fatal(err)
		}
		if j.State == pb.JobState_JOB_STATE_DEAD {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if j, err := c.Job(ctx, jobs[2].ID); err != nil || string(j.Result) != "42" || j.State != pb.JobState_JOB_STATE_DONE {
		t.Errorf("got %v, %v", j, err)
	}

	for what, n := range map[string][]retsu.Job{
		"an unknown job": {{Queue: "q", After: []uint64{1 << 40}}},
		"a later job":    {{Queue: "q", AfterIndex: []int{1}}, {Queue: "q"}},
		"itself":         {{Queue: "q", AfterIndex: []int{0}}},
	} {
		if _, err := c.EnqueueMany(ctx, n); err == nil {
			t.Errorf("a job could be made to run after %s", what)
		}
	}
	if _, err := c.Enqueue(ctx, retsu.Job{Queue: "q", After: []uint64{1 << 40}}); !errors.Is(err, retsu.ErrNotFound) {
		t.Errorf("running after an unknown job gave %v", err)
	}
	if j, err := c.Enqueue(ctx, retsu.Job{Queue: "q", After: []uint64{last.ID}, WhenDead: retsu.DieToo}); err != nil {
		t.Error(err)
	} else if got, err := c.Job(ctx, j.ID); err != nil || got.State != pb.JobState_JOB_STATE_DEAD {
		t.Errorf("a job after a dead one is %v, %v", got, err)
	}
}

func TestDeleteQueue(t *testing.T) {
	c, ctx := single(t)
	if err := c.DeleteQueue(ctx, "q", false); !errors.Is(err, retsu.ErrNotFound) {
		t.Fatalf("got %v", err)
	}
	for range 3 {
		if _, err := c.EnqueueMany(ctx, queued(9000)); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.DeleteQueue(ctx, "q", false); err == nil || !strings.Contains(err.Error(), "not empty") {
		t.Fatalf("got %v", err)
	}
	if err := c.DeleteQueue(ctx, "q", true); err != nil {
		t.Fatal(err)
	}
	if qs, err := c.Queues(ctx); err != nil || len(qs) != 0 {
		t.Fatal(qs, err)
	}
}

// TestGrowAndShrink starts with one node, adds two, and retires the first,
// with a client that was only ever told about the first.
func TestGrowAndShrink(t *testing.T) {
	t.Parallel()
	n1, p1 := startNode(t, "n1", server.Tokens{}, nil, false)
	c, ctx := dial(t, p1.APIAddr)
	for range 100 {
		if _, err := c.Enqueue(ctx, retsu.Job{Queue: "q", Payload: []byte("x")}); err != nil {
			t.Fatal(err)
		}
	}
	nodes := []*node.Node{n1}
	for _, id := range []string{"n2", "n3"} {
		n, p := startNode(t, id, server.Tokens{}, nil, true)
		if err := c.AddNode(ctx, id, p.RaftAddr, p.APIAddr); err != nil {
			t.Fatal(err)
		}
		nodes = append(nodes, n)
	}
	eventually(t, "new nodes catch up", func() bool {
		a, _ := nodes[0].FSM().Hash()
		b, _ := nodes[1].FSM().Hash()
		d, _ := nodes[2].FSM().Hash()
		return a == b && b == d
	})
	eventually(t, "new nodes get their votes", func() bool {
		st, err := c.Cluster(ctx)
		return err == nil && !slices.ContainsFunc(st.Nodes, func(n *pb.Node) bool { return !n.Voter })
	})
	if _, err := c.Enqueue(ctx, retsu.Job{Queue: "q"}); err != nil { // learns of n2 and n3
		t.Fatal(err)
	}
	time.Sleep(200 * time.Millisecond)
	n1.Close() // hands leadership over
	if _, err := c.Enqueue(ctx, retsu.Job{Queue: "q"}); err != nil {
		t.Fatal(err)
	}
	if err := c.RemoveNode(ctx, "n1"); err != nil {
		t.Fatal(err)
	}
	st, err := c.Cluster(ctx)
	if err != nil || len(st.Nodes) != 2 {
		t.Fatal(st, err)
	}
	qs, err := c.Queues(ctx)
	if err != nil || qs[0].Ready != 102 {
		t.Fatal(qs, err)
	}
}

func TestMetricsEndpoint(t *testing.T) {
	t.Parallel()
	n, p := startNode(t, "n1", server.Tokens{}, nil, false)
	c, ctx := dial(t, p.APIAddr)
	if _, err := c.Enqueue(ctx, retsu.Job{Queue: "q"}); err != nil {
		t.Fatal(err)
	}
	h := httptest.NewServer(server.HTTP(n, server.Tokens{}))
	defer h.Close()
	res, err := h.Client().Get(h.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	b, _ := io.ReadAll(res.Body)
	for _, want := range []string{`retsu_queue_jobs{queue="q",state="ready"} 1`, `retsu_queue_enqueued_total{queue="q"} 1`, "retsu_raft_leader 1"} {
		if !strings.Contains(string(b), want) {
			t.Errorf("missing %s", want)
		}
	}
}
