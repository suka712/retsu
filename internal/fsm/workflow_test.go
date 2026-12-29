package fsm

import (
	"bytes"
	"io"
	"slices"
	"strings"
	"testing"

	pb "github.com/suka712/retsu/api/retsuv1"
)

// checkLinks compares who waits for what, as seen from either end.
func checkLinks(t *testing.T, f *FSM) {
	t.Helper()
	waits := 0
	for id, j := range f.jobs {
		if j.state == pb.JobState_JOB_STATE_WAITING && (j.links == nil || len(j.links.pending) == 0) {
			t.Fatalf("job %d waits for nothing", id)
		}
		if j.links == nil {
			continue
		}
		if len(j.links.pending) > 0 && j.state != pb.JobState_JOB_STATE_WAITING && j.state != pb.JobState_JOB_STATE_DEAD {
			t.Fatalf("job %d is %v though it is to run after %v", id, j.state, j.links.pending)
		}
		for _, p := range j.links.pending {
			waits++
			if f.jobs[p] == nil || f.jobs[p].state == pb.JobState_JOB_STATE_DONE {
				t.Fatalf("job %d waits for job %d, which will not finish any more", id, p)
			}
			if !slices.Contains(f.dependents[p].jobs, j) {
				t.Fatalf("job %d does not know that job %d waits for it", p, id)
			}
		}
	}
	for id, d := range f.dependents {
		gone := 0
		for _, j := range d.jobs {
			if j.state == pb.JobState_JOB_STATE_UNSPECIFIED {
				gone++
			}
		}
		if waits -= d.len(); d.len() <= 0 || d.gone != gone {
			t.Fatalf("job %d has %d dependents of which %d are gone, not %d", id, len(d.jobs), gone, d.gone)
		}
		if !slices.IsSortedFunc(d.jobs, func(a, b *job) int { return int(a.id) - int(b.id) }) {
			t.Fatalf("the dependents of job %d are out of order", id)
		}
	}
	if waits != 0 {
		t.Fatalf("jobs wait %d times more than others know of", waits)
	}
	if len(f.died) > 0 {
		t.Fatal("dependents were not told of a death")
	}
}

const (
	ready     = pb.JobState_JOB_STATE_READY
	scheduled = pb.JobState_JOB_STATE_SCHEDULED
	dead      = pb.JobState_JOB_STATE_DEAD
	waiting   = pb.JobState_JOB_STATE_WAITING
	done      = pb.JobState_JOB_STATE_DONE
	gone      = pb.JobState_JOB_STATE_UNSPECIFIED
)

// add enqueues a job and returns its id.
func (h *h) add(n *pb.NewJob) uint64 {
	h.Helper()
	n.Queue = "q"
	return h.enqueue(n)[0].Id
}

// take leases the next job, which must be this one.
func (h *h) take(id uint64) *pb.LeasedJob {
	h.Helper()
	js := h.lease(1)
	if len(js) != 1 || js[0].Id != id {
		h.Fatalf("leased %v, want job %d", js, id)
	}
	return js[0]
}

func (h *h) ack(id uint64) {
	h.Helper()
	h.settle(h.take(id), pb.Settlement_ACTION_ACK, 0)
}

func (h *h) want(id uint64, s pb.JobState) {
	h.Helper()
	got := gone
	if j := h.job(id); j != nil {
		got = j.State
	}
	if got != s {
		h.Fatalf("job %d is %v, want %v", id, got, s)
	}
	check(h.T, h.f)
}

// reload replaces the state by what a snapshot of it holds.
func (h *h) reload() {
	h.Helper()
	s := dump(h, h.f)
	h.f = New(nil)
	if err := h.f.Restore(io.NopCloser(bytes.NewReader(s))); err != nil {
		h.Fatal(err)
	}
}

func TestRunAfter(t *testing.T) {
	h := newH(t)
	// A diamond in one request, then one more job after it.
	r := h.enqueue(&pb.NewJob{Queue: "q"},
		&pb.NewJob{Queue: "q", AfterIndex: []uint32{0}},
		&pb.NewJob{Queue: "q", AfterIndex: []uint32{0}, DelayMs: 500},
		&pb.NewJob{Queue: "q", AfterIndex: []uint32{2, 1, 2}})
	a, b, c, d := r[0].Id, r[1].Id, r[2].Id, r[3].Id
	e := h.add(&pb.NewJob{After: []uint64{d}, DelayMs: 100})
	h.want(b, waiting)
	h.reload()
	h.ack(a)
	h.want(a, gone)
	h.want(b, ready)
	h.want(c, scheduled) // its delay counts from when it was enqueued
	h.want(d, waiting)
	h.ack(b)
	h.want(d, waiting)
	h.reload()
	h.now += 500
	h.ack(c)
	j := h.take(d)
	if !slices.Equal(j.After, []uint64{c, b, c}) {
		t.Errorf("the job came with %v", j.After)
	}
	h.want(e, waiting)
	h.settle(j, pb.Settlement_ACTION_ACK, 0)
	h.want(e, ready)
	h.ack(e)
	if len(h.f.jobs) != 0 || h.f.Size() != (Size{Records: queueOverhead}) {
		t.Errorf("%d jobs and %+v are left", len(h.f.jobs), h.f.Size())
	}
}

func TestRunAfterUnknown(t *testing.T) {
	h := newH(t)
	a := h.add(&pb.NewJob{})
	h.ack(a)
	enqueue := func(n *pb.NewJob) error {
		n.Queue = "q"
		return h.do(&pb.Op{Op: &pb.Op_Enqueue{Enqueue: &pb.EnqueueRequest{Jobs: []*pb.NewJob{{Queue: "q"}, n}}}}).Err
	}
	for _, id := range []uint64{a, 99} {
		if err := enqueue(&pb.NewJob{After: []uint64{id}}); err != (AfterError{ID: id}) {
			t.Errorf("running after job %d gave %v", id, err)
		}
	}
	if len(h.f.jobs) != 0 {
		t.Error("a refused request added jobs")
	}
	// Had the queue kept the job, that would have been fine.
	h.config(&pb.QueueConfig{DoneRetentionMs: 1000})
	b := h.add(&pb.NewJob{})
	h.ack(b)
	h.want(h.add(&pb.NewJob{After: []uint64{b}}), ready)

	c := h.add(&pb.NewJob{})
	many := make([]*pb.NewJob, maxDependents)
	for i := range many {
		many[i] = &pb.NewJob{Queue: "q", After: []uint64{c}}
	}
	ids := h.enqueue(many...)
	if err := enqueue(&pb.NewJob{After: []uint64{c}}); err != (AfterError{ID: c, Many: true}) {
		t.Errorf("one dependent too many gave %v", err)
	}
	for _, x := range ids[1:] {
		h.do(&pb.Op{Op: &pb.Op_Cancel{Cancel: &pb.CancelJobRequest{Id: x.Id}}})
	}
	if d := h.f.dependents[c]; d.len() != 1 || len(d.jobs) > 3 {
		t.Errorf("%d dependents are left and %d still listed", d.len(), len(d.jobs))
	}
	if err := enqueue(&pb.NewJob{After: []uint64{c}}); err != nil {
		t.Error(err)
	}
}

func TestWhenDead(t *testing.T) {
	const (
		wait = pb.WhenDead_WHEN_DEAD_WAIT
		die  = pb.WhenDead_WHEN_DEAD_DIE
		run  = pb.WhenDead_WHEN_DEAD_RUN
	)
	requeue := &pb.Op{Op: &pb.Op_RequeueDead{RequeueDead: &pb.DeadRequest{Queue: "q"}}}
	setup := func(t *testing.T) (h *h, a uint64, by map[pb.WhenDead]uint64) {
		h = newH(t)
		a = h.add(&pb.NewJob{})
		by = map[pb.WhenDead]uint64{}
		for _, w := range []pb.WhenDead{wait, die, run} {
			by[w] = h.add(&pb.NewJob{After: []uint64{a}, WhenDead: w})
		}
		return h, a, by
	}
	t.Run("dies", func(t *testing.T) {
		h, a, by := setup(t)
		next := h.add(&pb.NewJob{After: []uint64{by[die]}, WhenDead: die})
		last := h.add(&pb.NewJob{After: []uint64{next}, WhenDead: run})
		h.settle(h.take(a), pb.Settlement_ACTION_KILL, 0)
		h.want(by[wait], waiting)
		h.want(by[die], dead)
		h.want(next, dead)
		h.want(last, ready)
		h.want(by[run], ready)
		if e := h.job(next).LastError; !strings.Contains(e, "died") {
			t.Errorf("last error %q", e)
		}
		// The same goes for jobs that come too late to see it die.
		h.want(h.add(&pb.NewJob{After: []uint64{a}, WhenDead: wait}), waiting)
		h.want(h.add(&pb.NewJob{After: []uint64{a}, WhenDead: die}), dead)
		h.want(h.add(&pb.NewJob{After: []uint64{a}, WhenDead: run}), ready)
		h.reload()
		h.ack(by[run])
		h.ack(last)
		// Requeued together, they run in their order again.
		h.do(requeue)
		h.want(a, ready)
		h.want(by[die], waiting)
		h.want(next, waiting)
		h.lease(1) // the late one
		h.ack(a)
		h.want(by[wait], ready)
		h.want(by[die], ready)
		h.want(next, waiting)
	})
	t.Run("removed", func(t *testing.T) {
		h, a, by := setup(t)
		h.do(&pb.Op{Op: &pb.Op_Cancel{Cancel: &pb.CancelJobRequest{Id: a}}})
		h.want(by[wait], dead)
		h.want(by[die], dead)
		h.want(by[run], ready)
		if e := h.job(by[wait]).LastError; !strings.Contains(e, "removed") {
			t.Errorf("last error %q", e)
		}
		h.do(requeue) // there is nothing left to wait for
		h.want(by[wait], ready)
	})
	t.Run("expires", func(t *testing.T) {
		h, a, by := setup(t)
		h.config(&pb.QueueConfig{MaxAttempts: 1, DeadRetentionMs: 5000})
		h.take(a)
		h.now += 10_000 // the lease ends
		h.f.ApplyCommand(&pb.Command{NowMs: h.now})
		h.want(a, dead)
		h.want(by[die], dead)
		h.want(by[wait], waiting)
		h.now += 5000 // and so does the time for which dead jobs are kept
		h.do(&pb.Op{Op: &pb.Op_Tick{Tick: &pb.Tick{}}})
		h.want(a, gone)
		h.want(by[wait], dead)
	})
}

// TestLongChainDies has a death spread through more jobs than would fit on a stack.
func TestLongChainDies(t *testing.T) {
	const jobs = 200_000
	h := newH(t)
	first := h.add(&pb.NewJob{})
	for last := first; h.f.nextID <= jobs; {
		batch := []*pb.NewJob{{Queue: "q", After: []uint64{last}, WhenDead: pb.WhenDead_WHEN_DEAD_DIE}}
		for i := range uint32(4999) {
			batch = append(batch, &pb.NewJob{Queue: "q", AfterIndex: []uint32{i}, WhenDead: pb.WhenDead_WHEN_DEAD_DIE})
		}
		ids := h.enqueue(batch...)
		last = ids[len(ids)-1].Id
	}
	h.settle(h.take(first), pb.Settlement_ACTION_KILL, 0)
	if c := h.f.queues["q"].counts; c[waiting] != 0 || c[dead] < jobs {
		t.Fatalf("counts %v", c)
	}
}

func TestDoneJobsAreKept(t *testing.T) {
	h := newH(t)
	h.config(&pb.QueueConfig{DoneRetentionMs: 1000, MaxJobs: 1})
	settle := func(id uint64, result []byte) {
		j := h.take(id)
		h.do(&pb.Op{Op: &pb.Op_Settle{Settle: &pb.SettleRequest{Settlements: []*pb.Settlement{
			{Id: j.Id, Token: j.Token, Action: pb.Settlement_ACTION_ACK, Result: result}}}}})
	}
	a := h.add(&pb.NewJob{Payload: make([]byte, 5000), UniqueKey: "k"})
	settle(a, []byte("result"))
	h.want(a, done)
	h.reload()
	if j := h.job(a); string(j.Result) != "result" || j.Payload != nil {
		t.Errorf("kept %v", j)
	}
	if s := h.f.Size(); s.Payloads != 0 {
		t.Errorf("%d bytes of its payload still count", s.Payloads)
	}
	// It takes up neither its key nor a place in the queue, nor can it be leased.
	b := h.add(&pb.NewJob{UniqueKey: "k"})
	if b == a {
		t.Fatal("a finished job still holds its key")
	}
	settle(b, nil)
	h.now += 999
	h.want(a, done)
	if err := h.do(&pb.Op{Op: &pb.Op_DeleteQueue{DeleteQueue: &pb.DeleteQueueRequest{Name: "q"}}}).Err; err != ErrNotEmpty {
		t.Errorf("deleting the queue gave %v", err)
	}
	h.now++
	h.do(&pb.Op{Op: &pb.Op_Tick{Tick: &pb.Tick{}}})
	h.want(a, gone)
}
