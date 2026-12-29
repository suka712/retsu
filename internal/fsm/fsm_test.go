package fsm

import (
	"bytes"
	"fmt"
	"io"
	"math/rand/v2"
	"slices"
	"testing"
	"unicode/utf8"

	pb "github.com/suka712/retsu/api/retsuv1"
	"google.golang.org/protobuf/proto"
)

type h struct {
	*testing.T
	f   *FSM
	now int64
}

func newH(t *testing.T) *h { return &h{T: t, f: New(nil), now: 1_000_000} }

func (h *h) do(op *pb.Op) Result {
	h.Helper()
	return h.f.ApplyCommand(&pb.Command{NowMs: h.now, Ops: []*pb.Op{op}})[0]
}

func (h *h) enqueue(jobs ...*pb.NewJob) []*pb.Enqueued {
	return h.do(&pb.Op{Op: &pb.Op_Enqueue{Enqueue: &pb.EnqueueRequest{Jobs: jobs}}}).Msg.(*pb.EnqueueResponse).Jobs
}

func (h *h) lease(n uint32) []*pb.LeasedJob {
	return h.do(&pb.Op{Op: &pb.Op_Lease{Lease: &pb.LeaseRequest{Queue: "q", Worker: "w", MaxJobs: n, LeaseMs: 1000}}}).Msg.(*pb.LeaseResponse).Jobs
}

func (h *h) settle(j *pb.LeasedJob, a pb.Settlement_Action, ms int64) bool {
	return h.do(&pb.Op{Op: &pb.Op_Settle{Settle: &pb.SettleRequest{Settlements: []*pb.Settlement{
		{Id: j.Id, Token: j.Token, Action: a, Error: "boom", DurationMs: ms}}}}}).Msg.(*pb.SettleResponse).Ok[0]
}

func (h *h) config(c *pb.QueueConfig) {
	h.do(&pb.Op{Op: &pb.Op_PutQueue{PutQueue: &pb.PutQueueRequest{Name: "q", Config: c}}})
}

// dump writes a snapshot of either kind.
func dump(t testing.TB, f *FSM) []byte {
	t.Helper()
	s, err := f.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer s.Release()
	var buf bytes.Buffer
	if err := s.(interface{ write(io.Writer) error }).write(&buf); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func (h *h) job(id uint64) *pb.Job {
	h.Helper()
	j, err := h.f.Job(id)
	if err != nil {
		h.Fatal(err)
	}
	return j
}

func (h *h) wantState(id uint64, s pb.JobState) {
	h.Helper()
	if got := h.job(id).GetState(); got != s {
		h.Fatalf("job %d is %v, want %v", id, got, s)
	}
}

func TestPriorityThenFIFO(t *testing.T) {
	h := newH(t)
	for _, p := range []uint32{1, 9, 1, 5, 9} {
		h.enqueue(&pb.NewJob{Queue: "q", Priority: p})
	}
	var got []uint64
	for _, j := range h.lease(10) {
		got = append(got, j.Id)
	}
	if want := []uint64{2, 5, 4, 1, 3}; fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("lease order %v, want %v", got, want)
	}
}

func TestExpiredLeaseIsFenced(t *testing.T) {
	h := newH(t)
	h.enqueue(&pb.NewJob{Queue: "q"})
	first := h.lease(1)[0]
	h.now += 999
	if len(h.lease(1)) != 0 {
		t.Fatal("leased twice before expiry")
	}
	h.now++
	second := h.lease(1)[0]
	if second.Token <= first.Token || second.Attempt != 2 {
		t.Fatalf("bad regrant: %v after %v", second, first)
	}
	if h.settle(first, pb.Settlement_ACTION_ACK, 0) {
		t.Fatal("stale token accepted")
	}
	if !h.settle(second, pb.Settlement_ACTION_ACK, 0) || h.job(1) != nil {
		t.Fatal("current token rejected")
	}
}

func TestExtendKeepsLease(t *testing.T) {
	h := newH(t)
	h.enqueue(&pb.NewJob{Queue: "q"})
	j := h.lease(1)[0]
	for range 5 {
		h.now += 900
		if !h.settle(j, pb.Settlement_ACTION_EXTEND, 1000) {
			t.Fatal("extend refused")
		}
	}
	if !h.settle(j, pb.Settlement_ACTION_ACK, 0) {
		t.Fatal("lease lost despite extends")
	}
}

func TestRetryThenDeadThenRequeue(t *testing.T) {
	h := newH(t)
	h.config(&pb.QueueConfig{MaxAttempts: 3, BackoffBaseMs: 100, BackoffMaxMs: 150, DeadRetentionMs: 5000})
	h.enqueue(&pb.NewJob{Queue: "q"})
	for attempt := range 3 {
		j := h.lease(1)
		if len(j) != 1 {
			t.Fatalf("attempt %d not available", attempt+1)
		}
		h.settle(j[0], pb.Settlement_ACTION_NACK, 0)
		if attempt < 2 {
			h.wantState(1, pb.JobState_JOB_STATE_SCHEDULED)
			if d := h.job(1).DueMs - h.now; d < 50 || d >= 150 {
				t.Fatalf("backoff %dms out of range", d)
			}
		}
		h.now += 150
	}
	h.wantState(1, pb.JobState_JOB_STATE_DEAD)
	if h.job(1).LastError != "boom" {
		t.Fatal("error not kept")
	}
	h.do(&pb.Op{Op: &pb.Op_RequeueDead{RequeueDead: &pb.DeadRequest{Queue: "q"}}})
	j := h.lease(1)
	if len(j) != 1 || j[0].Attempt != 1 {
		t.Fatalf("requeue gave %v", j)
	}
	h.settle(j[0], pb.Settlement_ACTION_KILL, 0)
	h.wantState(1, pb.JobState_JOB_STATE_DEAD)
	h.now += 5000
	h.do(&pb.Op{Op: &pb.Op_Tick{}})
	if h.job(1) != nil {
		t.Fatal("dead job outlived retention")
	}
}

func TestCrashLoopDies(t *testing.T) {
	h := newH(t)
	h.enqueue(&pb.NewJob{Queue: "q", MaxAttempts: 2})
	for range 2 {
		if len(h.lease(1)) != 1 {
			t.Fatal("not available")
		}
		h.now += 1000
	}
	if len(h.lease(1)) != 0 {
		t.Fatal("leased past max attempts")
	}
	h.wantState(1, pb.JobState_JOB_STATE_DEAD)
}

func TestReleaseIsFree(t *testing.T) {
	h := newH(t)
	h.enqueue(&pb.NewJob{Queue: "q", MaxAttempts: 1})
	h.settle(h.lease(1)[0], pb.Settlement_ACTION_RELEASE, 0)
	if j := h.lease(1); len(j) != 1 || j[0].Attempt != 1 {
		t.Fatalf("after release: %v", j)
	}
}

func TestMaxInFlightAndPause(t *testing.T) {
	h := newH(t)
	h.config(&pb.QueueConfig{MaxInFlight: 2})
	for range 5 {
		h.enqueue(&pb.NewJob{Queue: "q"})
	}
	got := h.lease(5)
	if len(got) != 2 || len(h.lease(5)) != 0 {
		t.Fatalf("leased %d, want 2", len(got))
	}
	h.settle(got[0], pb.Settlement_ACTION_ACK, 0)
	if len(h.lease(5)) != 1 {
		t.Fatal("slot not reused")
	}
	h.config(&pb.QueueConfig{Paused: true})
	if len(h.lease(5)) != 0 {
		t.Fatal("paused queue leased")
	}
}

func TestFullQueue(t *testing.T) {
	h := newH(t)
	h.config(&pb.QueueConfig{MaxJobs: 3})
	try := func(jobs ...*pb.NewJob) error {
		return h.do(&pb.Op{Op: &pb.Op_Enqueue{Enqueue: &pb.EnqueueRequest{Jobs: jobs}}}).Err
	}
	job, key := &pb.NewJob{Queue: "q"}, &pb.NewJob{Queue: "q", UniqueKey: "k"}
	later := &pb.NewJob{Queue: "q", DelayMs: 1000}
	if err := try(job, later, key, key); err != nil {
		t.Fatal("a duplicate was counted: ", err)
	}
	full := FullError{Queue: "q", Limit: 3}
	if err := try(job); err != full {
		t.Fatalf("got %v", err)
	}
	if err := try(key); err != nil {
		t.Fatal("refused a duplicate: ", err)
	}
	if err := try(&pb.NewJob{Queue: "other"}, job); err != full || len(h.f.queues) != 1 {
		t.Fatalf("part of a refused batch was added: %v", err)
	}
	held := h.lease(1)[0]
	if err := try(job); err != full {
		t.Fatal("a running job was not counted")
	}
	h.settle(held, pb.Settlement_ACTION_KILL, 0)
	if err := try(job); err != nil {
		t.Fatal("a dead job was counted: ", err)
	}

	// Refusals are not remembered: the same request may succeed later.
	req := &pb.Op{Op: &pb.Op_Enqueue{Enqueue: &pb.EnqueueRequest{Session: &pb.Session{ClientId: 7, Seq: 1}, Jobs: []*pb.NewJob{job}}}}
	if r := h.do(req); r.Err != full {
		t.Fatalf("got %v", r)
	}
	h.do(&pb.Op{Op: &pb.Op_PutSchedule{PutSchedule: &pb.Schedule{Name: "s", NextMs: 10, Job: job}}})
	h.do(&pb.Op{Op: &pb.Op_Fire{Fire: &pb.FireSchedule{Name: "s", AtMs: 10, NextMs: 20}}})
	if s := h.f.Schedules()[0]; s.SkippedTotal != 1 || s.FiredTotal != 0 || s.NextMs != 20 {
		t.Fatalf("schedule for a full queue: %v", s)
	}
	h.settle(h.lease(1)[0], pb.Settlement_ACTION_ACK, 0)
	if r := h.do(req); r.Err != nil {
		t.Fatalf("still refused: %v", r)
	}
}

func TestDeleteQueue(t *testing.T) {
	h := newH(t)
	del := func(force bool) Result {
		return h.do(&pb.Op{Op: &pb.Op_DeleteQueue{DeleteQueue: &pb.DeleteQueueRequest{Name: "q", Force: force}}})
	}
	if r := del(true); r.Err != ErrNotFound {
		t.Fatalf("got %v", r)
	}
	h.enqueue(&pb.NewJob{Queue: "other"})
	want, _ := h.f.Hash()
	id := h.f.nextID

	jobs := make([]*pb.NewJob, deleteBudget+10)
	for i := range jobs {
		jobs[i] = &pb.NewJob{Queue: "q", UniqueKey: fmt.Sprint(i), UniqueTtlMs: 5000, DelayMs: int64(i % 2)}
	}
	h.enqueue(jobs...)
	h.settle(h.lease(1)[0], pb.Settlement_ACTION_ACK, 0) // leaves a key behind
	h.settle(h.lease(1)[0], pb.Settlement_ACTION_KILL, 0)
	if r := del(false); r.Err != ErrNotEmpty {
		t.Fatalf("got %v", r)
	}
	if r := del(true).Msg.(*pb.DeleteQueueResponse); r.Deleted != deleteBudget || r.Remaining != 9 {
		t.Fatalf("got %v", r)
	}
	check(t, h.f)
	if r := del(true).Msg.(*pb.DeleteQueueResponse); r.Deleted != 9 || r.Remaining != 0 {
		t.Fatalf("got %v", r)
	}
	check(t, h.f)
	// Nothing of it may be left but the ids and tokens it used up.
	h.f.nextID, h.f.nextToken = id, 1
	if got, _ := h.f.Hash(); got != want || len(h.f.uniqTimers.items) != 0 {
		t.Fatal("the queue left something behind")
	}
	h.enqueue(&pb.NewJob{Queue: "q"})
	if r := del(false); r.Err != ErrNotEmpty {
		t.Fatalf("got %v", r)
	}
}

func TestDelay(t *testing.T) {
	h := newH(t)
	h.enqueue(&pb.NewJob{Queue: "q", DelayMs: 500}, &pb.NewJob{Queue: "q", RunAtMs: h.now + 700})
	h.now += 499
	if len(h.lease(5)) != 0 {
		t.Fatal("early")
	}
	h.now++
	if len(h.lease(5)) != 1 {
		t.Fatal("delay_ms late")
	}
	h.now += 200
	if len(h.lease(5)) != 1 {
		t.Fatal("run_at_ms late")
	}
}

func TestUniqueKey(t *testing.T) {
	h := newH(t)
	n := &pb.NewJob{Queue: "q", UniqueKey: "k", UniqueTtlMs: 5000}
	h.enqueue(n)
	if e := h.enqueue(n)[0]; !e.Duplicate || e.Id != 1 {
		t.Fatalf("got %v", e)
	}
	h.settle(h.lease(1)[0], pb.Settlement_ACTION_ACK, 0)
	if !h.enqueue(n)[0].Duplicate {
		t.Fatal("key released before its TTL")
	}
	h.now += 5000
	if h.enqueue(n)[0].Duplicate {
		t.Fatal("key held past its TTL")
	}
	// Without a TTL the key lasts only as long as the job is alive.
	m := &pb.NewJob{Queue: "q", UniqueKey: "m"}
	h.enqueue(m)
	for _, j := range h.lease(5) {
		h.settle(j, pb.Settlement_ACTION_KILL, 0)
	}
	if h.enqueue(m)[0].Duplicate {
		t.Fatal("dead job still holds its key")
	}
}

func TestSessionAppliesOnce(t *testing.T) {
	h := newH(t)
	req := func(seq, below uint64) *pb.Op {
		return &pb.Op{Op: &pb.Op_Enqueue{Enqueue: &pb.EnqueueRequest{
			Session: &pb.Session{ClientId: 7, Seq: seq, AckBelow: below}, Jobs: []*pb.NewJob{{Queue: "q"}}}}}
	}
	a, b := h.do(req(1, 1)), h.do(req(1, 1))
	if !proto.Equal(a.Msg, b.Msg) || h.f.Queues()[0].EnqueuedTotal != 1 {
		t.Fatal("retry was applied again")
	}
	h.do(req(3, 1))
	h.do(req(4, 3)) // 1 and 2 are answered
	if r := h.do(req(1, 1)); r.Err != ErrStaleSession {
		t.Fatalf("late duplicate gave %v", r)
	}
	h.do(req(3, 3))
	if n := h.f.Queues()[0].EnqueuedTotal; n != 3 {
		t.Fatalf("%d enqueues, want 3", n)
	}
	h.now += SessionTTLMs
	h.do(&pb.Op{Op: &pb.Op_Tick{}})
	if len(h.f.sessions) != 0 {
		t.Fatal("idle session kept")
	}
}

func TestScheduleFire(t *testing.T) {
	h := newH(t)
	put := func(cron string, next int64) *pb.Schedule {
		return h.do(&pb.Op{Op: &pb.Op_PutSchedule{PutSchedule: &pb.Schedule{Name: "s", Cron: cron, NextMs: next,
			SkipIfRunning: true, Job: &pb.NewJob{Queue: "q", Kind: "nightly"}}}}).Msg.(*pb.Schedule)
	}
	fire := func(at int64) {
		h.do(&pb.Op{Op: &pb.Op_Fire{Fire: &pb.FireSchedule{Name: "s", AtMs: at, NextMs: at + 10}}})
	}
	put("a", 10)
	fire(10)
	fire(10) // duplicate
	if s := h.f.Schedules()[0]; s.FiredTotal != 1 || s.NextMs != 20 {
		t.Fatalf("got %v", s)
	}
	fire(20) // previous job still queued
	if s := h.f.Schedules()[0]; s.SkippedTotal != 1 || s.FiredTotal != 1 {
		t.Fatalf("got %v", s)
	}
	if s := put("a", 999); s.NextMs != 30 || s.FiredTotal != 1 {
		t.Fatalf("re-registering moved the next fire: %v", s)
	}
	if s := put("b", 999); s.NextMs != 999 {
		t.Fatalf("new spec ignored: %v", s)
	}
}

func TestClockNeverGoesBack(t *testing.T) {
	h := newH(t)
	h.enqueue(&pb.NewJob{Queue: "q", DelayMs: 100})
	h.now -= 5000
	h.enqueue(&pb.NewJob{Queue: "q"})
	if got := h.f.Now(); got != 1_000_000 {
		t.Fatalf("clock moved back to %d", got)
	}
}

// An operation added by a later version must stop this node: skipping it would
// leave this replica different from those that applied it.
func TestUnknownOperationStops(t *testing.T) {
	var op pb.Op
	if err := proto.Unmarshal([]byte{0xba, 0x3e, 0}, &op); err != nil { // field 999, empty
		t.Fatal(err)
	}
	mustStop(t, func() { newH(t).do(&op) })
}

func mustStop(t *testing.T, f func()) {
	t.Helper()
	defer func() {
		if recover() == nil {
			t.Fatal("carried on past something it does not know")
		}
	}()
	f()
}

func TestOldNodeStopsAtNewerVersion(t *testing.T) {
	h := newH(t)
	h.f.MaxVersion = 1
	h.f.ApplyCommand(&pb.Command{Version: 1, Ops: []*pb.Op{{Op: &pb.Op_SetVersion{SetVersion: 1}}}})
	if v := h.f.Version(); v != 1 {
		t.Fatalf("runs at %d, want 1", v)
	}
	mustStop(t, func() { h.f.ApplyCommand(&pb.Command{Version: 2}) })
}

func TestOldNodeRefusesNewerSnapshot(t *testing.T) {
	h := newH(t)
	h.do(&pb.Op{Op: &pb.Op_SetVersion{SetVersion: 1}})
	b := dump(t, h.f)
	old, same := New(nil), New(nil)
	old.MaxVersion = 0
	if err := old.Restore(io.NopCloser(bytes.NewReader(b))); err == nil {
		t.Error("restored a snapshot from a newer version")
	}
	if err := same.Restore(io.NopCloser(bytes.NewReader(b))); err != nil || same.Version() != 1 {
		t.Errorf("restored version %d, %v", same.Version(), err)
	}
}

func TestTruncateKeepsValidUTF8(t *testing.T) {
	s := "x"
	for len(s) < maxErrorLen+10 {
		s += "é"
	}
	if got := truncate(s); len(got) > maxErrorLen || !utf8.ValidString(got) {
		t.Fatalf("len %d valid %v", len(got), utf8.ValidString(got))
	}
}

func TestListJobs(t *testing.T) {
	h := newH(t)
	for range 300 {
		h.enqueue(&pb.NewJob{Queue: "q"}, &pb.NewJob{Queue: "other"})
	}
	for _, j := range h.lease(200) { // empties whole blocks, and leaves gaps
		if j.Id%50 != 1 {
			h.settle(j, pb.Settlement_ACTION_ACK, 0)
		} else if j.Id%100 == 1 {
			h.settle(j, pb.Settlement_ACTION_KILL, 0)
		}
	}
	list := func(s pb.JobState, after uint64, limit uint32) (ids []uint64) {
		jobs, _ := h.f.ListJobs(&pb.ListJobsRequest{Queue: "q", State: s, AfterId: after, Limit: limit}, 1<<20)
		for _, j := range jobs {
			ids = append(ids, j.Id)
		}
		return ids
	}
	for _, c := range []struct {
		state pb.JobState
		after uint64
		limit uint32
		want  []uint64
	}{
		{pb.JobState_JOB_STATE_DEAD, 0, 10, []uint64{1, 101, 201, 301}},
		{pb.JobState_JOB_STATE_DEAD, 101, 1, []uint64{201}},
		{pb.JobState_JOB_STATE_LEASED, 0, 10, []uint64{51, 151, 251, 351}},
		{pb.JobState_JOB_STATE_READY, 0, 3, []uint64{401, 403, 405}},
		{pb.JobState_JOB_STATE_UNSPECIFIED, 251, 5, []uint64{301, 351, 401, 403, 405}},
		{pb.JobState_JOB_STATE_UNSPECIFIED, 595, 5, []uint64{597, 599}},
		{pb.JobState_JOB_STATE_UNSPECIFIED, 1<<64 - 1, 5, nil},
	} {
		if got := list(c.state, c.after, c.limit); !slices.Equal(got, c.want) {
			t.Errorf("%v after %d: %v, want %v", c.state, c.after, got, c.want)
		}
	}
}

func TestTruncatedSnapshotIsRejected(t *testing.T) {
	h := newH(t)
	for range 100 {
		h.enqueue(&pb.NewJob{Queue: "q", Payload: []byte("hello")})
	}
	b := dump(t, h.f)
	before, _ := h.f.Hash()
	for _, n := range []int{0, 1, len(b) / 2, len(b) - 1} {
		if err := h.f.Restore(io.NopCloser(bytes.NewReader(b[:n]))); err == nil {
			t.Fatalf("accepted %d of %d bytes", n, len(b))
		}
	}
	if after, _ := h.f.Hash(); after != before {
		t.Fatal("failed restore changed the state")
	}
}

// TestReplicasConverge drives random commands into two replicas, repeatedly
// replacing one with a restored snapshot of itself. Any hidden state that
// snapshots miss, or any nondeterminism, makes the hashes differ.
func TestReplicasConverge(t *testing.T) {
	for seed := range uint64(60) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			r := rand.New(rand.NewPCG(seed, 1))
			a, b := New(nil), New(nil)
			now := int64(1_000_000)
			var held []*pb.LeasedJob
			for step := range 3000 {
				now += r.Int64N(400)
				if r.IntN(500) == 0 {
					now += SessionTTLMs / 2
				}
				cmd := &pb.Command{NowMs: now - r.Int64N(50)}
				for range 1 + r.IntN(4) {
					op := randomOp(r, now, &held)
					if v, ok := op.Op.(*pb.Op_SetVersion); ok && seed%2 == 0 {
						v.SetVersion = min(v.SetVersion, SpillVersion-1) // older snapshots
					}
					cmd.Ops = append(cmd.Ops, op)
				}
				ra, rb := a.ApplyCommand(cmd), b.ApplyCommand(proto.Clone(cmd).(*pb.Command))
				for i := range ra {
					if ra[i].Err != rb[i].Err || (ra[i].Msg != nil && !proto.Equal(ra[i].Msg, rb[i].Msg)) {
						t.Fatalf("step %d: results differ: %v vs %v", step, ra[i], rb[i])
					}
					if l, ok := ra[i].Msg.(*pb.LeaseResponse); ok {
						held = append(held, l.Jobs...)
					}
				}
				if r.IntN(50) == 0 {
					s := dump(t, b)
					b = New(nil)
					if err := b.Restore(io.NopCloser(bytes.NewReader(s))); err != nil {
						t.Fatal(err)
					}
				}
				if step%20 == 0 {
					check(t, a)
					ha, _ := a.Hash()
					if hb, _ := b.Hash(); ha != hb {
						t.Fatalf("step %d: replicas diverged", step)
					}
				}
			}
		})
	}
}

func randomOp(r *rand.Rand, now int64, held *[]*pb.LeasedJob) *pb.Op {
	queue := fmt.Sprint("q", r.IntN(3))
	session := func() *pb.Session {
		seq := uint64(now/2000) + r.Uint64N(8)
		return &pb.Session{ClientId: 1 + r.Uint64N(3), Seq: seq, AckBelow: seq - min(seq, 6)}
	}
	after := func(jobs ...*pb.NewJob) []*pb.NewJob {
		for i, n := range jobs {
			for ; len(*held) > 0 && r.IntN(4) == 0; n.WhenDead = pb.WhenDead(r.IntN(3)) {
				n.After = append(n.After, (*held)[r.IntN(len(*held))].Id)
			}
			for ; i > 0 && r.IntN(4) == 0; n.WhenDead = pb.WhenDead(r.IntN(3)) {
				n.AfterIndex = append(n.AfterIndex, uint32(r.IntN(i)))
			}
		}
		return jobs
	}
	newJob := func() *pb.NewJob {
		n := &pb.NewJob{Queue: queue, Kind: "k", Payload: []byte{byte(r.Int())}, Priority: r.Uint32N(12), MaxAttempts: r.Uint32N(4)}
		if r.IntN(3) == 0 {
			n.DelayMs = r.Int64N(5000)
		}
		if r.IntN(3) == 0 {
			n.UniqueKey, n.UniqueTtlMs = fmt.Sprint(r.IntN(10)), r.Int64N(8000)
		}
		return n
	}
	switch x := r.IntN(100); {
	case x < 35:
		return &pb.Op{Op: &pb.Op_Enqueue{Enqueue: &pb.EnqueueRequest{Session: session(), Jobs: after(newJob(), newJob(), newJob())}}}
	case x < 60:
		return &pb.Op{Op: &pb.Op_Lease{Lease: &pb.LeaseRequest{Queue: queue, Worker: "w", MaxJobs: 1 + r.Uint32N(4), LeaseMs: 1 + r.Int64N(3000)}}}
	case x < 85 && len(*held) > 0:
		i := r.IntN(len(*held))
		j := (*held)[i]
		*held = append((*held)[:i], (*held)[i+1:]...)
		a := pb.Settlement_Action(1 + r.IntN(5))
		if a == pb.Settlement_ACTION_EXTEND {
			*held = append(*held, j)
		}
		return &pb.Op{Op: &pb.Op_Settle{Settle: &pb.SettleRequest{Session: session(), Settlements: []*pb.Settlement{
			{Id: j.Id, Token: j.Token, Action: a, Error: "e", DurationMs: r.Int64N(2000), Result: bytes.Repeat([]byte{byte(r.Int())}, r.IntN(3)*r.IntN(100))}}}}}
	case x < 87:
		return &pb.Op{Op: &pb.Op_Cancel{Cancel: &pb.CancelJobRequest{Id: r.Uint64N(uint64(now/100) + 1)}}}
	case x < 89:
		var weights []uint32
		for range r.IntN(3) * r.IntN(Priorities+1) {
			weights = append(weights, r.Uint32N(4))
		}
		return &pb.Op{Op: &pb.Op_PutQueue{PutQueue: &pb.PutQueueRequest{Name: queue, Config: &pb.QueueConfig{
			MaxInFlight: r.Uint32N(6), MaxJobs: r.Uint64N(3) * 20, Paused: r.IntN(8) == 0, MaxAttempts: 1 + r.Uint32N(4), DeadRetentionMs: 1 + r.Int64N(60000),
			RateJobs: r.Uint32N(3) * r.Uint32N(20), RatePeriodMs: r.Int64N(3000), RateBurst: r.Uint32N(5), Weights: weights,
			DoneRetentionMs: max(0, r.Int64N(20000)-10000)}}}}
	case x < 90:
		return &pb.Op{Op: &pb.Op_RequeueDead{RequeueDead: &pb.DeadRequest{Queue: queue}}}
	case x < 91 && r.IntN(4) == 0:
		return &pb.Op{Op: &pb.Op_DeleteQueue{DeleteQueue: &pb.DeleteQueueRequest{Name: queue, Force: r.IntN(3) > 0}}}
	case x < 91:
		return &pb.Op{Op: &pb.Op_PurgeDead{PurgeDead: &pb.DeadRequest{Queue: queue}}}
	case x < 93:
		return &pb.Op{Op: &pb.Op_PutSchedule{PutSchedule: &pb.Schedule{Name: fmt.Sprint(r.IntN(2)), Cron: fmt.Sprint(r.IntN(2)),
			NextMs: r.Int64N(5), SkipIfRunning: r.IntN(2) == 0, Job: newJob()}}}
	case x < 97:
		return &pb.Op{Op: &pb.Op_Fire{Fire: &pb.FireSchedule{Name: fmt.Sprint(r.IntN(2)), AtMs: r.Int64N(5), NextMs: r.Int64N(5)}}}
	case x < 98:
		return &pb.Op{Op: &pb.Op_SetVersion{SetVersion: r.Uint32N(Version + 1)}}
	}
	return &pb.Op{Op: &pb.Op_Tick{}}
}

// check recomputes the derived state and compares.
func check(t *testing.T, f *FSM) {
	t.Helper()
	wants := map[*queue]*counts{}
	timers, size := 0, Size{}
	for _, q := range f.queues {
		wants[q] = &counts{}
		size.Records += queueOverhead
		for _, u := range q.uniq {
			size.Records += u.size()
		}
	}
	for id, j := range f.jobs {
		size = size.Plus(j.size())
		if id != j.id || j.state == pb.JobState_JOB_STATE_UNSPECIFIED {
			t.Fatalf("bad job %d: %+v", id, j)
		}
		wants[j.q][j.state]++
		if (j.pos != 0) != (j.state != pb.JobState_JOB_STATE_READY && j.state != pb.JobState_JOB_STATE_WAITING) {
			t.Fatalf("job %d is %v with timer pos %d", id, j.state, j.pos)
		}
		if j.pos != 0 {
			timers++
		}
		if j.uniq != nil && (!j.uniq.live || j.q.uniq[j.uniq.key] != j.uniq) {
			t.Fatalf("job %d lost its key", id)
		}
	}
	checkLinks(t, f)
	for q, c := range wants {
		if q.paid > f.now*1_000_000 {
			t.Fatalf("queue %s handed out more than its rate allows", q.name)
		}
		if *c != q.counts {
			t.Fatalf("queue %s counts %v, want %v", q.name, q.counts, *c)
		}
		for s, n := range c {
			last := uint64(0)
			q.index.each(pb.JobState(s), 0, func(id uint64) bool {
				j := f.jobs[id]
				if j == nil || j.q != q || id <= last || (s != 0 && int(j.state) != s) {
					t.Fatalf("queue %s lists job %d after %d as %v: %+v", q.name, id, last, pb.JobState(s), j)
				}
				last = id
				n--
				return true
			})
			if s == 0 {
				for _, more := range c {
					n += more
				}
			}
			if n != 0 {
				t.Fatalf("queue %s is off by %d jobs that are %v", q.name, int64(n), pb.JobState(s))
			}
		}
	}
	if f.Disk != nil {
		listed, stale := map[*job]bool{}, 0
		f.recent.each(func(j *job) {
			if !j.spillable() {
				stale++
			} else if listed[j] {
				t.Fatalf("the payload of job %d is listed twice", j.id)
			}
			listed[j] = true
		})
		for id, j := range f.jobs {
			if j.spillable() && !listed[j] {
				t.Fatalf("the payload of job %d would never leave memory", id)
			}
		}
		if stale != f.stale {
			t.Fatalf("%d payloads listed are no longer in memory, not %d", stale, f.stale)
		}
	}
	if size != f.usage.Size {
		t.Fatalf("counted %+v, want %+v", f.usage.Size, size)
	}
	if timers != len(f.jobTimers.items) {
		t.Fatalf("%d timers, want %d", len(f.jobTimers.items), timers)
	}
	for i := range f.jobTimers.items {
		if f.jobTimers.items[i].pos != i+1 || (i > 0 && f.jobTimers.less(i, (i-1)/2)) {
			t.Fatalf("heap broken at %d", i)
		}
	}
}
