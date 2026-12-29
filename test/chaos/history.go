package chaos

import (
	"cmp"
	"context"
	"fmt"
	"hash/maphash"
	"math"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	pb "github.com/suka712/retsu/api/retsuv1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// history records every call that a few clients make, and what they were told. At the
// end it looks for an order of the calls that explains all of it: each call happens
// at one moment between its start and its end, one after the other, on a queue as
// simple as it is described to users. If there is none, the cluster broke a promise.
//
// The clients share many queues that each last a second or so, as the search takes
// longer the more calls there are.
type history struct {
	t     *testing.T
	start time.Time
	nodes []pb.RetsuClient
	addrs []string
	stop  context.CancelFunc
	wg    sync.WaitGroup

	mu     sync.Mutex
	queues []*recorded
}

// recorded is one queue and the calls made to it.
type recorded struct {
	h    *history
	name string

	mu       sync.Mutex
	calls    []recordedCall
	enqueued int
	ids      map[int]uint64 // of the jobs known to be in the queue, by number
}

func startHistory(t *testing.T, addrs []string) *history {
	h := &history{t: t, start: time.Now(), addrs: addrs}
	for _, a := range addrs {
		conn, err := grpc.NewClient(a, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithConnectParams(grpc.ConnectParams{
			Backoff: backoff.Config{BaseDelay: 50 * time.Millisecond, Multiplier: 1.6, MaxDelay: 500 * time.Millisecond}, MinConnectTimeout: time.Second,
		}))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { conn.Close() })
		h.nodes = append(h.nodes, pb.NewRetsuClient(conn))
	}
	ctx, stop := context.WithCancel(context.Background())
	h.stop = stop
	for group := range 3 {
		h.wg.Go(func() {
			for i := 0; ctx.Err() == nil; i++ {
				q := &recorded{h: h, name: fmt.Sprintf("history-%d-%d", group, i), ids: map[int]uint64{}}
				h.mu.Lock()
				h.queues = append(h.queues, q)
				h.mu.Unlock()
				q.use()
			}
		})
	}
	return h
}

// caller is one client. It has a call at a time, and does not wait for long before it
// asks another node. The Go client is more patient, and would seldom have asked a new
// leader for something by the time that an old one wakes up.
type caller struct {
	*recorded
	number  int
	session uint64
	seq     uint64
	node    int
}

// use has five clients do as they please while others watch every node, and then
// looks at how things ended up.
func (q *recorded) use() {
	var wg sync.WaitGroup
	end := time.Now().Add(1500 * time.Millisecond)
	for i := range 5 {
		wg.Go(func() {
			c := &caller{recorded: q, number: i, session: rand.Uint64() | 1, node: rand.IntN(len(q.h.nodes))}
			var held []queued
			for i := 0; i < 30 && time.Now().Before(end); i++ {
				switch r := rand.IntN(16); {
				case r < 6:
					c.enqueue()
				case r < 12:
					if j, ok := c.lease(); ok {
						held = append(held, j)
					}
				case len(held) > 0:
					k := rand.IntN(len(held))
					c.settle(held[k])
					if rand.IntN(4) > 0 { // or try the same again
						held = slices.Delete(held, k, k+1)
					}
				}
				time.Sleep(rand.N(20 * time.Millisecond))
			}
		})
	}
	// Whether a node knows that it no longer leads, or not yet enough to lead, shows
	// only if it is asked at that moment.
	for i := range q.h.nodes {
		wg.Go(func() {
			for number := 5 + i; time.Now().Before(end); time.Sleep(rand.N(50 * time.Millisecond)) {
				wg.Go(func() {
					ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
					defer cancel()
					q.look(ctx, number, i, rand.IntN(4)*rand.IntN(100))
				})
			}
		})
	}
	wg.Wait()
	for n := range q.enqueued + 1 {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		for i := 0; ctx.Err() == nil && !q.look(ctx, 0, i%len(q.h.nodes), n); i++ {
			time.Sleep(time.Millisecond)
		}
		cancel()
	}
	// Make room, as the clusters of some tests do not have much.
	c := &caller{recorded: q}
	c.ask(func(ctx context.Context, api pb.RetsuClient) error {
		_, err := api.DeleteQueue(ctx, &pb.DeleteQueueRequest{Name: q.name, Force: true})
		return err
	})
}

type kind int

const (
	enqueue kind = iota
	lease
	giveBack // the server returns a job if the client is gone when it is leased
	settle
	get
	count
)

// call is what a client asked for, and outcome what it was told.
type call struct {
	kind   kind
	jobs   []queued // to enqueue
	n      int      // the job's number
	token  uint64
	action pb.Settlement_Action
	try    int // tells leases apart, also those that nobody heard back from
}

type outcome struct {
	unknown bool
	ok      bool // settled, or found
	job     queued
	totals  totals
	id      uint64 // of the first job that was enqueued
}

// queued is a job as the model has it.
type queued struct {
	n        int
	priority uint32
	state    pb.JobState
	attempt  uint32
	token    uint64 // 0 if nobody was told
	try      int
}

type totals struct{ ready, leased, dead, enqueued, completed uint64 }

type recordedCall struct {
	client     int
	start, end time.Duration
	call
	outcome
}

const never = time.Duration(math.MaxInt64)

func (q *recorded) record(client int, in call, start time.Time, out outcome) {
	c := recordedCall{client, start.Sub(q.h.start), time.Since(q.h.start), in, out}
	if out.unknown {
		c.end = never // it may still happen at any time
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	q.calls = append(q.calls, c)
	if out.unknown && in.kind == lease {
		c.call = call{kind: giveBack, try: in.try}
		q.calls = append(q.calls, c)
	}
}

// ask calls one node after another until one answers. It is not known what became of
// a call if none does.
func (c *caller) ask(f func(context.Context, pb.RetsuClient) error) error {
	for deadline := time.Now().Add(10 * time.Second); ; {
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		err := f(ctx, c.h.nodes[c.node])
		cancel()
		if err == nil || status.Code(err) == codes.ResourceExhausted || time.Now().After(deadline) {
			return err
		}
		c.elsewhere(err)
	}
}

// elsewhere picks the node to ask next, and reports whether the last one is sure not
// to have done anything.
func (c *caller) elsewhere(err error) bool {
	time.Sleep(rand.N(20 * time.Millisecond))
	c.node = rand.IntN(len(c.h.nodes))
	for _, d := range status.Convert(err).Details() {
		if nl, ok := d.(*pb.NotLeader); ok {
			if i := slices.Index(c.h.addrs, nl.LeaderApiAddr); i >= 0 {
				c.node = i
			}
			return true
		}
	}
	return strings.Contains(err.Error(), "while dialing")
}

func (c *caller) next() *pb.Session {
	c.seq++
	return &pb.Session{ClientId: c.session, Seq: c.seq, AckBelow: c.seq}
}

func (c *caller) enqueue() {
	in, req := call{kind: enqueue}, &pb.EnqueueRequest{Session: c.next()}
	c.mu.Lock()
	for range 1 + rand.IntN(3) {
		c.enqueued++
		j := queued{n: c.enqueued, priority: rand.Uint32N(2), state: pb.JobState_JOB_STATE_READY}
		in.jobs = append(in.jobs, j)
		req.Jobs = append(req.Jobs, &pb.NewJob{Queue: c.name, Payload: []byte(strconv.Itoa(j.n)), Priority: j.priority})
	}
	c.mu.Unlock()
	var res *pb.EnqueueResponse
	start := time.Now()
	err := c.ask(func(ctx context.Context, api pb.RetsuClient) (err error) {
		res, err = api.Enqueue(ctx, req)
		return err
	})
	if status.Code(err) == codes.ResourceExhausted {
		return // no room, so nothing was added
	}
	if err != nil {
		c.record(c.number, in, start, outcome{unknown: true})
		return
	}
	c.record(c.number, in, start, outcome{ok: true, id: res.Jobs[0].Id})
	c.mu.Lock()
	defer c.mu.Unlock()
	for i, j := range res.Jobs {
		c.ids[in.jobs[i].n] = j.Id
	}
}

// lease does not ask again if no answer comes, as that would be another lease. The
// first job may be leased to nobody then, which has to go on record.
func (c *caller) lease() (queued, bool) {
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); {
		in := call{kind: lease, try: 1 + rand.IntN(math.MaxInt32)}
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		start := time.Now()
		r, err := c.h.nodes[c.node].Lease(ctx, &pb.LeaseRequest{Queue: c.name, Worker: strconv.Itoa(in.try), MaxJobs: 1, LeaseMs: (12 * time.Hour).Milliseconds(), WaitMs: 50})
		cancel()
		switch {
		case err == nil && len(r.Jobs) == 0:
			// Nothing is promised about when there are no jobs, so there is nothing to
			// check: a consumer just asks again.
			return queued{}, false
		case err == nil:
			j := r.Jobs[0]
			n, _ := strconv.Atoi(string(j.Payload))
			got := queued{n: n, priority: j.Priority, state: pb.JobState_JOB_STATE_LEASED, attempt: j.Attempt, token: j.Token, try: in.try}
			c.record(c.number, in, start, outcome{ok: true, job: got})
			return got, true
		case !c.elsewhere(err):
			c.record(c.number, in, start, outcome{unknown: true})
			return queued{}, false
		}
	}
	return queued{}, false
}

func (c *caller) settle(j queued) {
	actions := []pb.Settlement_Action{pb.Settlement_ACTION_ACK, pb.Settlement_ACTION_ACK, pb.Settlement_ACTION_RELEASE, pb.Settlement_ACTION_KILL}
	in := call{kind: settle, n: j.n, token: j.token, action: actions[rand.IntN(len(actions))]}
	c.mu.Lock()
	id := c.ids[in.n]
	c.mu.Unlock()
	if id == 0 {
		return // the enqueue has not returned yet
	}
	req := &pb.SettleRequest{Session: c.next(), Settlements: []*pb.Settlement{{Id: id, Token: in.token, Action: in.action}}}
	var res *pb.SettleResponse
	start := time.Now()
	err := c.ask(func(ctx context.Context, api pb.RetsuClient) (err error) {
		res, err = api.Settle(ctx, req)
		return err
	})
	c.record(c.number, in, start, outcome{unknown: err != nil, ok: err == nil && res.Ok[0]})
}

// look reads job n from a node, or how many there are if there is no such job. It
// reports whether the node had an answer.
func (q *recorded) look(ctx context.Context, client, node, n int) bool {
	q.mu.Lock()
	id := q.ids[n]
	q.mu.Unlock()
	in, o := call{kind: count}, outcome{}
	start := time.Now()
	if id == 0 {
		res, err := q.h.nodes[node].ListQueues(ctx, &pb.ListQueuesRequest{})
		if err != nil {
			return false
		}
		for _, x := range res.Queues {
			if x.Name == q.name {
				o.totals = totals{x.Ready, x.Leased, x.Dead, x.EnqueuedTotal, x.CompletedTotal}
			}
		}
	} else {
		in = call{kind: get, n: n}
		j, err := q.h.nodes[node].GetJob(ctx, &pb.GetJobRequest{Id: id})
		if err == nil {
			o = outcome{ok: true, job: queued{n: n, priority: j.Priority, state: j.State, attempt: j.Attempt, token: j.Token}}
			o.job.try, _ = strconv.Atoi(j.Worker)
		} else if status.Code(err) != codes.NotFound {
			return false
		}
	}
	q.record(client, in, start, o)
	return true
}

// model is a queue in which one thing happens at a time.
type model struct {
	ready  []queued // in the order in which they are leased
	others []queued // leased or dead, by number
	totals totals
	// The last id and token that were given out, as far as anybody was told. Both only
	// go up, which leaves far fewer orders to try.
	id, token uint64
}

func (m model) add(j queued) model {
	at := len(m.ready)
	for at > 0 && m.ready[at-1].priority < j.priority {
		at--
	}
	m.ready = slices.Insert(slices.Clone(m.ready), at, j)
	m.totals.ready++
	return m
}

func (m model) put(j queued) model {
	at, _ := slices.BinarySearchFunc(m.others, j, func(a, b queued) int { return cmp.Compare(a.n, b.n) })
	m.others = slices.Insert(slices.Clone(m.others), at, j)
	return m
}

func (m model) take(at int) (queued, model) {
	j := m.others[at]
	m.others = slices.Delete(slices.Clone(m.others), at, at+1)
	m.totals.leased--
	return j, m
}

// step says whether a call could have this outcome now, and what the queue is like
// after it.
func (m model) step(in call, out outcome) (bool, model) {
	switch in.kind {
	case enqueue:
		if !out.unknown {
			if out.id <= m.id {
				return false, m
			}
			m.id = out.id
		}
		for _, j := range in.jobs {
			m = m.add(j)
			m.totals.enqueued++
		}
		return true, m

	case lease:
		if len(m.ready) == 0 {
			return false, m
		}
		j := m.ready[0]
		j.state = pb.JobState_JOB_STATE_LEASED
		j.attempt++
		j.token, j.try = out.job.token, in.try
		if !out.unknown {
			if j != out.job || j.token <= m.token {
				return false, m
			}
			m.token = j.token
		}
		m.ready = m.ready[1:]
		m.totals.ready--
		m.totals.leased++
		return true, m.put(j)

	case giveBack, settle:
		at := slices.IndexFunc(m.others, func(j queued) bool {
			if j.state != pb.JobState_JOB_STATE_LEASED || j.token != in.token {
				return false
			}
			return in.kind == settle && j.n == in.n || in.kind == giveBack && j.try == in.try
		})
		if at < 0 {
			return in.kind == settle && !out.ok, m
		}
		if !out.unknown && !out.ok {
			return false, m
		}
		j, m := m.take(at)
		j.token, j.try = 0, 0
		switch {
		case in.kind == giveBack || in.action == pb.Settlement_ACTION_RELEASE:
			j.state = pb.JobState_JOB_STATE_READY
			j.attempt--
			m = m.add(j)
		case in.action == pb.Settlement_ACTION_KILL:
			j.state = pb.JobState_JOB_STATE_DEAD
			m.totals.dead++
			m = m.put(j)
		default:
			m.totals.completed++
		}
		return true, m

	case get:
		for _, js := range [][]queued{m.ready, m.others} {
			for _, j := range js {
				if j.n != in.n {
					continue
				}
				got := out.job
				if j.state == pb.JobState_JOB_STATE_LEASED && j.token == 0 {
					got.token = 0
				}
				return out.ok && got == j, m
			}
		}
		return !out.ok, m // finished

	case count:
		return out.totals == m.totals, m
	}
	panic("unknown kind of call")
}

// changes reports whether the call may change the queue.
func (c recordedCall) changes() bool {
	return c.unknown || c.kind == enqueue || c.kind == lease || c.kind == settle && c.ok
}

// search looks for an order of calls, which are sorted by their start.
//
// A call that changes nothing can happen as soon as its answer is right: if it can happen
// later, it can also happen now. So there is no need to try both, which matters when many
// reads wait for a node that is frozen.
//
// Most leases that nobody heard back from never happened, or a read would have seen them.
// So it begins with none of those having happened, and allows for more and more.
type search struct {
	calls    []recordedCall
	deadline time.Time
	done     []bool
	order    []int
	longest  []int
	tried    map[uint64]bool // what is done and what the queue is like, by hash
	seed     maphash.Seed
	late     bool
	seen     map[int]bool // the leases that a client saw, by try
	extra    int          // how many others may still happen
	short    bool         // whether more would have made a difference
}

// next lists the calls that may be the next to happen, and reports whether any are left
// that must. None can be that began after another had ended.
func (s *search) next() (next []int, left bool) {
	end := never
	for i, c := range s.calls {
		if c.start > end {
			break
		}
		if !s.done[i] {
			next = append(next, i)
			end = min(end, c.end)
		}
	}
	return next, end < never
}

func (s *search) push(i int) {
	s.done[i] = true
	s.order = append(s.order, i)
}

func (s *search) pop(to int) {
	for _, i := range s.order[to:] {
		s.done[i] = false
	}
	s.order = s.order[:to]
}

func (s *search) from(m model) bool {
	at := len(s.order)
	next, left := s.next()
	for again := true; again; {
		again = false
		for _, i := range next {
			if c := s.calls[i]; !c.changes() {
				if ok, _ := m.step(c.call, c.outcome); ok {
					s.push(i)
					again = true
				}
			}
		}
		if again {
			next, left = s.next()
		}
	}
	if len(s.order) > len(s.longest) {
		s.longest = slices.Clone(s.order)
	}
	if !left {
		return true
	}
	h := s.hash(m)
	s.late = s.late || time.Now().After(s.deadline)
	if s.late || s.tried[h] {
		s.pop(at)
		return false
	}
	s.tried[h] = true
	for _, unknown := range []bool{false, true} {
		unseen := 0
		for _, i := range next {
			c := s.calls[i]
			if c.unknown != unknown || !c.changes() {
				continue
			}
			cost := 0
			if c.kind == lease && c.unknown && !s.seen[c.try] {
				// Nothing tells these apart, so if one happens, it may as well be the first.
				if unseen++; unseen > 1 {
					continue
				}
				cost = 1
			}
			ok, after := m.step(c.call, c.outcome)
			if !ok {
				continue
			}
			if cost > s.extra {
				s.short = true
				continue
			}
			s.extra -= cost
			s.push(i)
			if s.from(after) {
				return true
			}
			s.pop(len(s.order) - 1)
			s.extra += cost
		}
	}
	s.pop(at)
	return false
}

func (s *search) hash(m model) uint64 {
	var h maphash.Hash
	h.SetSeed(s.seed)
	for i, d := range s.done {
		if d {
			maphash.WriteComparable(&h, i)
		}
	}
	maphash.WriteComparable(&h, m.totals)
	maphash.WriteComparable(&h, m.id)
	maphash.WriteComparable(&h, m.token)
	maphash.WriteComparable(&h, s.extra)
	for _, js := range [][]queued{m.ready, m.others} {
		maphash.WriteComparable(&h, len(js))
		for _, j := range js {
			maphash.WriteComparable(&h, j)
		}
	}
	return h.Sum64()
}

// check looks for an order that explains the calls. If there is none, it says why.
func check(calls []recordedCall, limit time.Duration) error {
	calls = slices.Clone(calls)
	slices.SortStableFunc(calls, func(a, b recordedCall) int { return cmp.Compare(a.start, b.start) })
	s := &search{calls: calls, deadline: time.Now().Add(limit), done: make([]bool, len(calls)), seed: maphash.MakeSeed(), seen: map[int]bool{}}
	for _, c := range calls {
		s.seen[c.job.try] = true
	}
	for extra := 0; ; extra++ {
		s.extra, s.short, s.tried = extra, false, map[uint64]bool{}
		if s.from(model{}) {
			return nil
		}
		if s.late || !s.short {
			break
		}
	}
	what := "no order explains"
	if s.late {
		what = fmt.Sprintf("found no order within %v that explains", limit)
	}
	return fmt.Errorf("%s what clients saw. The longest is\n%s", what, s.explain())
}

// explain shows the longest order found, and the calls that do not fit in after it.
func (s *search) explain() string {
	var b strings.Builder
	show := func(i int) {
		c := s.calls[i]
		end := "never"
		if c.end < never {
			end = fmt.Sprintf("%.4f", c.end.Seconds())
		}
		fmt.Fprintf(&b, "%4d  %d  %.4f to %s  %+v  %+v\n", i, c.client, c.start.Seconds(), end, c.call, c.outcome)
	}
	m := model{}
	for _, i := range s.longest {
		show(i)
		_, m = m.step(s.calls[i].call, s.calls[i].outcome)
	}
	fmt.Fprintf(&b, "which leaves %+v\nand does not go on with\n", m)
	for i := range s.calls {
		if !slices.Contains(s.longest, i) {
			show(i)
		}
	}
	return b.String()
}

// finish stops the clients and checks what they saw.
func (h *history) finish() {
	h.t.Helper()
	h.stop()
	h.wg.Wait()
	calls, unknown, longest := 0, 0, time.Duration(0)
	for _, q := range h.queues {
		start := time.Now()
		if err := check(q.calls, 30*time.Second); err != nil {
			h.t.Errorf("%s: %v", q.name, err)
			return
		}
		longest = max(longest, time.Since(start))
		for _, c := range q.calls {
			if c.kind != giveBack {
				calls++
				if c.unknown {
					unknown++
				}
			}
		}
	}
	h.t.Logf("found an order for %d calls to %d queues, %d of them without an answer, in at most %v", calls, len(h.queues), unknown, longest)
}
