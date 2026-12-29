// Package fsm is Retsu's replicated state machine.
//
// Every replica applies the same commands in the same order and must end up in
// the same state, so nothing here may read a clock, use randomness or depend on
// map iteration order. Time arrives inside commands, stamped by the leader.
package fsm

import (
	"errors"
	"fmt"
	"slices"
	"sync"

	"github.com/hashicorp/raft"
	pb "github.com/suka712/retsu/api/retsuv1"
	"github.com/suka712/retsu/internal/payload"
	"google.golang.org/protobuf/proto"
)

const (
	// SessionTTLMs is how long an idle client's replies are remembered.
	SessionTTLMs = 15 * 60_000
	// timerBudget bounds expiries handled per command, so a million jobs
	// falling due together cannot stall the apply loop. The leader keeps
	// ticking until none are left.
	timerBudget = 4096
	// deleteBudget does the same for the jobs of a queue being deleted.
	deleteBudget = 10_000
	// leaseBytes stops a lease from growing past what fits in one reply.
	leaseBytes = 2 << 20
	// maxErrorLen bounds the failure message stored with a job.
	maxErrorLen = 2048
)

var (
	ErrNotFound     = errors.New("not found")
	ErrStaleSession = errors.New("request was already answered")
	ErrNotEmpty     = errors.New("queue is not empty")
)

// FullError means that a queue has no room for more jobs.
type FullError struct {
	Queue string
	Limit uint64
}

func (e FullError) Error() string {
	return fmt.Sprintf("queue %q is full: it is limited to %d unfinished jobs", e.Queue, e.Limit)
}

// Result is what applying one operation produced.
type Result struct {
	Msg proto.Message
	Err error
	// stored is where to find the payloads that a lease's jobs lack.
	stored []payload.Ref
}

type schedule struct{ *pb.Schedule }

type FSM struct {
	// MaxVersion is the newest cluster version to accept. Tests lower it to
	// stand in for an older build.
	MaxVersion uint32
	// Disk, if set, is where payloads go that do not fit in memory.
	Disk *Disk

	mu sync.RWMutex
	state
	// gen counts snapshots, and capture is the one being written, if any.
	gen     uint32
	capture *capture

	// loaded collects the jobs of a snapshot while loading, since they come in
	// neither the order that an index needs nor that of a ready list.
	loading bool
	loaded  []*job
	touched map[*queue]struct{}
	died    []*job // whose dependents have yet to hear of it
	onReady func(queue string, available int)
}

// state is what a snapshot restores.
type state struct {
	version   uint32
	now       int64
	nextID    uint64
	nextToken uint64
	nextOrder uint64
	jobs      map[uint64]*job
	queues    map[string]*queue
	schedules map[string]schedule
	sessions  map[uint64]*session
	nodes     map[string]*pb.Node

	dependents map[uint64]*dependents // by the job waited for

	jobTimers     timerHeap[*job]
	uniqTimers    timerHeap[*unique]
	sessionTimers timerHeap[*session]

	usage
}

// New returns an empty state machine. onReady, if set, is called after a
// command for each queue it changed that has jobs to lease. It runs on the
// apply goroutine and must not block.
func New(onReady func(queue string, available int)) *FSM {
	return &FSM{MaxVersion: Version, onReady: onReady, touched: map[*queue]struct{}{}, state: state{
		nextID: 1, nextToken: 1, nextOrder: 1,
		jobs:      map[uint64]*job{},
		queues:    map[string]*queue{},
		schedules: map[string]schedule{},
		sessions:  map[uint64]*session{},
		nodes:     map[string]*pb.Node{},

		dependents: map[uint64]*dependents{},
	}}
}

// Apply implements raft.FSM. It returns []Result, one per operation.
func (f *FSM) Apply(l *raft.Log) any {
	if l.Type != raft.LogCommand {
		return nil
	}
	var cmd pb.Command
	if err := proto.Unmarshal(l.Data, &cmd); err != nil {
		// Skipping would silently diverge from replicas that could read it.
		panic("retsu: unreadable log entry: " + err.Error())
	}
	return f.ApplyCommand(&cmd)
}

func (f *FSM) ApplyCommand(cmd *pb.Command) []Result {
	type wake struct {
		name string
		n    int
	}
	var wakes []wake

	if cmd.Version > f.MaxVersion {
		// Skipping what a newer version wrote would silently diverge from
		// replicas that know it, so stop here and wait to be upgraded.
		panic(fmt.Sprintf("retsu: the log needs version %d and this node supports %d; upgrade it", cmd.Version, f.MaxVersion))
	}

	f.mu.Lock()
	// A new leader's clock may trail the old one's; time never goes back.
	f.now = max(f.now, cmd.NowMs)
	f.runTimers()
	f.spreadDeaths()
	results := make([]Result, len(cmd.Ops))
	for i, op := range cmd.Ops {
		results[i] = f.applyOp(op)
		f.spreadDeaths()
	}
	for q := range f.touched {
		if n := q.available(f.now); n > 0 && f.onReady != nil {
			wakes = append(wakes, wake{q.name, n})
		}
	}
	clear(f.touched)
	f.spill()
	f.mu.Unlock()

	for _, w := range wakes {
		f.onReady(w.name, w.n)
	}
	return results
}

func (f *FSM) applyOp(op *pb.Op) Result {
	switch o := op.Op.(type) {
	case *pb.Op_Enqueue:
		return f.once(o.Enqueue.Session, func() Result { return f.enqueue(o.Enqueue) })
	case *pb.Op_Lease:
		return f.lease(o.Lease)
	case *pb.Op_Settle:
		return f.once(o.Settle.Session, func() Result { return Result{Msg: f.settle(o.Settle)} })
	case *pb.Op_Cancel:
		j := f.jobs[o.Cancel.Id]
		if j == nil {
			return Result{Err: ErrNotFound}
		}
		f.removeJob(j)
		return Result{Msg: &pb.CancelJobResponse{}}
	case *pb.Op_PutQueue:
		q := f.queue(o.PutQueue.Name)
		q.cfg = withDefaults(o.PutQueue.Config)
		f.touched[q] = struct{}{}
		return Result{Msg: &pb.PutQueueResponse{}}
	case *pb.Op_RequeueDead:
		return f.eachDead(o.RequeueDead, f.revive)
	case *pb.Op_PurgeDead:
		return f.eachDead(o.PurgeDead, f.removeJob)
	case *pb.Op_DeleteQueue:
		return f.deleteQueue(o.DeleteQueue)
	case *pb.Op_PutSchedule:
		return Result{Msg: f.putSchedule(o.PutSchedule)}
	case *pb.Op_DeleteSchedule:
		if _, ok := f.schedules[o.DeleteSchedule.Name]; !ok {
			return Result{Err: ErrNotFound}
		}
		delete(f.schedules, o.DeleteSchedule.Name)
		return Result{Msg: &pb.DeleteScheduleResponse{}}
	case *pb.Op_Fire:
		f.fire(o.Fire)
		return Result{}
	case *pb.Op_PutNode:
		f.nodes[o.PutNode.Id] = o.PutNode
		return Result{Msg: &pb.AddNodeResponse{}}
	case *pb.Op_RemoveNode:
		delete(f.nodes, o.RemoveNode)
		return Result{Msg: &pb.RemoveNodeResponse{}}
	case *pb.Op_SetVersion:
		f.version = max(f.version, o.SetVersion)
		return Result{}
	case *pb.Op_Tick:
		return Result{} // Advancing the clock was the point.
	}
	// As above, had the leader failed to say which version this needs.
	panic("retsu: the log holds an operation this node does not know; upgrade it")
}

func (f *FSM) queue(name string) *queue {
	q := f.queues[name]
	if q == nil {
		q = &queue{name: name, cfg: withDefaults(nil), uniq: map[string]*unique{}}
		f.queues[name] = q
		f.Records += queueOverhead
	}
	return q
}

// setState moves a job between states, keeping the counters, ready lists and
// timers in step. due is ignored for READY.
func (f *FSM) setState(j *job, s pb.JobState, due int64) {
	f.before(j)
	from := j.state
	if from != pb.JobState_JOB_STATE_UNSPECIFIED {
		j.q.counts[from]--
	}
	j.state = s
	if s != pb.JobState_JOB_STATE_UNSPECIFIED {
		j.q.counts[s]++
	}
	if !f.loading {
		j.q.index.move(j.id, from, s)
	}
	if s != pb.JobState_JOB_STATE_LEASED {
		j.token, j.worker = 0, ""
	}
	switch s {
	case pb.JobState_JOB_STATE_READY:
		f.jobTimers.remove(j)
		if !f.loading {
			j.order = f.nextOrder
			f.nextOrder++
			j.q.ready[j.priority].pushBack(j)
		}
	case pb.JobState_JOB_STATE_UNSPECIFIED, pb.JobState_JOB_STATE_WAITING:
		f.jobTimers.remove(j)
	default:
		f.jobTimers.set(j, due)
	}
	f.touched[j.q] = struct{}{}
}

func (f *FSM) removeJob(j *job) {
	f.resolve(j, false)
	f.setState(j, pb.JobState_JOB_STATE_UNSPECIFIED, 0)
	f.forget(j)
	f.releaseUnique(j)
	delete(f.jobs, j.id)
	f.uncount(j)
}

func (f *FSM) releaseUnique(j *job) {
	u := j.uniq
	if u == nil {
		return
	}
	j.uniq, u.live = nil, false
	if u.until > f.now {
		f.uniqTimers.set(u, u.until)
	} else {
		f.dropKey(u)
	}
}

func (f *FSM) kill(j *job) {
	j.q.died++
	f.setState(j, pb.JobState_JOB_STATE_DEAD, f.now+j.q.cfg.DeadRetentionMs)
	// A dead job must not block fresh work that uses the same key.
	f.releaseUnique(j)
	if f.dependents[j.id] != nil {
		f.died = append(f.died, j)
	}
}

// checkRoom reports whether the queues have room for all of these jobs.
func (f *FSM) checkRoom(jobs []*pb.NewJob) error {
	var adding map[*queue]uint64
	var keys map[string]bool
	for _, n := range jobs {
		q := f.queues[n.Queue]
		if q == nil || q.cfg.MaxJobs == 0 {
			continue
		}
		if n.UniqueKey != "" {
			key := n.Queue + "\x00" + n.UniqueKey
			if q.uniq[n.UniqueKey] != nil || keys[key] {
				continue // a duplicate takes no room
			}
			if keys == nil {
				keys = map[string]bool{}
			}
			keys[key] = true
		}
		if adding == nil {
			adding = map[*queue]uint64{}
		}
		adding[q]++
		if q.unfinished()+adding[q] > q.cfg.MaxJobs {
			return FullError{Queue: q.name, Limit: q.cfg.MaxJobs}
		}
	}
	return nil
}

func (f *FSM) enqueue(r *pb.EnqueueRequest) Result {
	if err := f.checkRoom(r.Jobs); err != nil {
		return Result{Err: err}
	}
	if err := f.checkAfter(r.Jobs); err != nil {
		return Result{Err: err}
	}
	out := make([]*pb.Enqueued, len(r.Jobs))
	for i, n := range r.Jobs {
		out[i] = f.enqueueOne(n, "", newLinks(n, out[:i]))
	}
	return Result{Msg: &pb.EnqueueResponse{Jobs: out}}
}

func (f *FSM) enqueueOne(n *pb.NewJob, schedule string, after *links) *pb.Enqueued {
	q := f.queue(n.Queue)
	if n.UniqueKey != "" {
		if u := q.uniq[n.UniqueKey]; u != nil {
			return &pb.Enqueued{Id: u.jobID, Duplicate: true}
		}
	}
	j := &job{
		timer: timer{id: f.nextID}, gen: f.gen, q: q,
		kind: n.Kind, payload: n.Payload, schedule: schedule, links: after,
		priority: uint8(min(n.Priority, Priorities-1)), maxAttempts: n.MaxAttempts,
		enqueuedAt: f.now,
	}
	f.nextID++
	f.jobs[j.id] = j
	f.count(j)
	q.enqueued++
	if n.UniqueKey != "" {
		j.uniq = &unique{
			timer: timer{id: j.id}, gen: f.gen, q: q, key: n.UniqueKey,
			until: f.now + n.UniqueTtlMs, jobID: j.id, live: true,
		}
		q.uniq[n.UniqueKey] = j.uniq
		f.Records += j.uniq.size()
	}
	if due := max(n.RunAtMs, f.now+n.DelayMs); after != nil {
		f.runAfter(j, due)
	} else {
		f.start(j, due)
	}
	return &pb.Enqueued{Id: j.id}
}

func (j *job) attemptLimit() uint32 {
	if j.maxAttempts > 0 {
		return j.maxAttempts
	}
	return j.q.cfg.MaxAttempts
}

func (f *FSM) lease(r *pb.LeaseRequest) Result {
	q := f.queues[r.Queue]
	if q == nil {
		return Result{Msg: &pb.LeaseResponse{}}
	}
	out := make([]*pb.LeasedJob, 0, min(int(r.MaxJobs), q.available(f.now)))
	var stored []payload.Ref
	size := 0
	for range cap(out) {
		if size >= leaseBytes {
			break
		}
		j := q.pop(f.nextToken * 0x9e3779b97f4a7c15)
		size += j.length()
		f.before(j)
		j.attempt++
		f.setState(j, pb.JobState_JOB_STATE_LEASED, f.now+r.LeaseMs)
		j.token, j.worker = f.nextToken, r.Worker
		f.nextToken++
		if j.payload == nil && !j.ref.IsZero() {
			if stored == nil {
				stored = make([]payload.Ref, cap(out))
			}
			stored[len(out)] = j.ref
		}
		out = append(out, &pb.LeasedJob{
			Id: j.id, Token: j.token, Kind: j.kind, Payload: j.payload,
			Priority: uint32(j.priority), Attempt: j.attempt, MaxAttempts: j.attemptLimit(),
			EnqueuedAtMs: j.enqueuedAt, LeaseUntilMs: j.at,
		})
		if j.links != nil {
			out[len(out)-1].After = j.links.after
			size += 10 * len(j.links.after)
		}
	}
	if q.cfg.RateJobs > 0 {
		q.pay(f.now, len(out))
	}
	return Result{Msg: &pb.LeaseResponse{Jobs: out}, stored: stored}
}

func (f *FSM) settle(r *pb.SettleRequest) *pb.SettleResponse {
	ok := make([]bool, len(r.Settlements))
	for i, s := range r.Settlements {
		j := f.jobs[s.Id]
		// The token fences off a worker whose lease expired and was regranted.
		if j == nil || j.state != pb.JobState_JOB_STATE_LEASED || j.token != s.Token {
			continue
		}
		ok[i] = true
		f.before(j)
		switch s.Action {
		case pb.Settlement_ACTION_ACK:
			f.finish(j, s.Result)
		case pb.Settlement_ACTION_NACK:
			f.fail(j, s.Error, s.DurationMs)
		case pb.Settlement_ACTION_KILL:
			f.setError(j, truncate(s.Error))
			f.kill(j)
		case pb.Settlement_ACTION_EXTEND:
			f.jobTimers.set(j, f.now+s.DurationMs)
		case pb.Settlement_ACTION_RELEASE:
			j.attempt--
			f.setState(j, pb.JobState_JOB_STATE_READY, 0)
		default:
			ok[i] = false
		}
	}
	return &pb.SettleResponse{Ok: ok}
}

func (f *FSM) fail(j *job, msg string, delay int64) {
	f.setError(j, truncate(msg))
	if j.attempt >= j.attemptLimit() {
		f.kill(j)
		return
	}
	j.q.retried++
	if delay <= 0 {
		delay = backoff(j.q.cfg, j.id, j.attempt)
	}
	f.setState(j, pb.JobState_JOB_STATE_SCHEDULED, f.now+delay)
}

// backoff is exponential with jitter in [1/2, 1). The jitter is hashed from the
// job rather than drawn at random, so replicas agree on it.
func backoff(c *pb.QueueConfig, id uint64, attempt uint32) int64 {
	d := c.BackoffMaxMs
	if shift := attempt - 1; shift < 32 && c.BackoffBaseMs < c.BackoffMaxMs>>shift {
		d = c.BackoffBaseMs << shift
	}
	half := max(d/2, 1)
	return half + int64(mix(id*0x9e3779b97f4a7c15+uint64(attempt))%uint64(half))
}

// mix scatters h. Replicas agree on what comes out, unlike on a random number.
func mix(h uint64) uint64 {
	h = (h ^ (h >> 30)) * 0xbf58476d1ce4e5b9
	h = (h ^ (h >> 27)) * 0x94d049bb133111eb
	return h ^ (h >> 31)
}

func truncate(s string) string {
	if len(s) <= maxErrorLen {
		return s
	}
	// Trim to a rune boundary: protobuf rejects invalid UTF-8.
	n := maxErrorLen
	for n > 0 && s[n]&0xC0 == 0x80 {
		n--
	}
	return s[:n]
}

func (f *FSM) eachDead(r *pb.DeadRequest, do func(*job)) Result {
	var dead []*job
	if len(r.Ids) > 0 {
		ids := slices.Clone(r.Ids)
		slices.Sort(ids)
		for _, id := range slices.Compact(ids) {
			if j := f.jobs[id]; j != nil && j.state == pb.JobState_JOB_STATE_DEAD && j.q.name == r.Queue {
				dead = append(dead, j)
			}
		}
	} else if q := f.queues[r.Queue]; q != nil && q.counts[pb.JobState_JOB_STATE_DEAD] > 0 {
		q.index.each(pb.JobState_JOB_STATE_DEAD, 0, func(id uint64) bool {
			dead = append(dead, f.jobs[id])
			return true
		})
	}
	for _, j := range dead {
		do(j)
	}
	return Result{Msg: &pb.DeadResponse{Affected: uint64(len(dead))}}
}

func (f *FSM) deleteQueue(r *pb.DeleteQueueRequest) Result {
	q := f.queues[r.Name]
	if q == nil {
		return Result{Err: ErrNotFound}
	}
	total := q.unfinished() + q.counts[pb.JobState_JOB_STATE_DEAD] + q.counts[pb.JobState_JOB_STATE_DONE]
	if total > 0 && !r.Force {
		return Result{Err: ErrNotEmpty}
	}
	var doomed []*job
	q.index.each(pb.JobState_JOB_STATE_UNSPECIFIED, 0, func(id uint64) bool {
		doomed = append(doomed, f.jobs[id])
		return len(doomed) < deleteBudget
	})
	for _, j := range doomed {
		f.removeJob(j)
	}
	res := &pb.DeleteQueueResponse{Deleted: uint64(len(doomed)), Remaining: total - uint64(len(doomed))}
	if res.Remaining == 0 {
		// What is left are keys waiting out their time.
		for _, u := range q.uniq {
			f.uniqTimers.remove(u)
			f.dropKey(u)
		}
		delete(f.queues, q.name)
		delete(f.touched, q)
		f.Records -= queueOverhead
	}
	return Result{Msg: res}
}

func (f *FSM) putSchedule(in *pb.Schedule) *pb.Schedule {
	s := proto.Clone(in).(*pb.Schedule) // fires update it in place
	if old, ok := f.schedules[s.Name]; ok {
		s.LastMs, s.LastJobId = old.LastMs, old.LastJobId
		s.FiredTotal, s.SkippedTotal = old.FiredTotal, old.SkippedTotal
		// Apps re-register schedules on every deploy; that must not push back
		// the next fire.
		if old.Cron == s.Cron && old.Timezone == s.Timezone {
			s.NextMs = old.NextMs
		}
	}
	f.schedules[s.Name] = schedule{s}
	return proto.Clone(s).(*pb.Schedule)
}

func (f *FSM) fire(r *pb.FireSchedule) {
	s, ok := f.schedules[r.Name]
	// Compare-and-set: a fire proposed twice, or by a deposed leader, is a no-op.
	if !ok || s.NextMs != r.AtMs {
		return
	}
	s.NextMs, s.LastMs = r.NextMs, r.AtMs
	if last := f.jobs[s.LastJobId]; s.SkipIfRunning && last != nil &&
		last.state != pb.JobState_JOB_STATE_DEAD && last.state != pb.JobState_JOB_STATE_DONE {
		s.SkippedTotal++
		return
	}
	n := &pb.NewJob{
		Queue: s.Job.Queue, Kind: s.Job.Kind, Payload: s.Job.Payload, Priority: s.Job.Priority,
		MaxAttempts: s.Job.MaxAttempts, UniqueKey: s.Job.UniqueKey, UniqueTtlMs: s.Job.UniqueTtlMs,
	}
	if f.checkRoom([]*pb.NewJob{n}) != nil {
		s.SkippedTotal++
		return
	}
	s.LastJobId = f.enqueueOne(n, s.Name, nil).Id
	s.FiredTotal++
}

func (f *FSM) runTimers() {
	for range timerBudget {
		j, ok := f.jobTimers.peek()
		if !ok || j.at > f.now {
			break
		}
		switch j.state {
		case pb.JobState_JOB_STATE_SCHEDULED:
			f.setState(j, pb.JobState_JOB_STATE_READY, 0)
		case pb.JobState_JOB_STATE_LEASED:
			f.before(j)
			j.q.expired++
			f.setError(j, "lease expired; held by "+j.worker)
			if j.attempt >= j.attemptLimit() {
				f.kill(j)
			} else {
				f.setState(j, pb.JobState_JOB_STATE_READY, 0)
			}
		case pb.JobState_JOB_STATE_DEAD, pb.JobState_JOB_STATE_DONE:
			f.removeJob(j)
		}
	}
	for range timerBudget {
		u, ok := f.uniqTimers.peek()
		if !ok || u.at > f.now {
			break
		}
		f.uniqTimers.remove(u)
		f.dropKey(u)
	}
	for range timerBudget {
		s, ok := f.sessionTimers.peek()
		if !ok || s.at > f.now {
			break
		}
		f.sessionTimers.remove(s)
		delete(f.sessions, s.id)
	}
}

func sortJobs(js []*job) {
	slices.SortFunc(js, func(a, b *job) int {
		if a.id < b.id {
			return -1
		}
		return 1
	})
}
