package fsm

import (
	"slices"
	"strings"

	pb "github.com/suka712/retsu/api/retsuv1"
	"google.golang.org/protobuf/proto"
)

// Now is the replicated clock.
func (f *FSM) Now() int64 {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.now
}

// NextTimer returns when the clock next needs to advance, if ever.
func (f *FSM) NextTimer() (at int64, ok bool) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	consider := func(t *timer) {
		if !ok || t.at < at {
			at, ok = t.at, true
		}
	}
	if x, found := f.jobTimers.peek(); found {
		consider(&x.timer)
	}
	if x, found := f.uniqTimers.peek(); found {
		consider(&x.timer)
	}
	if x, found := f.sessionTimers.peek(); found {
		consider(&x.timer)
	}
	return at, ok
}

// Available is how many jobs in the queue could be leased now.
func (f *FSM) Available(name string) int {
	f.mu.RLock()
	defer f.mu.RUnlock()
	if q := f.queues[name]; q != nil {
		return q.available()
	}
	return 0
}

// Leasable is how many jobs in the queue could be leased once this many are added.
func (f *FSM) Leasable(name string, added int) int {
	f.mu.RLock()
	defer f.mu.RUnlock()
	if q := f.queues[name]; q != nil {
		return q.leasable(added)
	}
	return added
}

func (f *FSM) Queues() []*pb.QueueInfo {
	f.mu.RLock()
	defer f.mu.RUnlock()
	out := make([]*pb.QueueInfo, 0, len(f.queues))
	for _, q := range f.queues {
		out = append(out, q.info())
	}
	slices.SortFunc(out, func(a, b *pb.QueueInfo) int { return strings.Compare(a.Name, b.Name) })
	return out
}

func (f *FSM) Schedules() []*pb.Schedule {
	f.mu.RLock()
	defer f.mu.RUnlock()
	out := make([]*pb.Schedule, 0, len(f.schedules))
	for _, s := range f.schedules {
		out = append(out, proto.Clone(s.Schedule).(*pb.Schedule))
	}
	slices.SortFunc(out, func(a, b *pb.Schedule) int { return strings.Compare(a.Name, b.Name) })
	return out
}

func (f *FSM) Nodes() map[string]*pb.Node {
	f.mu.RLock()
	defer f.mu.RUnlock()
	out := make(map[string]*pb.Node, len(f.nodes))
	for id, n := range f.nodes {
		out[id] = proto.Clone(n).(*pb.Node)
	}
	return out
}

func (f *FSM) Job(id uint64) *pb.Job {
	f.mu.RLock()
	defer f.mu.RUnlock()
	if j := f.jobs[id]; j != nil {
		return j.proto()
	}
	return nil
}

func (f *FSM) ListJobs(r *pb.ListJobsRequest) []*pb.Job {
	f.mu.RLock()
	defer f.mu.RUnlock()
	q := f.queues[r.Queue]
	if q == nil || r.Limit == 0 {
		return nil
	}
	var out []*pb.Job
	q.index.each(r.State, r.AfterId, func(id uint64) bool {
		out = append(out, f.jobs[id].proto())
		return len(out) < int(r.Limit)
	})
	return out
}

func (j *job) proto() *pb.Job {
	p := &pb.Job{
		Id: j.id, Queue: j.q.name, Kind: j.kind, Payload: j.payload,
		Priority: uint32(j.priority), State: j.state, Attempt: j.attempt, MaxAttempts: j.maxAttempts,
		EnqueuedAtMs: j.enqueuedAt, LastError: j.lastError, Worker: j.worker, Token: j.token,
		Schedule: j.schedule,
	}
	if j.pos != 0 {
		p.DueMs = j.at
	}
	if j.uniq != nil {
		p.UniqueKey = j.uniq.key
	}
	return p
}

// DueSchedules returns the schedules that should fire at or before now.
func (f *FSM) DueSchedules(now int64) []*pb.Schedule {
	f.mu.RLock()
	defer f.mu.RUnlock()
	var due []*pb.Schedule
	for _, s := range f.schedules {
		if s.NextMs <= now {
			due = append(due, proto.Clone(s.Schedule).(*pb.Schedule))
		}
	}
	return due
}
