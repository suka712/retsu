package fsm

import (
	"slices"
	"strings"

	pb "github.com/suka712/retsu/api/retsuv1"
	"github.com/suka712/retsu/internal/payload"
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

// Available is how many jobs in the queue could be leased at a time that has come,
// though no command may have said so yet.
func (f *FSM) Available(name string, now int64) int {
	f.mu.RLock()
	defer f.mu.RUnlock()
	if q := f.queues[name]; q != nil {
		return q.available(max(now, f.now))
	}
	return 0
}

// Leasable is how many jobs in the queue could be leased once this many are added.
func (f *FSM) Leasable(name string, added int, now int64) int {
	f.mu.RLock()
	defer f.mu.RUnlock()
	if q := f.queues[name]; q != nil {
		return q.leasable(added, max(now, f.now))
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

// Job returns nil if there is no such job.
func (f *FSM) Job(id uint64) (*pb.Job, error) {
	var p page
	f.mu.RLock()
	if j := f.jobs[id]; j != nil {
		p.add(j)
	}
	f.mu.RUnlock()
	if len(p.jobs) == 0 {
		return nil, nil
	}
	return p.jobs[0], p.load(f.Disk)
}

// ListJobs returns up to r.Limit jobs, or fewer if they add up to maxBytes.
func (f *FSM) ListJobs(r *pb.ListJobsRequest, maxBytes int) ([]*pb.Job, error) {
	var p page
	f.mu.RLock()
	if q := f.queues[r.Queue]; q != nil && r.Limit > 0 {
		q.index.each(r.State, r.AfterId, func(id uint64) bool {
			p.add(f.jobs[id])
			return len(p.jobs) < int(r.Limit) && p.size < maxBytes
		})
	}
	f.mu.RUnlock()
	return p.jobs, p.load(f.Disk)
}

// page is a list of jobs that are about to be sent to someone. Payloads on disk are
// read once the state is no longer locked.
type page struct {
	jobs []*pb.Job
	refs []payload.Ref
	size int
}

func (p *page) add(j *job) {
	m := j.proto()
	p.jobs, p.refs = append(p.jobs, m), append(p.refs, j.ref)
	p.size += proto.Size(m) + 16
	if m.Payload == nil {
		p.size += j.length()
	}
}

func (p *page) load(d *Disk) error {
	for i, m := range p.jobs {
		if m.Payload == nil && !p.refs[i].IsZero() {
			b, err := p.refs[i].Read()
			if err != nil {
				d.Fail(err)
				return err
			}
			m.Payload = b
		}
		if m.State == pb.JobState_JOB_STATE_DONE {
			m.Result, m.Payload = m.Payload, nil
		}
	}
	return nil
}

// proto leaves out the payload if it is only on disk. As in a job, the payload of one
// that is DONE is the result.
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
	if l := j.links; l != nil {
		p.After, p.WaitingFor, p.WhenDead = l.after, l.pending, l.whenDead
		if j.state == pb.JobState_JOB_STATE_WAITING {
			p.DueMs = l.notBefore
		}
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
