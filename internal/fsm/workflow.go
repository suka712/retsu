package fsm

import (
	"fmt"
	"slices"

	pb "github.com/suka712/retsu/api/retsuv1"
	"github.com/suka712/retsu/internal/payload"
)

const (
	// MaxAfter is how many other jobs one can be made to wait for.
	MaxAfter = 1000
	// maxDependents bounds the work that comes with one job finishing.
	maxDependents = 10_000

	linksOverhead = 160
)

// links tie a job to those that it runs after. They are replaced and never changed,
// as a snapshot may be about to write them.
type links struct {
	after     []uint64 // in the order given
	pending   []uint64 // those yet to finish, sorted
	whenDead  pb.WhenDead
	notBefore int64 // while WAITING, when to run at the earliest, if that was ahead
}

// dependents are the jobs that have a certain other one among their pending, by id.
type dependents struct {
	jobs []*job
	gone int // of them, removed since
}

// AfterError means that a job cannot be made to run after another.
type AfterError struct {
	ID   uint64
	Many bool // it has too many waiting for it as it is
}

func (e AfterError) Error() string {
	if e.Many {
		return fmt.Sprintf("job %d has %d others waiting for it, which is the limit", e.ID, maxDependents)
	}
	return fmt.Sprintf("there is no job %d to run after; if it has finished, its queue does not keep finished jobs", e.ID)
}

// checkAfter reports whether all that these jobs are to run after is known.
func (f *FSM) checkAfter(jobs []*pb.NewJob) error {
	var adding map[uint64]int
	for _, n := range jobs {
		if q := f.queues[n.Queue]; q != nil && n.UniqueKey != "" && q.uniq[n.UniqueKey] != nil {
			continue // a duplicate waits for nothing
		}
		for _, id := range n.After {
			if f.jobs[id] == nil {
				return AfterError{ID: id}
			}
			if adding == nil {
				adding = map[uint64]int{}
			}
			if adding[id]++; f.dependents[id].len()+adding[id] > maxDependents {
				return AfterError{ID: id, Many: true}
			}
		}
	}
	return nil
}

func (d *dependents) len() int {
	if d == nil {
		return 0
	}
	return len(d.jobs) - d.gone
}

// newLinks works out what a new job has to wait for. of are the jobs enqueued so far
// by the same request.
func newLinks(n *pb.NewJob, of []*pb.Enqueued) *links {
	if len(n.After)+len(n.AfterIndex) == 0 {
		return nil
	}
	l := &links{after: slices.Clone(n.After), whenDead: n.WhenDead}
	for _, i := range n.AfterIndex {
		if int(i) < len(of) {
			l.after = append(l.after, of[i].Id)
		}
	}
	return l
}

func (l *links) size() int64 {
	if l == nil {
		return 0
	}
	return int64(linksOverhead + 3*8*len(l.after))
}

// runAfter has a new job wait for those in its links, unless they have finished.
func (f *FSM) runAfter(j *job, due int64) {
	l := j.links
	dead := uint64(0)
	for _, id := range l.after {
		p := f.jobs[id]
		// One that is gone can only be an earlier job with the unique key of one in
		// the same request, and has most likely finished.
		if p == nil || p.state == pb.JobState_JOB_STATE_DONE {
			continue
		}
		if p.state == pb.JobState_JOB_STATE_DEAD {
			if l.whenDead == pb.WhenDead_WHEN_DEAD_RUN {
				continue
			}
			dead = id
		}
		l.pending = append(l.pending, id)
	}
	slices.Sort(l.pending)
	l.pending = slices.Compact(l.pending)
	f.await(j)
	switch {
	case len(l.pending) == 0:
		f.start(j, due)
	case dead != 0 && l.whenDead == pb.WhenDead_WHEN_DEAD_DIE:
		f.dieOf(j, dead, "is dead")
	default:
		if due > f.now {
			l.notBefore = due
		}
		f.setState(j, pb.JobState_JOB_STATE_WAITING, 0)
	}
}

// await adds j to the dependents of all that it waits for.
func (f *FSM) await(j *job) {
	for _, id := range j.links.pending {
		d := f.dependents[id]
		if d == nil {
			d = &dependents{}
			f.dependents[id] = d
		}
		d.jobs = append(d.jobs, j) // the newest job, so they stay sorted
	}
}

// start makes a job that waits for nothing else ready, or has it wait for its time.
func (f *FSM) start(j *job, due int64) {
	if due > f.now {
		f.setState(j, pb.JobState_JOB_STATE_SCHEDULED, due)
	} else {
		f.setState(j, pb.JobState_JOB_STATE_READY, 0)
	}
}

func (f *FSM) dieOf(j *job, id uint64, why string) {
	f.before(j)
	f.setError(j, fmt.Sprintf("job %d, which this one was to run after, %s", id, why))
	f.kill(j)
}

// unwait takes a job off the list of what j waits for.
func (f *FSM) unwait(j *job, id uint64) {
	f.before(j)
	l := *j.links
	l.pending = slices.DeleteFunc(slices.Clone(l.pending), func(p uint64) bool { return p == id })
	j.links = &l
}

// resolve lets the dependents of p go on, or not, once p has finished or is being
// removed. Those that have died meanwhile stay dead.
func (f *FSM) resolve(p *job, finished bool) {
	d := f.dependents[p.id]
	if d == nil {
		return
	}
	delete(f.dependents, p.id)
	for _, j := range d.jobs {
		if j.state == pb.JobState_JOB_STATE_UNSPECIFIED {
			continue
		}
		f.unwait(j, p.id)
		switch {
		case j.state != pb.JobState_JOB_STATE_WAITING:
		case !finished && j.links.whenDead != pb.WhenDead_WHEN_DEAD_RUN:
			f.dieOf(j, p.id, "was removed before it finished")
		case len(j.links.pending) == 0:
			f.start(j, j.links.notBefore)
		}
	}
}

// spreadDeaths does what the dependents of jobs that have just died ask for. Doing so
// one by one rather than from within kill keeps long chains off the stack.
func (f *FSM) spreadDeaths() {
	for len(f.died) > 0 {
		p := f.died[0]
		f.died = f.died[1:]
		d := f.dependents[p.id]
		if d == nil || p.state != pb.JobState_JOB_STATE_DEAD {
			continue
		}
		d.jobs = slices.DeleteFunc(d.jobs, func(j *job) bool {
			if j.state == pb.JobState_JOB_STATE_UNSPECIFIED {
				return true
			}
			switch j.links.whenDead {
			case pb.WhenDead_WHEN_DEAD_DIE:
				if j.state == pb.JobState_JOB_STATE_WAITING {
					f.dieOf(j, p.id, "died")
				}
			case pb.WhenDead_WHEN_DEAD_RUN:
				f.unwait(j, p.id)
				if j.state == pb.JobState_JOB_STATE_WAITING && len(j.links.pending) == 0 {
					f.start(j, j.links.notBefore)
				}
				return true
			}
			return false
		})
		if d.gone = 0; len(d.jobs) == 0 {
			delete(f.dependents, p.id)
		}
	}
	f.died = nil
}

// forget removes a job that is gone from the dependents of what it waited for.
func (f *FSM) forget(j *job) {
	if j.links == nil {
		return
	}
	for _, id := range j.links.pending {
		d := f.dependents[id]
		if d.gone++; d.gone > len(d.jobs)/2 {
			d.jobs = slices.DeleteFunc(d.jobs, func(j *job) bool { return j.state == pb.JobState_JOB_STATE_UNSPECIFIED })
			d.gone = 0
		}
		if len(d.jobs) == 0 {
			delete(f.dependents, id)
		}
	}
}

// revive has a dead job run again, after those that it still waits for.
func (f *FSM) revive(j *job) {
	f.before(j)
	j.attempt = 0
	if j.links != nil && len(j.links.pending) > 0 {
		l := *j.links
		l.notBefore = 0
		j.links = &l
		f.setState(j, pb.JobState_JOB_STATE_WAITING, 0)
		return
	}
	f.setState(j, pb.JobState_JOB_STATE_READY, 0)
}

// finish is for a job that is done. Its queue may want to keep it for a while, with
// the result in place of the payload.
func (f *FSM) finish(j *job, result []byte) {
	j.q.completed++
	f.resolve(j, true)
	keep := j.q.cfg.DoneRetentionMs
	if keep == 0 {
		f.removeJob(j)
		return
	}
	f.releaseUnique(j)
	f.setState(j, pb.JobState_JOB_STATE_DONE, f.now+keep)
	f.replacePayload(j, result)
}

func (f *FSM) replacePayload(j *job, p []byte) {
	f.usage.Size = f.usage.Minus(j.size())
	listed := j.spillable()
	if listed {
		f.held -= int64(len(j.payload))
	}
	if !j.ref.IsZero() {
		j.ref.Release()
	}
	j.payload, j.ref = p, payload.Ref{}
	f.usage.Size = f.usage.Plus(j.size())
	switch {
	case j.spillable():
		f.held += int64(len(p))
		if !listed && f.Disk != nil {
			f.recent.pushBack(j)
		}
	case listed && f.Disk != nil:
		f.stale++
	}
}
