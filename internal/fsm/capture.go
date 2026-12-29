package fsm

import (
	"errors"
	"io"
	"maps"
	"slices"

	"github.com/hashicorp/raft"
	pb "github.com/suka712/retsu/api/retsuv1"
	"github.com/suka712/retsu/internal/payload"
	"google.golang.org/protobuf/proto"
)

const (
	// captureStep is how many jobs to copy before letting commands through.
	captureStep = 512
	// moveBudget bounds what one snapshot rewrites to empty payload files.
	moveBudget = 256 << 20
)

var errReplaced = errors.New("the state was replaced by another snapshot")

// capture writes the state as it was at one moment while commands go on changing
// it. It walks the jobs a few at a time, and a command that is about to change one
// that has not been reached copies it first. So the state machine never has to
// stop for a snapshot, however many jobs there are.
type capture struct {
	f      *FSM
	small  []*pb.SnapshotRecord
	queues []*queue
	// Copies of what changed too soon.
	jobs []captured
	keys []*unique

	replaced bool                   // the walk cannot go on
	sparse   map[*payload.File]bool // files to move payloads out of
	size     int                    // of a step, in jobs
	between  func()                 // called after each step, by tests
}

type captured struct {
	was job
	now *job
}

// before must be called ahead of any change to a job.
func (f *FSM) before(j *job) {
	if f.capture != nil && j.gen != f.gen {
		f.capture.jobs = append(f.capture.jobs, f.copy(j))
	}
}

func (f *FSM) copy(j *job) captured {
	j.gen = f.gen
	if j.uniq != nil {
		j.uniq.gen = f.gen // goes with the job
	}
	return captured{*j, j}
}

// beforeKey must be called ahead of removing a unique key.
func (f *FSM) beforeKey(u *unique) {
	if f.capture != nil && u.gen != f.gen {
		u.gen = f.gen
		f.capture.keys = append(f.capture.keys, u)
	}
}

// newCapture starts a snapshot of the state as it is now.
func (f *FSM) newCapture() *capture {
	f.gen++ // which marks every job as yet to be captured
	c := &capture{f: f, small: f.smallRecords(), size: captureStep}
	c.small[0].GetHeader().NextOrder = f.nextOrder
	for _, name := range slices.Sorted(maps.Keys(f.queues)) {
		c.queues = append(c.queues, f.queues[name])
	}
	if f.Disk != nil {
		c.sparse = f.Disk.Sparse(moveBudget)
	}
	f.capture = c
	return c
}

func (c *capture) Release() {
	c.f.mu.Lock()
	defer c.f.mu.Unlock()
	if c.f.capture == c {
		c.f.capture = nil
	}
}

func (c *capture) Persist(sink raft.SnapshotSink) error {
	if err := c.write(sink); err != nil {
		sink.Cancel()
		return err
	}
	if err := sink.Close(); err != nil {
		return err
	}
	if d := c.f.Disk; d != nil {
		// Older snapshots are gone now. Failing to tidy up does not spoil this one.
		if keep, err := d.Kept(); err == nil {
			d.Sweep(keep)
		}
	}
	return nil
}

func (c *capture) write(w io.Writer) error {
	out := newRecordWriter(w)
	for _, r := range c.small {
		if err := out.put(r); err != nil {
			return err
		}
	}
	batch := make([]captured, 0, c.size)
	for _, q := range c.queues {
		for after, more := uint64(0), true; more; {
			err := c.step(func() {
				more = false
				n := 0
				q.index.each(pb.JobState_JOB_STATE_UNSPECIFIED, after, func(id uint64) bool {
					if n++; n > c.size {
						more = true
						return false
					}
					after = id
					if j := c.f.jobs[id]; j.gen != c.f.gen {
						batch = append(batch, c.f.copy(j))
					}
					return true
				})
			}, &batch, out)
			if err != nil {
				return err
			}
		}
	}
	if err := c.writeKeys(&batch, out); err != nil {
		return err
	}
	return out.finish(c.f.Disk)
}

// step runs copy while no command can, then writes what it and any commands since
// the last step have copied.
func (c *capture) step(copy func(), batch *[]captured, out *recordWriter) error {
	*batch = (*batch)[:0]
	c.f.mu.Lock()
	if c.replaced {
		c.f.mu.Unlock()
		return errReplaced
	}
	copy()
	jobs, keys := c.jobs, c.keys
	c.jobs, c.keys = nil, nil
	c.f.mu.Unlock()
	if c.between != nil {
		c.between()
	}
	for _, u := range keys {
		if err := out.key(u); err != nil {
			return err
		}
	}
	for _, some := range [][]captured{*batch, jobs} {
		if err := c.store(some); err != nil {
			return err
		}
		for i := range some {
			if err := out.job(&some[i].was); err != nil {
				return err
			}
		}
	}
	return nil
}

// writeKeys writes the keys that outlived their job. The others went with theirs.
func (c *capture) writeKeys(batch *[]captured, out *recordWriter) error {
	for _, q := range c.queues {
		c.f.mu.Lock()
		n := 0
		// A map may change during a loop over it: what is removed before it is
		// reached was copied then, and what is added is too new to matter.
		for _, u := range q.uniq {
			c.f.beforeKey(u)
			if n++; n%c.size == 0 {
				c.f.mu.Unlock()
				if err := c.step(func() {}, batch, out); err != nil {
					return err
				}
				c.f.mu.Lock()
			}
		}
		c.f.mu.Unlock()
	}
	// From here on nothing more needs to be copied.
	return c.step(func() { c.f.capture = nil }, batch, out)
}

// store puts the payloads of these jobs on disk, unless they are there already in
// a file that is to be kept.
func (c *capture) store(jobs []captured) error {
	d := c.f.Disk
	if d == nil {
		return nil
	}
	var (
		moved    []int
		payloads [][]byte
	)
	for i := range jobs {
		j := &jobs[i].was
		if j.length() <= smallPayload || !j.ref.IsZero() && !c.sparse[j.ref.File()] {
			continue
		}
		p, err := j.load()
		if err != nil {
			d.Fail(err)
			return err
		}
		moved, payloads = append(moved, i), append(payloads, p)
	}
	if len(moved) == 0 {
		return nil
	}
	refs, err := d.Append(payloads)

	c.f.mu.Lock()
	defer c.f.mu.Unlock()
	for i, r := range refs {
		x := &jobs[moved[i]]
		// The job itself may be gone by now, or have a result instead of its payload,
		// or that may have been moved out.
		if x.now.state == pb.JobState_JOB_STATE_UNSPECIFIED || x.now.ref != x.was.ref || c.replaced ||
			x.now.state == pb.JobState_JOB_STATE_DONE && x.was.state != pb.JobState_JOB_STATE_DONE {
			r.Release()
		} else {
			if !x.now.ref.IsZero() {
				x.now.ref.Release()
			}
			x.now.ref = r
		}
		x.was.ref = r
	}
	return err
}

// smallRecords returns everything but the jobs and unique keys. There is never
// much of it.
func (f *FSM) smallRecords() []*pb.SnapshotRecord {
	out := []*pb.SnapshotRecord{{Record: &pb.SnapshotRecord_Header{Header: &pb.SnapshotHeader{
		Version: f.version, NowMs: f.now, NextId: f.nextID, NextToken: f.nextToken}}}}
	add := func(r *pb.SnapshotRecord) { out = append(out, r) }
	for _, name := range slices.Sorted(maps.Keys(f.queues)) {
		q := f.queues[name]
		add(&pb.SnapshotRecord{Record: &pb.SnapshotRecord_Queue{Queue: q.info()}, PaidNs: q.paid})
	}
	for _, name := range slices.Sorted(maps.Keys(f.schedules)) {
		add(&pb.SnapshotRecord{Record: &pb.SnapshotRecord_Schedule{
			Schedule: proto.Clone(f.schedules[name].Schedule).(*pb.Schedule)}})
	}
	for _, id := range slices.Sorted(maps.Keys(f.nodes)) {
		add(&pb.SnapshotRecord{Record: &pb.SnapshotRecord_Node{Node: f.nodes[id]}})
	}
	for _, id := range slices.Sorted(maps.Keys(f.sessions)) {
		ss := f.sessions[id]
		rec := &pb.SnapshotSession{ClientId: id, AckBelow: ss.ackBelow, LastSeenMs: ss.at - SessionTTLMs}
		for _, seq := range slices.Sorted(maps.Keys(ss.replies)) {
			r := &pb.SnapshotReply{Seq: seq}
			switch m := ss.replies[seq].(type) {
			case *pb.EnqueueResponse:
				r.Reply = &pb.SnapshotReply_Enqueue{Enqueue: m}
			case *pb.SettleResponse:
				r.Reply = &pb.SnapshotReply_Settle{Settle: m}
			}
			rec.Replies = append(rec.Replies, r)
		}
		add(&pb.SnapshotRecord{Record: &pb.SnapshotRecord_Session{Session: rec}})
	}
	return out
}
