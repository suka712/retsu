package fsm

import (
	"bufio"
	"cmp"
	"crypto/sha256"
	"fmt"
	"io"
	"maps"
	"slices"

	"github.com/hashicorp/raft"
	pb "github.com/suka712/retsu/api/retsuv1"
	"github.com/suka712/retsu/internal/payload"
	"google.golang.org/protobuf/proto"
)

// Snapshot implements raft.FSM. A capture needs nodes that go by the order of a
// record, so older ones get the jobs in order, copied while nothing else runs.
func (f *FSM) Snapshot() (raft.FSMSnapshot, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.version >= SpillVersion {
		return f.newCapture(), nil
	}
	return f.newCopy(), nil
}

// snapshot is a copy of the whole state, always the same for equal states. Payloads
// never change, so those are shared.
type snapshot struct {
	small []*pb.SnapshotRecord
	jobs  []job
}

func (f *FSM) newCopy() *snapshot {
	s := &snapshot{small: f.smallRecords(), jobs: make([]job, 0, len(f.jobs))}
	var rest []*job
	for _, name := range slices.Sorted(maps.Keys(f.queues)) {
		q := f.queues[name]
		for _, key := range slices.Sorted(maps.Keys(q.uniq)) {
			s.small = append(s.small, q.uniq[key].record())
		}
		// Ready jobs are written in lease order, which restoring preserves.
		for p := range q.ready {
			q.ready[p].each(func(j *job) {
				if j.state == pb.JobState_JOB_STATE_READY {
					s.jobs = append(s.jobs, *j)
				}
			})
		}
	}
	for _, j := range f.jobs {
		if j.state != pb.JobState_JOB_STATE_READY {
			rest = append(rest, j)
		}
	}
	sortJobs(rest)
	for _, j := range rest {
		s.jobs = append(s.jobs, *j)
	}
	return s
}

func (u *unique) record() *pb.SnapshotRecord {
	return &pb.SnapshotRecord{Record: &pb.SnapshotRecord_Unique{Unique: &pb.SnapshotUnique{
		Queue: u.q.name, Key: u.key, JobId: u.jobID, UntilMs: u.until}}}
}

func (s *snapshot) Persist(sink raft.SnapshotSink) error {
	if err := s.write(sink); err != nil {
		sink.Cancel()
		return err
	}
	return sink.Close()
}

func (s *snapshot) Release() { s.small, s.jobs = nil, nil }

func (s *snapshot) write(w io.Writer) error {
	out := newRecordWriter(w)
	for _, r := range s.small {
		if err := out.put(r); err != nil {
			return err
		}
	}
	for i := range s.jobs {
		p, err := s.jobs[i].load()
		if err != nil {
			return err
		}
		j := s.jobs[i].proto()
		j.Payload = p
		if err := out.put(&pb.SnapshotRecord{Record: &pb.SnapshotRecord_Job{Job: j}}); err != nil {
			return err
		}
	}
	return out.finish(nil)
}

// Restore implements raft.FSM. The current state is replaced only once the
// whole snapshot has been read.
func (f *FSM) Restore(rc io.ReadCloser) error {
	defer rc.Close()
	fresh := New(nil)
	fresh.MaxVersion, fresh.Disk, fresh.loading = f.MaxVersion, f.Disk, true
	err := fresh.read(rc)

	f.mu.Lock()
	defer f.mu.Unlock()
	old := &f.state
	if err != nil {
		old = &fresh.state
	}
	for _, j := range old.jobs {
		if !j.ref.IsZero() {
			j.ref.Release()
		}
	}
	if err != nil {
		return err
	}
	f.state = fresh.state
	if f.capture != nil {
		f.capture.replaced = true
		f.capture = nil
	}
	clear(f.touched)
	return nil
}

func (f *FSM) read(rc io.ReadCloser) error {
	var files map[uint32]*payload.File
	r := bufio.NewReaderSize(rc, 1<<20)
	if s := storedSnapshot(rc); s != nil {
		files, r = s.files, s.r
	}
	for n := uint64(0); ; n++ {
		var rec pb.SnapshotRecord
		if err := readRecord(r, &rec); err != nil {
			return fmt.Errorf("snapshot record %d: %w", n, err)
		}
		if end, ok := rec.Record.(*pb.SnapshotRecord_EndCount); ok {
			if end.EndCount != n {
				return fmt.Errorf("snapshot has %d records, want %d", n, end.EndCount)
			}
			break
		}
		if err := f.load(&rec, files); err != nil {
			return err
		}
		f.spill()
	}
	// Keys whose job is gone are waiting out their TTL.
	for _, q := range f.queues {
		for _, u := range q.uniq {
			if !u.live {
				f.uniqTimers.set(u, u.until)
			}
		}
	}
	sortJobs(f.loaded)
	for _, j := range f.loaded {
		j.q.index.move(j.id, pb.JobState_JOB_STATE_UNSPECIFIED, j.state)
		if j.links != nil {
			f.await(j)
		}
	}
	slices.SortFunc(f.loaded, func(a, b *job) int { return cmp.Compare(a.order, b.order) })
	for _, j := range f.loaded {
		if j.state == pb.JobState_JOB_STATE_READY {
			j.q.ready[j.priority].pushBack(j)
		}
	}
	return nil
}

func (f *FSM) load(rec *pb.SnapshotRecord, files map[uint32]*payload.File) error {
	switch r := rec.Record.(type) {
	case *pb.SnapshotRecord_Header:
		if r.Header.Version > f.MaxVersion {
			return fmt.Errorf("snapshot needs version %d and this node supports %d; upgrade it", r.Header.Version, f.MaxVersion)
		}
		f.version, f.now, f.nextID, f.nextToken = r.Header.Version, r.Header.NowMs, r.Header.NextId, r.Header.NextToken
		f.nextOrder = max(1, r.Header.NextOrder)
	case *pb.SnapshotRecord_Queue:
		// Per-state counts are rebuilt as jobs load.
		q := f.queue(r.Queue.Name)
		q.cfg, q.paid = withDefaults(r.Queue.Config), rec.PaidNs
		q.enqueued, q.completed = r.Queue.EnqueuedTotal, r.Queue.CompletedTotal
		q.retried, q.died, q.expired = r.Queue.RetriedTotal, r.Queue.DeadTotal, r.Queue.ExpiredTotal
	case *pb.SnapshotRecord_Unique:
		q := f.queue(r.Unique.Queue)
		u := &unique{
			timer: timer{id: r.Unique.JobId}, q: q, key: r.Unique.Key,
			until: r.Unique.UntilMs, jobID: r.Unique.JobId,
		}
		q.uniq[u.key] = u
		f.Records += u.size()
	case *pb.SnapshotRecord_Job:
		p := r.Job
		j := &job{
			timer: timer{id: p.Id}, q: f.queue(p.Queue), kind: p.Kind, payload: p.Payload,
			priority: uint8(p.Priority), attempt: p.Attempt, maxAttempts: p.MaxAttempts,
			enqueuedAt: p.EnqueuedAtMs, lastError: p.LastError, schedule: p.Schedule,
			order: rec.Order,
		}
		if len(p.After) > 0 {
			j.links = &links{after: p.After, pending: p.WaitingFor, whenDead: p.WhenDead}
			if p.State == pb.JobState_JOB_STATE_WAITING {
				j.links.notBefore = p.DueMs
			}
		}
		if j.order == 0 {
			j.order = f.nextOrder
			f.nextOrder++
		}
		if at := rec.Stored; at != nil {
			file := files[at.File]
			if file == nil {
				return fmt.Errorf("job %d has its payload in file %d, which is missing", p.Id, at.File)
			}
			j.ref = file.At(at.Offset, at.Length)
			j.ref.Retain()
		}
		f.jobs[j.id] = j
		f.count(j)
		f.loaded = append(f.loaded, j)
		f.setState(j, p.State, p.DueMs)
		j.token, j.worker = p.Token, p.Worker
		if p.UniqueKey != "" {
			u := j.q.uniq[p.UniqueKey]
			if u == nil {
				return fmt.Errorf("job %d holds unknown key %q", p.Id, p.UniqueKey)
			}
			j.uniq, u.live = u, true
		}
	case *pb.SnapshotRecord_Schedule:
		f.schedules[r.Schedule.Name] = schedule{r.Schedule}
	case *pb.SnapshotRecord_Node:
		f.nodes[r.Node.Id] = r.Node
	case *pb.SnapshotRecord_Session:
		ss := &session{timer: timer{id: r.Session.ClientId}, ackBelow: r.Session.AckBelow, replies: map[uint64]proto.Message{}}
		for _, rep := range r.Session.Replies {
			switch m := rep.Reply.(type) {
			case *pb.SnapshotReply_Enqueue:
				ss.replies[rep.Seq] = m.Enqueue
			case *pb.SnapshotReply_Settle:
				ss.replies[rep.Seq] = m.Settle
			}
		}
		f.sessions[ss.id] = ss
		f.sessionTimers.set(ss, r.Session.LastSeenMs+SessionTTLMs)
	default:
		return fmt.Errorf("unknown snapshot record %T", r)
	}
	return nil
}

// Hash fingerprints the whole state; equal states hash equal.
func (f *FSM) Hash() (string, error) {
	f.mu.RLock()
	s := f.newCopy()
	f.mu.RUnlock()
	h := sha256.New()
	if err := s.write(h); err != nil {
		return "", err
	}
	return fmt.Sprintf("%x", h.Sum(nil)), nil
}
