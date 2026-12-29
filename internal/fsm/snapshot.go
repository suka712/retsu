package fsm

import (
	"bufio"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"

	"github.com/hashicorp/raft"
	pb "github.com/suka712/retsu/api/retsuv1"
	"google.golang.org/protobuf/encoding/protodelim"
	"google.golang.org/protobuf/proto"
)

// snapshot is a point-in-time copy of the state. Job structs are copied while
// applies are blocked; payloads are immutable, so those are shared.
type snapshot struct {
	small []*pb.SnapshotRecord
	jobs  []job
}

// Snapshot implements raft.FSM.
func (f *FSM) Snapshot() (raft.FSMSnapshot, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	s := &snapshot{jobs: make([]job, 0, len(f.jobs))}
	add := func(r *pb.SnapshotRecord) { s.small = append(s.small, r) }

	add(&pb.SnapshotRecord{Record: &pb.SnapshotRecord_Header{Header: &pb.SnapshotHeader{
		Version: f.version, NowMs: f.now, NextId: f.nextID, NextToken: f.nextToken}}})

	var rest []*job
	for _, name := range slices.Sorted(maps.Keys(f.queues)) {
		q := f.queues[name]
		add(&pb.SnapshotRecord{Record: &pb.SnapshotRecord_Queue{Queue: q.info()}})
		for _, key := range slices.Sorted(maps.Keys(q.uniq)) {
			u := q.uniq[key]
			add(&pb.SnapshotRecord{Record: &pb.SnapshotRecord_Unique{Unique: &pb.SnapshotUnique{
				Queue: name, Key: key, JobId: u.jobID, UntilMs: u.until}}})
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
	return s, nil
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
	bw := bufio.NewWriterSize(w, 1<<20)
	n := uint64(0)
	put := func(r *pb.SnapshotRecord) error {
		n++
		_, err := protodelim.MarshalTo(bw, r)
		return err
	}
	for _, r := range s.small {
		if err := put(r); err != nil {
			return err
		}
	}
	for i := range s.jobs {
		if err := put(&pb.SnapshotRecord{Record: &pb.SnapshotRecord_Job{Job: s.jobs[i].proto()}}); err != nil {
			return err
		}
	}
	if err := put(&pb.SnapshotRecord{Record: &pb.SnapshotRecord_EndCount{EndCount: n}}); err != nil {
		return err
	}
	return bw.Flush()
}

// Restore implements raft.FSM. The current state is replaced only once the
// whole snapshot has been read.
func (f *FSM) Restore(rc io.ReadCloser) error {
	defer rc.Close()
	fresh := New(nil)
	fresh.MaxVersion, fresh.loading = f.MaxVersion, true
	r := bufio.NewReaderSize(rc, 1<<20)
	opts := protodelim.UnmarshalOptions{MaxSize: -1}
	for n := uint64(0); ; n++ {
		var rec pb.SnapshotRecord
		if err := opts.UnmarshalFrom(r, &rec); err != nil {
			if errors.Is(err, io.EOF) {
				err = io.ErrUnexpectedEOF
			}
			return fmt.Errorf("snapshot record %d: %w", n, err)
		}
		if end, ok := rec.Record.(*pb.SnapshotRecord_EndCount); ok {
			if end.EndCount != n {
				return fmt.Errorf("snapshot has %d records, want %d", n, end.EndCount)
			}
			break
		}
		if err := fresh.load(&rec); err != nil {
			return err
		}
	}
	// Keys whose job is gone are waiting out their TTL.
	for _, q := range fresh.queues {
		for _, u := range q.uniq {
			if !u.live {
				fresh.uniqTimers.set(u, u.until)
			}
		}
	}
	sortJobs(fresh.loaded)
	for _, j := range fresh.loaded {
		j.q.index.move(j.id, pb.JobState_JOB_STATE_UNSPECIFIED, j.state)
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	f.version, f.now, f.nextID, f.nextToken = fresh.version, fresh.now, fresh.nextID, fresh.nextToken
	f.bytes = fresh.bytes
	f.jobs, f.queues, f.schedules = fresh.jobs, fresh.queues, fresh.schedules
	f.sessions, f.nodes = fresh.sessions, fresh.nodes
	f.jobTimers, f.uniqTimers, f.sessionTimers = fresh.jobTimers, fresh.uniqTimers, fresh.sessionTimers
	clear(f.touched)
	return nil
}

func (f *FSM) load(rec *pb.SnapshotRecord) error {
	switch r := rec.Record.(type) {
	case *pb.SnapshotRecord_Header:
		if r.Header.Version > f.MaxVersion {
			return fmt.Errorf("snapshot needs version %d and this node supports %d; upgrade it", r.Header.Version, f.MaxVersion)
		}
		f.version, f.now, f.nextID, f.nextToken = r.Header.Version, r.Header.NowMs, r.Header.NextId, r.Header.NextToken
	case *pb.SnapshotRecord_Queue:
		// Per-state counts are rebuilt as jobs load.
		q := f.queue(r.Queue.Name)
		q.cfg = withDefaults(r.Queue.Config)
		q.enqueued, q.completed = r.Queue.EnqueuedTotal, r.Queue.CompletedTotal
		q.retried, q.died, q.expired = r.Queue.RetriedTotal, r.Queue.DeadTotal, r.Queue.ExpiredTotal
	case *pb.SnapshotRecord_Unique:
		q := f.queue(r.Unique.Queue)
		u := &unique{
			timer: timer{id: r.Unique.JobId}, q: q, key: r.Unique.Key,
			until: r.Unique.UntilMs, jobID: r.Unique.JobId,
		}
		q.uniq[u.key] = u
		f.bytes += u.size()
	case *pb.SnapshotRecord_Job:
		p := r.Job
		j := &job{
			timer: timer{id: p.Id}, q: f.queue(p.Queue), kind: p.Kind, payload: p.Payload,
			priority: uint8(p.Priority), attempt: p.Attempt, maxAttempts: p.MaxAttempts,
			enqueuedAt: p.EnqueuedAtMs, lastError: p.LastError, schedule: p.Schedule,
		}
		f.jobs[j.id] = j
		f.bytes += j.size()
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
	s, err := f.Snapshot()
	if err != nil {
		return "", err
	}
	h := sha256.New()
	if err := s.(*snapshot).write(h); err != nil {
		return "", err
	}
	return fmt.Sprintf("%x", h.Sum(nil)), nil
}
