package fsm

import pb "github.com/suka712/retsu/api/retsuv1"

// What things take up in memory besides their contents, measured and rounded up.
const (
	jobOverhead   = 256
	keyOverhead   = 144
	queueOverhead = 1024
)

// smallPayload is the length up to which a payload always stays in memory. On disk
// it would save little, as a job takes up several times that without it.
const smallPayload = 64

// Size is how much room jobs take up.
type Size struct {
	Records  int64 // always in memory
	Payloads int64 // those that may be left on disk
}

func (s Size) Plus(t Size) Size  { return Size{s.Records + t.Records, s.Payloads + t.Payloads} }
func (s Size) Minus(t Size) Size { return Size{s.Records - t.Records, s.Payloads - t.Payloads} }

// usage is the size of the state, and how much of its payloads is in memory.
type usage struct {
	Size
	held   int64
	recent deque // the jobs whose payloads those are, oldest first
	stale  int   // entries of recent that are no longer spillable
}

func (j *job) length() int {
	if j.ref.IsZero() {
		return len(j.payload)
	}
	return j.ref.Len()
}

func (j *job) size() (s Size) {
	s.Records = int64(jobOverhead+len(j.kind)+len(j.schedule)+len(j.lastError)) + j.links.size()
	s.add(j.length())
	return s
}

// spillable reports whether the payload is in memory and worth moving out.
func (j *job) spillable() bool { return j.payload != nil && len(j.payload) > smallPayload }

func (s *Size) add(payload int) {
	if payload <= smallPayload {
		s.Records += int64(payload)
	} else {
		s.Payloads += int64(payload)
	}
}

func (u *unique) size() int64 { return int64(keyOverhead + len(u.key)) }

// SizeOf is what jobs will take up once added.
func SizeOf(jobs ...*pb.NewJob) (s Size) {
	for _, j := range jobs {
		s.Records += int64(jobOverhead + len(j.Kind))
		s.add(len(j.Payload))
		if j.UniqueKey != "" {
			s.Records += int64(keyOverhead + len(j.UniqueKey))
		}
		if n := len(j.After) + len(j.AfterIndex); n > 0 {
			s.Records += (&links{after: make([]uint64, n)}).size()
		}
	}
	return s
}

// Size is about how much room the jobs, keys and queues take up.
func (f *FSM) Size() Size {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.usage.Size
}

// Held is how much of the payloads is in memory.
func (f *FSM) Held() int64 {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.held
}

// count adds a new job to the usage.
func (f *FSM) count(j *job) {
	f.usage.Size = f.usage.Plus(j.size())
	if j.spillable() {
		f.held += int64(len(j.payload))
		if f.Disk != nil {
			f.recent.pushBack(j)
		}
	}
}

// uncount takes a job that is gone back out, along with its payload.
func (f *FSM) uncount(j *job) {
	f.usage.Size = f.usage.Minus(j.size())
	if j.spillable() {
		f.held -= int64(len(j.payload))
		if f.Disk != nil {
			f.stale++
		}
	}
	if !j.ref.IsZero() {
		j.ref.Release()
	}
	j.payload, j.ref = nil, noRef
	// Most jobs are done long before their payload would be moved out.
	if f.stale > 1024 && f.stale > f.recent.n/2 {
		f.recent.drop(func(j *job) bool { return !j.spillable() })
		f.stale = 0
	}
}

func (f *FSM) setError(j *job, msg string) {
	f.Records += int64(len(msg) - len(j.lastError))
	j.lastError = msg
}

func (f *FSM) dropKey(u *unique) {
	f.beforeKey(u)
	delete(u.q.uniq, u.key)
	f.Records -= u.size()
}
