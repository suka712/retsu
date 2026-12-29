package fsm

import pb "github.com/suka712/retsu/api/retsuv1"

// What things take up in memory besides their contents, measured and rounded up.
const (
	jobOverhead   = 256
	keyOverhead   = 144
	queueOverhead = 1024
)

func (j *job) size() int64 {
	return int64(jobOverhead + len(j.payload) + len(j.kind) + len(j.schedule) + len(j.lastError))
}

func (u *unique) size() int64 { return int64(keyOverhead + len(u.key)) }

// SizeOf is what jobs will take up once added.
func SizeOf(jobs ...*pb.NewJob) int64 {
	n := int64(0)
	for _, j := range jobs {
		n += int64(jobOverhead + len(j.Payload) + len(j.Kind))
		if j.UniqueKey != "" {
			n += int64(keyOverhead + len(j.UniqueKey))
		}
	}
	return n
}

// Bytes is about how much memory the jobs, keys and queues take up.
func (f *FSM) Bytes() int64 {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.bytes
}

func (f *FSM) setError(j *job, msg string) {
	f.bytes += int64(len(msg) - len(j.lastError))
	j.lastError = msg
}

func (f *FSM) dropKey(u *unique) {
	delete(u.q.uniq, u.key)
	f.bytes -= u.size()
}
