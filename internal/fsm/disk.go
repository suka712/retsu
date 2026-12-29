package fsm

import (
	pb "github.com/suka712/retsu/api/retsuv1"
	"github.com/suka712/retsu/internal/payload"
)

// Disk is where payloads go when there are too many to keep in memory.
type Disk struct {
	*payload.Store
	// Memory is how many bytes of payloads to hold before moving out the oldest.
	Memory int64
	// Kept returns the files that the node's snapshots refer to.
	Kept func() (map[uint32]bool, error)
	// Fail is told of an error that leaves the node unable to go on. A payload
	// that cannot be read is still in the other replicas, and one that cannot be
	// written is still in the log.
	Fail func(error)
}

// SpillVersion is the cluster version from which payloads may be left on disk.
// Before that every node has to have room for all of them in memory, and
// snapshots have them in place.
const SpillVersion = 2

var noRef payload.Ref

// spill moves payloads out of memory once there are too many. Those of jobs that
// come and go quickly never get to be the oldest, so they are never written.
func (f *FSM) spill() {
	d := f.Disk
	if d == nil || f.version < SpillVersion || f.held <= d.Memory {
		return
	}
	for enough := d.Memory - d.Memory/8; f.held > enough; {
		var (
			jobs     []*job
			payloads [][]byte
			size     int64
		)
		for f.held-size > enough && size < 1<<20 {
			j := f.recent.popFront()
			if j == nil {
				break
			}
			switch {
			case j.payload == nil:
				f.stale--
			case !j.ref.IsZero(): // written for a snapshot
				f.held -= int64(len(j.payload))
				j.payload = nil
			default:
				jobs, payloads = append(jobs, j), append(payloads, j.payload)
				size += int64(len(j.payload))
			}
		}
		if len(jobs) == 0 && f.recent.n == 0 {
			return
		}
		refs, err := d.Append(payloads)
		for i, r := range refs {
			f.held -= int64(len(payloads[i]))
			jobs[i].payload, jobs[i].ref = nil, r
		}
		if err != nil {
			for _, j := range jobs[len(refs):] {
				f.recent.pushBack(j)
			}
			d.Fail(err)
			return
		}
	}
}

// load returns a job's payload, from disk if need be.
func (j *job) load() ([]byte, error) {
	if j.payload != nil || j.ref.IsZero() {
		return j.payload, nil
	}
	return j.ref.Read()
}

// Load reads the payloads that a lease's jobs lack. Only the leader has a use for
// them, so applying the lease leaves this to it.
func (f *FSM) Load(r Result) error {
	for i, ref := range r.stored {
		if ref.IsZero() {
			continue
		}
		p, err := ref.Read()
		if err != nil {
			f.Disk.Fail(err)
			return err
		}
		r.Msg.(*pb.LeaseResponse).Jobs[i].Payload = p
	}
	return nil
}
