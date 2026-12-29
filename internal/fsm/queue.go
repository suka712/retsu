package fsm

import (
	pb "github.com/suka712/retsu/api/retsuv1"
	"github.com/suka712/retsu/internal/payload"
)

const (
	// Priorities is the number of priority levels.
	Priorities = 10

	DefaultMaxAttempts   = 10
	DefaultBackoffBaseMs = 1_000
	DefaultBackoffMaxMs  = 10 * 60_000
	DefaultRetentionMs   = 7 * 24 * 3_600_000
	DefaultRatePeriodMs  = 1_000
	MaxRatePeriodMs      = 366 * 24 * 3_600_000 // in nanoseconds it has to fit in an int64
)

type job struct {
	timer       // lease expiry, scheduled time or dead-letter purge time
	q           *queue
	kind        string
	payload     []byte      // nil if it is only on disk
	ref         payload.Ref // where it is on disk, if it is
	uniq        *unique
	links       *links // nil unless it runs after other jobs
	lastError   string
	worker      string
	schedule    string
	enqueuedAt  int64
	token       uint64
	order       uint64 // among ready jobs
	attempt     uint32
	maxAttempts uint32
	gen         uint32 // the last snapshot that needs nothing more of this job
	priority    uint8
	state       pb.JobState // unspecified once the job has been removed
}

// counts is how many jobs there are in each JobState.
type counts [7]uint64

type unique struct {
	timer
	q     *queue
	key   string
	until int64
	jobID uint64
	gen   uint32 // as in job
	live  bool   // the job still holds the key regardless of until
}

type queue struct {
	name   string
	cfg    *pb.QueueConfig
	ready  [Priorities]deque
	uniq   map[string]*unique
	counts counts
	index  index
	paid   int64 // see rate.go

	enqueued, completed, retried, died, expired uint64
}

func withDefaults(c *pb.QueueConfig) *pb.QueueConfig {
	out := &pb.QueueConfig{
		MaxAttempts:     c.GetMaxAttempts(),
		BackoffBaseMs:   c.GetBackoffBaseMs(),
		BackoffMaxMs:    c.GetBackoffMaxMs(),
		MaxInFlight:     c.GetMaxInFlight(),
		Paused:          c.GetPaused(),
		DeadRetentionMs: c.GetDeadRetentionMs(),
		MaxJobs:         c.GetMaxJobs(),
		RateJobs:        c.GetRateJobs(),
		Weights:         c.GetWeights(),
		DoneRetentionMs: max(c.GetDoneRetentionMs(), 0),
	}
	if out.MaxAttempts == 0 {
		out.MaxAttempts = DefaultMaxAttempts
	}
	if out.BackoffBaseMs <= 0 {
		out.BackoffBaseMs = DefaultBackoffBaseMs
	}
	if out.BackoffMaxMs <= 0 {
		out.BackoffMaxMs = DefaultBackoffMaxMs
	}
	if out.DeadRetentionMs <= 0 {
		out.DeadRetentionMs = DefaultRetentionMs
	}
	if out.RateJobs > 0 {
		setRate(out, c)
	}
	return out
}

// unfinished is how many jobs are waiting or running.
func (q *queue) unfinished() uint64 {
	return q.counts[pb.JobState_JOB_STATE_READY] + q.counts[pb.JobState_JOB_STATE_SCHEDULED] +
		q.counts[pb.JobState_JOB_STATE_LEASED] + q.counts[pb.JobState_JOB_STATE_WAITING]
}

// available is how many jobs could be leased at this time.
func (q *queue) available(now int64) int { return q.leasable(0, now) }

// leasable is how many jobs could be leased if there were more of them.
func (q *queue) leasable(more int, now int64) int {
	if q.cfg.Paused {
		return 0
	}
	n := q.counts[pb.JobState_JOB_STATE_READY] + uint64(more)
	if limit := uint64(q.cfg.MaxInFlight); limit > 0 {
		leased := q.counts[pb.JobState_JOB_STATE_LEASED]
		if leased >= limit {
			return 0
		}
		n = min(n, limit-leased)
	}
	if q.cfg.RateJobs > 0 {
		n = min(n, q.allowance(now))
	}
	return int(n)
}

// pop takes the oldest ready job of the highest priority or, if priorities have
// weights, of the one whose turn it is. draw decides that.
func (q *queue) pop(draw uint64) *job {
	turn, total := -1, uint64(0)
	for p := Priorities - 1; p >= 0; p-- {
		if !q.waiting(p) {
			continue
		}
		if turn < 0 {
			turn = p
		}
		if p >= len(q.cfg.Weights) {
			continue
		}
		// Going by each in turn, the odds come out in proportion to the weights.
		if w := uint64(q.cfg.Weights[p]); w > 0 {
			total += w
			if mix(draw+uint64(p))%total < w {
				turn = p
			}
		}
	}
	if turn < 0 {
		return nil
	}
	return q.ready[turn].popFront()
}

// waiting reports whether a priority has jobs that are ready, and reclaims the
// slots at its front of those cancelled since.
func (q *queue) waiting(p int) bool {
	d := &q.ready[p]
	for d.n > 0 {
		if d.buf[d.head].state == pb.JobState_JOB_STATE_READY {
			return true
		}
		d.popFront()
	}
	return false
}

func (q *queue) info() *pb.QueueInfo {
	return &pb.QueueInfo{
		Name: q.name, Config: withDefaults(q.cfg),
		Ready:         q.counts[pb.JobState_JOB_STATE_READY],
		Scheduled:     q.counts[pb.JobState_JOB_STATE_SCHEDULED],
		Leased:        q.counts[pb.JobState_JOB_STATE_LEASED],
		Waiting:       q.counts[pb.JobState_JOB_STATE_WAITING],
		Done:          q.counts[pb.JobState_JOB_STATE_DONE],
		Dead:          q.counts[pb.JobState_JOB_STATE_DEAD],
		EnqueuedTotal: q.enqueued, CompletedTotal: q.completed,
		RetriedTotal: q.retried, DeadTotal: q.died, ExpiredTotal: q.expired,
	}
}

// deque is a growable ring buffer.
type deque struct {
	buf  []*job
	head int
	n    int
}

func (d *deque) resize(size int) {
	buf := make([]*job, size)
	for i := range d.n {
		buf[i] = d.buf[(d.head+i)&(len(d.buf)-1)]
	}
	d.buf, d.head = buf, 0
}

func (d *deque) pushBack(j *job) {
	if d.n == len(d.buf) {
		d.resize(max(8, 2*d.n))
	}
	d.buf[(d.head+d.n)&(len(d.buf)-1)] = j
	d.n++
}

func (d *deque) popFront() *job {
	if d.n == 0 {
		return nil
	}
	j := d.buf[d.head]
	d.buf[d.head] = nil
	d.head = (d.head + 1) & (len(d.buf) - 1)
	d.n--
	if len(d.buf) > 1024 && d.n < len(d.buf)/4 {
		d.resize(len(d.buf) / 2)
	}
	return j
}

func (d *deque) each(f func(*job)) {
	for i := range d.n {
		f(d.buf[(d.head+i)&(len(d.buf)-1)])
	}
}

// drop removes the entries that gone picks.
func (d *deque) drop(gone func(*job) bool) {
	size := 8
	for size < d.n {
		size *= 2
	}
	kept := deque{buf: make([]*job, size)}
	d.each(func(j *job) {
		if !gone(j) {
			kept.pushBack(j)
		}
	})
	*d = kept
}
