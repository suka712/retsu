package fsm

import pb "github.com/suka712/retsu/api/retsuv1"

// A rate limit spreads jobs evenly: each uses up a slice of time, and may be leased
// once the slice has passed. All that takes is one number for a queue, the time up
// to which slices are used up. It never lies in the future, and if the queue has been
// quiet it counts as little further back than a burst of slices.

// setRate fills in the rate limit of out from c.
func setRate(out, c *pb.QueueConfig) {
	out.RatePeriodMs = min(c.RatePeriodMs, MaxRatePeriodMs)
	if out.RatePeriodMs <= 0 {
		out.RatePeriodMs = DefaultRatePeriodMs
	}
	out.RateBurst = c.RateBurst
	if out.RateBurst == 0 {
		// Enough for a tenth of a second, as jobs are not handed out one by one.
		out.RateBurst = uint32(max(1, int64(out.RateJobs)*100/out.RatePeriodMs))
	}
	out.RateBurst = min(out.RateBurst, out.RateJobs)
}

// slice is the time that one job uses up, in nanoseconds.
func (q *queue) slice() int64 {
	jobs := int64(q.cfg.RateJobs)
	return (q.cfg.RatePeriodMs*1_000_000 + jobs - 1) / jobs // rounded up, to stay within the limit
}

// maxLate is how late a job may be handed out without putting off those after it.
// Otherwise a queue would never quite reach its rate, as nobody asks for a job at the
// very moment that it comes free.
const maxLate = 20_000_000

func (q *queue) paidUntil(now int64) int64 {
	late := min(q.slice()/2, maxLate)
	return max(q.paid, now*1_000_000-int64(q.cfg.RateBurst)*q.slice()-late)
}

// allowance is how many jobs the rate limit lets through at this time.
func (q *queue) allowance(now int64) uint64 {
	return uint64(max(0, now*1_000_000-q.paidUntil(now)) / q.slice())
}

func (q *queue) pay(now int64, jobs int) {
	q.paid = q.paidUntil(now) + int64(jobs)*q.slice()
}
