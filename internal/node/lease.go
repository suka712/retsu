package node

import (
	"container/list"
	"context"
	"sync"
	"time"

	pb "github.com/suka712/retsu/api/retsuv1"
	"github.com/suka712/retsu/internal/fsm"
)

// waiters holds long-polling consumers in arrival order, per queue.
type waiters struct {
	mu     sync.Mutex
	queues map[string]*list.List
	asked  map[string]int // jobs, see ask
}

type waiter struct {
	req   *pb.LeaseRequest
	ready chan struct{}
	elem  *list.Element // nil once woken or removed
	// lease is set before ready closes if a lease is already in the log.
	lease *proposal
}

func newWaiters() *waiters {
	return &waiters{queues: map[string]*list.List{}, asked: map[string]int{}}
}

func (w *waiters) add(r *pb.LeaseRequest) *waiter {
	w.mu.Lock()
	defer w.mu.Unlock()
	l := w.queues[r.Queue]
	if l == nil {
		l = list.New()
		w.queues[r.Queue] = l
	}
	x := &waiter{req: r, ready: make(chan struct{})}
	x.elem = l.PushBack(x)
	return x
}

// remove reports whether x was still waiting. If not, it was woken for jobs
// that it must now lease, or that someone else should be told about.
func (w *waiters) remove(x *waiter) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if x.elem == nil {
		return false
	}
	w.take(x)
	return true
}

func (w *waiters) take(x *waiter) {
	l := w.queues[x.req.Queue]
	l.Remove(x.elem)
	x.elem = nil
	if l.Len() == 0 {
		delete(w.queues, x.req.Queue)
	}
}

// wake rouses just enough consumers to take n jobs, longest-waiting first.
func (w *waiters) wake(queue string, n int) {
	w.rouse(queue, n, func(*waiter) {})
}

func (w *waiters) rouse(queue string, n int, tell func(*waiter)) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for n > 0 {
		l := w.queues[queue]
		if l == nil {
			return
		}
		x := l.Front().Value.(*waiter)
		w.take(x)
		tell(x)
		close(x.ready)
		n -= int(x.req.MaxJobs)
	}
}

func (w *waiters) empty() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.queues) == 0
}

// ask records that leases for so many jobs are on their way through the log.
func (w *waiters) ask(queue string, jobs int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.asked[queue] += jobs; w.asked[queue] == 0 {
		delete(w.asked, queue)
	}
}

// wakeForRates rouses consumers of queues whose rate limit lets more jobs through
// now than it did. No command comes with that, as with other reasons to wake.
func (n *Node) wakeForRates() {
	w := n.waiters
	w.mu.Lock()
	asked := make(map[string]int, len(w.queues))
	for queue := range w.queues {
		asked[queue] = w.asked[queue]
	}
	w.mu.Unlock()
	for queue, jobs := range asked {
		w.wake(queue, n.available(queue)-jobs)
	}
}

func (n *Node) available(queue string) int { return n.fsm.Available(queue, n.clock.now()) }

// ride returns leases for consumers that are waiting for what this batch adds. In
// the same log entry as the jobs, they save the second trip through the log that a
// consumer would make once woken. One that turns out to get nothing, because its
// job was a duplicate say, goes back to waiting.
func (n *Node) ride(batch []*proposal, now int64) []*proposal {
	if n.waiters.empty() {
		return nil
	}
	adds := map[string]int{}
	for _, p := range batch {
		if o, ok := p.op.Op.(*pb.Op_Enqueue); ok {
			for _, j := range o.Enqueue.Jobs {
				if j.DelayMs <= 0 && j.RunAtMs <= now && len(j.After)+len(j.AfterIndex) == 0 {
					adds[j.Queue]++
				}
			}
		}
	}
	var leases []*proposal
	for queue, added := range adds {
		n.waiters.rouse(queue, n.fsm.Leasable(queue, added, now), func(x *waiter) {
			x.lease = &proposal{op: &pb.Op{Op: &pb.Op_Lease{Lease: x.req}}, done: make(chan fsm.Result, 1)}
			leases = append(leases, x.lease)
		})
	}
	return leases
}

func (w *waiters) wakeAll() {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, l := range w.queues {
		for e := l.Front(); e != nil; e = e.Next() {
			x := e.Value.(*waiter)
			x.elem = nil
			close(x.ready)
		}
	}
	clear(w.queues)
}

// Lease grants up to r.MaxJobs jobs, waiting up to r.WaitMs for the first.
func (n *Node) Lease(ctx context.Context, r *pb.LeaseRequest) (*pb.LeaseResponse, error) {
	timeout := time.NewTimer(time.Duration(r.WaitMs) * time.Millisecond)
	defer timeout.Stop()
	for {
		if !n.IsLeader() {
			return nil, n.NotLeader()
		}
		if n.available(r.Queue) > 0 {
			res, err := n.tryLease(ctx, r)
			if err != nil || len(res.Jobs) > 0 {
				return res, err
			}
		}
		if r.WaitMs <= 0 {
			return &pb.LeaseResponse{}, nil
		}
		w := n.waiters.add(r)
		// A job may have arrived, or leadership left, before we were listed.
		if (n.available(r.Queue) > 0 || !n.IsLeader()) && n.waiters.remove(w) {
			continue
		}
		waiting := true
		select {
		case <-w.ready:
		case <-timeout.C:
			waiting = false
		case <-ctx.Done():
			waiting = false
		}
		if !waiting && n.waiters.remove(w) {
			return &pb.LeaseResponse{}, ctx.Err()
		}
		if w.lease != nil {
			res, err := n.awaitLease(ctx, w.lease)
			if err != nil || len(res.Jobs) > 0 {
				return res, err
			}
		}
		if !waiting {
			// We were woken as we gave up; pass it on.
			n.waiters.wake(r.Queue, n.available(r.Queue))
			return &pb.LeaseResponse{}, ctx.Err()
		}
	}
}

func (n *Node) tryLease(ctx context.Context, r *pb.LeaseRequest) (*pb.LeaseResponse, error) {
	n.waiters.ask(r.Queue, int(r.MaxJobs))
	defer n.waiters.ask(r.Queue, -int(r.MaxJobs))
	p, err := n.submit(ctx, &pb.Op{Op: &pb.Op_Lease{Lease: r}})
	if err != nil {
		return nil, err
	}
	return n.awaitLease(ctx, p)
}

func (n *Node) awaitLease(ctx context.Context, p *proposal) (*pb.LeaseResponse, error) {
	select {
	case res := <-p.done:
		if res.Err != nil {
			return nil, res.Err
		}
		return res.Msg.(*pb.LeaseResponse), n.fsm.Load(res)
	case <-n.batch.stopped:
		return nil, ErrUncertain
	case <-ctx.Done():
		// The consumer left while its lease was being granted. Hand the jobs
		// back now rather than leaving them stuck until the lease expires.
		go n.abandon(p)
		return nil, ctx.Err()
	}
}

func (n *Node) abandon(p *proposal) {
	select {
	case res := <-p.done:
		if res.Err == nil {
			n.Release(res.Msg.(*pb.LeaseResponse).Jobs)
		}
	case <-n.batch.stopped:
	}
}

// Release returns leased jobs that never reached a consumer.
func (n *Node) Release(jobs []*pb.LeasedJob) {
	if len(jobs) == 0 {
		return
	}
	req := &pb.SettleRequest{}
	for _, j := range jobs {
		req.Settlements = append(req.Settlements, &pb.Settlement{Id: j.Id, Token: j.Token, Action: pb.Settlement_ACTION_RELEASE})
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := n.Propose(ctx, &pb.Op{Op: &pb.Op_Settle{Settle: req}}); err != nil {
		n.log.Debug("release failed; leases will expire", "jobs", len(jobs), "err", err)
	}
}
