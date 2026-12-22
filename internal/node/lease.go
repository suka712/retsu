package node

import (
	"container/list"
	"context"
	"sync"
	"time"

	pb "github.com/suka712/retsu/api/retsuv1"
)

// waiters holds long-polling consumers in arrival order, per queue.
type waiters struct {
	mu     sync.Mutex
	queues map[string]*list.List
}

type waiter struct {
	want  int
	ready chan struct{}
	elem  *list.Element // nil once woken or removed
}

func newWaiters() *waiters { return &waiters{queues: map[string]*list.List{}} }

func (w *waiters) add(queue string, want int) *waiter {
	w.mu.Lock()
	defer w.mu.Unlock()
	l := w.queues[queue]
	if l == nil {
		l = list.New()
		w.queues[queue] = l
	}
	x := &waiter{want: want, ready: make(chan struct{})}
	x.elem = l.PushBack(x)
	return x
}

// remove reports whether x was still waiting. If not, it was woken for jobs
// that someone else should now be told about.
func (w *waiters) remove(queue string, x *waiter) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if x.elem == nil {
		return false
	}
	w.take(queue, x)
	return true
}

func (w *waiters) take(queue string, x *waiter) {
	l := w.queues[queue]
	l.Remove(x.elem)
	x.elem = nil
	if l.Len() == 0 {
		delete(w.queues, queue)
	}
}

// wake rouses just enough consumers to take n jobs, longest-waiting first.
func (w *waiters) wake(queue string, n int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for n > 0 {
		l := w.queues[queue]
		if l == nil {
			return
		}
		x := l.Front().Value.(*waiter)
		w.take(queue, x)
		close(x.ready)
		n -= x.want
	}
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
		if n.fsm.Available(r.Queue) > 0 {
			res, err := n.tryLease(ctx, r)
			if err != nil || len(res.Jobs) > 0 {
				return res, err
			}
		}
		if r.WaitMs <= 0 {
			return &pb.LeaseResponse{}, nil
		}
		w := n.waiters.add(r.Queue, int(r.MaxJobs))
		// A job may have arrived, or leadership left, before we were listed.
		if n.fsm.Available(r.Queue) > 0 || !n.IsLeader() {
			n.waiters.remove(r.Queue, w)
			continue
		}
		select {
		case <-w.ready:
			continue
		case <-timeout.C:
		case <-ctx.Done():
		}
		if !n.waiters.remove(r.Queue, w) {
			// We were woken as we gave up; pass it on.
			n.waiters.wake(r.Queue, n.fsm.Available(r.Queue))
		}
		return &pb.LeaseResponse{}, ctx.Err()
	}
}

func (n *Node) tryLease(ctx context.Context, r *pb.LeaseRequest) (*pb.LeaseResponse, error) {
	p, err := n.submit(ctx, &pb.Op{Op: &pb.Op_Lease{Lease: r}})
	if err != nil {
		return nil, err
	}
	select {
	case res := <-p.done:
		if res.Err != nil {
			return nil, res.Err
		}
		return res.Msg.(*pb.LeaseResponse), nil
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
