package node

import (
	"context"
	"sync/atomic"
	"time"

	pb "github.com/suka712/retsu/api/retsuv1"
	"github.com/suka712/retsu/internal/fsm"
	"google.golang.org/protobuf/proto"
)

const (
	maxBatchOps   = 2048
	maxBatchBytes = 512 << 10
)

type proposal struct {
	op    *pb.Op
	needs uint32 // cluster version
	size  int
	adds  int64           // memory that its jobs will take up
	done  chan fsm.Result // buffered; receives exactly one result
}

// batcher folds concurrent operations into shared Raft log entries. An fsync
// and a round trip cost the same for one operation as for a thousand. While as
// many batches are in flight as pace allows, new operations gather into the next
// one, so batches grow with load and nothing waits on an artificial delay.
type batcher struct {
	n        *Node
	in       chan *proposal
	inFlight atomic.Int64
	freed    chan struct{} // tells run that a batch is done
	// adding is the memory that jobs on their way through the log will take up.
	adding atomic.Int64
	// stopped is closed when run returns; proposals still queued then will
	// never be answered.
	stopped chan struct{}
}

func newBatcher(n *Node) *batcher {
	return &batcher{
		n: n, in: make(chan *proposal, maxBatchOps),
		freed: make(chan struct{}, 1), stopped: make(chan struct{}),
	}
}

func (b *batcher) run(ctx context.Context) {
	defer close(b.stopped)
	var next *proposal // taken from in, but did not fit the last batch
	for {
		first := next
		next = nil
		if first == nil {
			select {
			case <-ctx.Done():
				return
			case first = <-b.in:
			}
		}
		batch, bytes := []*proposal{first}, first.size
		full := false
		add := func(p *proposal) {
			if bytes+p.size > maxBatchBytes {
				next, full = p, true
				return
			}
			batch = append(batch, p)
			bytes += p.size
			full = len(batch) == maxBatchOps
		}
		// Gather until there is room for another batch in flight...
		for b.inFlight.Load() >= int64(b.n.pace.inFlight()) {
			in := b.in
			if full {
				in = nil
			}
			select {
			case <-ctx.Done():
				return
			case <-b.freed:
			case p := <-in:
				add(p)
			}
		}
		// ...then take whatever else is already waiting.
		for !full {
			select {
			case p := <-b.in:
				add(p)
				continue
			default:
			}
			break
		}
		b.inFlight.Add(1)
		b.submit(ctx, batch)
	}
}

// done makes room for another batch.
func (b *batcher) done() {
	b.inFlight.Add(-1)
	select {
	case b.freed <- struct{}{}:
	default:
	}
}

func (b *batcher) submit(ctx context.Context, batch []*proposal) {
	now := b.n.clock.stamp(ctx)
	batch = append(batch, b.n.ride(batch, now)...)
	cmd := &pb.Command{NowMs: now, Ops: make([]*pb.Op, len(batch))}
	for i, p := range batch {
		cmd.Ops[i] = p.op
		cmd.Version = max(cmd.Version, p.needs)
	}
	fail := func(err error) {
		for _, p := range batch {
			b.adding.Add(-p.adds)
			p.done <- fsm.Result{Err: err}
		}
		b.done()
	}
	data, err := proto.Marshal(cmd)
	if err != nil {
		fail(err)
		return
	}
	b.n.metrics.batchOps.Observe(float64(len(batch)))
	start := time.Now()
	future := b.n.raft.Apply(data, 5*time.Second) // in order: only run calls this
	go func() {
		if err := future.Error(); err != nil {
			fail(b.n.raftError(err))
			return
		}
		took := time.Since(start)
		b.n.pace.committed(took)
		b.n.metrics.commit.Observe(took.Seconds())
		for i, r := range future.Response().([]fsm.Result) {
			b.adding.Add(-batch[i].adds)
			batch[i].done <- r
		}
		b.done()
	}()
}

// submit queues op for the log, provided the cluster's version is new enough.
func (n *Node) submit(ctx context.Context, op *pb.Op) (*proposal, error) {
	needs := fsm.Needs(op)
	if needs > 0 && n.IsLeader() {
		if err := n.waitForVersion(ctx, needs); err != nil {
			return nil, err
		}
	}
	return n.enqueue(ctx, op, needs)
}

// adds is how much memory op will take up for good.
func adds(op *pb.Op) int64 {
	if o, ok := op.Op.(*pb.Op_Enqueue); ok {
		return fsm.SizeOf(o.Enqueue.Jobs...)
	}
	return 0
}

func (n *Node) enqueue(ctx context.Context, op *pb.Op, needs uint32) (*proposal, error) {
	if !n.IsLeader() {
		return nil, n.NotLeader()
	}
	p := &proposal{op: op, needs: needs, size: proto.Size(op), adds: adds(op), done: make(chan fsm.Result, 1)}
	if p.adds > 0 {
		if err := n.checkRoom(p.adds); err != nil {
			return nil, err
		}
		n.batch.adding.Add(p.adds)
	}
	select {
	case n.batch.in <- p:
		return p, nil
	case <-ctx.Done():
		n.batch.adding.Add(-p.adds)
		return nil, ctx.Err()
	case <-n.batch.stopped:
		return nil, ErrUncertain
	}
}

// Propose replicates op and returns its result once a quorum has it on disk. If
// ctx ends first the operation may still take effect.
func (n *Node) Propose(ctx context.Context, op *pb.Op) (proto.Message, error) {
	p, err := n.submit(ctx, op)
	if err != nil {
		return nil, err
	}
	return n.await(ctx, p)
}

func (n *Node) await(ctx context.Context, p *proposal) (proto.Message, error) {
	select {
	case r := <-p.done:
		return r.Msg, r.Err
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-n.batch.stopped:
		return nil, ErrUncertain
	}
}
