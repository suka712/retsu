package node

import (
	"context"
	"time"

	pb "github.com/suka712/retsu/api/retsuv1"
	"github.com/suka712/retsu/internal/fsm"
	"google.golang.org/protobuf/proto"
)

const (
	maxBatchOps   = 2048
	maxBatchBytes = 512 << 10
	// pipelineDepth is how many batches may be on their way through Raft at
	// once. While all are busy, new operations gather into the next batch, so
	// batches grow with load and nothing waits on an artificial delay. One would
	// leave Raft idle between batches; more than two splits the same work into
	// smaller batches that queue for the disk (4 was 45% slower).
	pipelineDepth = 2
)

type proposal struct {
	op    *pb.Op
	needs uint32 // cluster version
	size  int
	done  chan fsm.Result // buffered; receives exactly one result
}

// batcher folds concurrent operations into shared Raft log entries. An fsync
// and a round trip cost the same for one operation as for a thousand.
type batcher struct {
	n     *Node
	in    chan *proposal
	slots chan struct{}
	// stopped is closed when run returns; proposals still queued then will
	// never be answered.
	stopped chan struct{}
}

func newBatcher(n *Node) *batcher {
	return &batcher{
		n: n, in: make(chan *proposal, maxBatchOps),
		slots: make(chan struct{}, pipelineDepth), stopped: make(chan struct{}),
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
		// Gather until a pipeline slot frees up...
		for acquired := false; !acquired; {
			in := b.in
			if full {
				in = nil
			}
			select {
			case <-ctx.Done():
				return
			case b.slots <- struct{}{}:
				acquired = true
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
		b.submit(ctx, batch)
	}
}

func (b *batcher) submit(ctx context.Context, batch []*proposal) {
	cmd := &pb.Command{NowMs: b.n.clock.stamp(ctx), Ops: make([]*pb.Op, len(batch))}
	for i, p := range batch {
		cmd.Ops[i] = p.op
		cmd.Version = max(cmd.Version, p.needs)
	}
	fail := func(err error) {
		for _, p := range batch {
			p.done <- fsm.Result{Err: err}
		}
		<-b.slots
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
		b.n.metrics.commit.Observe(time.Since(start).Seconds())
		for i, r := range future.Response().([]fsm.Result) {
			batch[i].done <- r
		}
		<-b.slots
	}()
}

// submit queues op for the log, provided the cluster's version is new enough.
func (n *Node) submit(ctx context.Context, op *pb.Op) (*proposal, error) {
	needs := fsm.Needs(op)
	if needs > 0 && n.IsLeader() {
		if runs := n.fsm.Version(); runs < needs {
			return nil, &VersionError{Runs: runs, Needs: needs}
		}
	}
	return n.enqueue(ctx, op, needs)
}

func (n *Node) enqueue(ctx context.Context, op *pb.Op, needs uint32) (*proposal, error) {
	if !n.IsLeader() {
		return nil, n.NotLeader()
	}
	p := &proposal{op: op, needs: needs, size: proto.Size(op), done: make(chan fsm.Result, 1)}
	select {
	case n.batch.in <- p:
		return p, nil
	case <-ctx.Done():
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
