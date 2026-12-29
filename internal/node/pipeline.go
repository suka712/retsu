package node

import (
	"sync"

	"github.com/hashicorp/raft"
)

// safeTransport makes Raft's pipelines safe to use. In raft v1.8.0 one can
// deadlock: its decoder quits on a rejected append or a newer term, and if a
// send is waiting to hand over to it just then, nothing ever closes the pipeline.
// Replication to that follower stops for good and shutdown hangs. Closing the
// pipeline as soon as the decoder is bound to quit releases the send.
//
// Remove this once github.com/hashicorp/raft/pull/739 has been released.
type safeTransport struct{ *raft.NetworkTransport }

func (t safeTransport) AppendEntriesPipeline(id raft.ServerID, target raft.ServerAddress) (raft.AppendPipeline, error) {
	p, err := t.NetworkTransport.AppendEntriesPipeline(id, target)
	if err != nil {
		return nil, err
	}
	s := &safePipeline{AppendPipeline: p, out: make(chan raft.AppendFuture), done: make(chan struct{})}
	go s.forward()
	return s, nil
}

type safePipeline struct {
	raft.AppendPipeline
	out  chan raft.AppendFuture
	done chan struct{}
	once sync.Once
}

func (p *safePipeline) Consumer() <-chan raft.AppendFuture { return p.out }

func (p *safePipeline) Close() error {
	p.once.Do(func() { close(p.done) })
	return p.AppendPipeline.Close()
}

// forward passes replies on to the decoder until one that it will quit on.
func (p *safePipeline) forward() {
	for {
		select {
		case f := <-p.AppendPipeline.Consumer():
			if f.Error() != nil {
				// The connection broke. Raft would take this for a reply, and so
				// for a sign that the follower is alive.
				p.Close()
				return
			}
			select {
			case p.out <- f:
			case <-p.done:
				return
			}
			if r := f.Response(); !r.Success || r.Term > f.Request().Term {
				p.Close()
				return
			}
		case <-p.done:
			return
		}
	}
}
