package node

import (
	"fmt"
	"sync/atomic"

	"github.com/suka712/retsu/internal/fsm"
)

// FullError means that some node has no room for more jobs.
type FullError struct{ Reason string }

func (e *FullError) Error() string { return "the cluster is full: " + e.Reason }

// DefaultMaxBytes is a quarter of the memory this process may use, or 0 if that
// is not known. The rest leaves room for the garbage collector, which lets the
// heap double, and for copying the state into a snapshot.
func DefaultMaxBytes() int64 { return machineMemory() / 4 }

// maxBytes is the limit of whichever member has the lowest, as every node holds
// every job. 0 means there is none.
func (n *Node) maxBytes() int64 {
	limit := n.cfg.MaxBytes
	for _, s := range n.members() {
		if b := n.peers.last(s.ID).GetMaxBytes(); b > 0 && (limit == 0 || b < limit) {
			limit = b
		}
	}
	return limit
}

// payloadMemory is how much of the payloads a node with this limit holds in memory
// before it moves the oldest to disk. More would gain little, as the kernel caches
// the files.
func payloadMemory(limit int64) int64 {
	const enough = 64 << 20
	if limit == 0 {
		return enough
	}
	return min(limit/4, enough)
}

// memory is how much memory s takes up on a node with this limit.
func (n *Node) memory(s fsm.Size, limit int64) int64 {
	if n.fsm.Version() >= fsm.SpillVersion {
		s.Payloads = min(s.Payloads, payloadMemory(limit))
	}
	return s.Records + s.Payloads
}

// checkRoom reports whether these jobs would fit on every node.
func (n *Node) checkRoom(more fsm.Size) error {
	limit := n.maxBytes()
	if limit == 0 {
		return nil
	}
	used := n.fsm.Size().Plus(n.batch.adding.load())
	if n.memory(used.Plus(more), limit) > limit {
		return &FullError{fmt.Sprintf("jobs take up %d MiB of memory and the smallest node allows %d MiB",
			n.memory(used, limit)>>20, limit>>20)}
	}
	return nil
}

// atomicSize is a fsm.Size that several goroutines add to.
type atomicSize struct{ records, payloads atomic.Int64 }

func (a *atomicSize) add(s fsm.Size) {
	a.records.Add(s.Records)
	a.payloads.Add(s.Payloads)
}

func (a *atomicSize) sub(s fsm.Size) { a.add(fsm.Size{Records: -s.Records, Payloads: -s.Payloads}) }

func (a *atomicSize) load() fsm.Size {
	return fsm.Size{Records: a.records.Load(), Payloads: a.payloads.Load()}
}
