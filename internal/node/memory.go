package node

import "fmt"

// FullError means the jobs would take up more memory than a node allows.
type FullError struct{ Used, Limit int64 }

func (e *FullError) Error() string {
	return fmt.Sprintf("the cluster is full: jobs take up %d MiB and the smallest node allows %d MiB", e.Used>>20, e.Limit>>20)
}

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

// checkRoom reports whether size more bytes of jobs would fit on every node.
func (n *Node) checkRoom(size int64) error {
	limit := n.maxBytes()
	if used := n.fsm.Bytes() + n.batch.adding.Load(); limit > 0 && used+size > limit {
		return &FullError{Used: used, Limit: limit}
	}
	return nil
}
