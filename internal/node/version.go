package node

import (
	"context"
	"fmt"
	"time"

	"github.com/hashicorp/raft"
	pb "github.com/suka712/retsu/api/retsuv1"
)

// clockVersion is the cluster version from which every node tells the others the
// time. Before that a leader has only its own clock to go by.
const clockVersion = 1

// VersionError means an operation has to wait until every node is upgraded.
type VersionError struct{ Runs, Needs uint32 }

func (e *VersionError) Error() string {
	return fmt.Sprintf("the cluster runs at version %d and this needs %d; every node must be upgraded and running first", e.Runs, e.Needs)
}

// waitForVersion returns an error unless the cluster runs at version v. If it is
// just about to, as in the first moments of a new cluster, it waits.
func (n *Node) waitForVersion(ctx context.Context, v uint32) error {
	for range 100 {
		runs := n.fsm.Version()
		if runs >= v {
			return nil
		}
		if n.supported() < v {
			return &VersionError{Runs: runs, Needs: v}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(20 * time.Millisecond):
		}
	}
	return ErrUncertain
}

// supported is the newest version that every member has lately said it can run.
func (n *Node) supported() uint32 {
	v := n.fsm.MaxVersion
	for _, s := range n.members() {
		if s.ID == raft.ServerID(n.cfg.ID) {
			continue
		}
		a := n.peers.last(s.ID)
		if !a.fresh() {
			return 0
		}
		v = min(v, a.Version)
	}
	return v
}

// raiseVersion moves the cluster to the newest version it can run. It never
// goes back: from then on the log may hold operations that need it.
func (n *Node) raiseVersion(ctx context.Context) {
	// So that no older node is admitted in between. If one is being admitted
	// now, try again later rather than hold up the leader's other work.
	if !n.membership.TryLock() {
		return
	}
	defer n.membership.Unlock()
	runs, can := n.fsm.Version(), n.supported()
	if can <= runs {
		return
	}
	// Not Propose, which would hold this back until the version is raised.
	p, err := n.enqueue(ctx, &pb.Op{Op: &pb.Op_SetVersion{SetVersion: can}}, can)
	if err == nil {
		_, err = n.await(ctx, p)
	}
	if err != nil {
		n.log.Debug("raise version", "err", err)
		return
	}
	n.log.Info("cluster version raised", "from", runs, "to", can)
}
