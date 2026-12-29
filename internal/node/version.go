package node

import (
	"context"
	"fmt"

	"github.com/hashicorp/raft"
	pb "github.com/suka712/retsu/api/retsuv1"
)

// clockVersion is the cluster version from which every node tells the others the
// time. Before that a leader has only its own clock to go by.
const clockVersion = 1

// VersionError means an operation has to wait until every node is upgraded.
type VersionError struct{ Runs, Needs uint32 }

func (e *VersionError) Error() string {
	return fmt.Sprintf("the cluster runs at version %d and this needs %d; upgrade every node first", e.Runs, e.Needs)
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
