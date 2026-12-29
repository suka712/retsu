package node

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/hashicorp/raft"
	pb "github.com/suka712/retsu/api/retsuv1"
)

const membershipTimeout = 10 * time.Second

// upkeep is the leader's work on the cluster itself. It runs apart from the
// timers, which must not wait for it.
func (n *Node) upkeep(ctx context.Context) {
	t := time.NewTicker(peerInterval)
	defer t.Stop()
	for {
		n.raiseVersion(ctx)
		n.promote()
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

func (n *Node) startUpkeep(ctx context.Context) (wait func()) {
	var wg sync.WaitGroup
	wg.Go(func() { n.upkeep(ctx) })
	return wg.Wait
}

// AddNode admits a running, empty node. It receives the log at once but has no
// vote until promote finds that it has caught up: a majority that counted it any
// sooner might have to wait for it.
func (n *Node) AddNode(ctx context.Context, p *pb.Node) error {
	if !n.IsLeader() {
		return n.NotLeader()
	}
	n.membership.Lock()
	defer n.membership.Unlock()
	add := n.raft.AddNonvoter
	if runs := n.fsm.Version(); runs == 0 {
		add = n.raft.AddVoter // older leaders do not promote
	} else {
		h, err := n.peers.askStranger(ctx, p.RaftAddr)
		switch {
		case err != nil:
			return fmt.Errorf("no answer from %s at %s; is it running, and as new as the rest? %w", p.Id, p.RaftAddr, err)
		case h.Id != p.Id:
			return fmt.Errorf("the node at %s is %s, not %s", p.RaftAddr, h.Id, p.Id)
		case h.Version < runs:
			return fmt.Errorf("the cluster runs at version %d and %s supports only %d; upgrade it first", runs, p.Id, h.Version)
		case h.MaxBytes > 0 && h.MaxBytes < n.memory(n.fsm.Size(), h.MaxBytes):
			return fmt.Errorf("%s allows jobs %d MiB of memory, but they would take up %d MiB", p.Id, h.MaxBytes>>20, n.memory(n.fsm.Size(), h.MaxBytes)>>20)
		}
	}
	if err := add(raft.ServerID(p.Id), raft.ServerAddress(p.RaftAddr), 0, membershipTimeout).Error(); err != nil {
		return n.raftError(err)
	}
	_, err := n.Propose(ctx, &pb.Op{Op: &pb.Op_PutNode{PutNode: p}})
	return err
}

// promote gives a vote to new nodes that have caught up.
func (n *Node) promote() {
	if n.fsm.Version() == 0 {
		return
	}
	n.membership.Lock()
	defer n.membership.Unlock()
	for _, s := range n.members() {
		if s.Suffrage == raft.Voter || !n.peers.last(s.ID).fresh() || !n.peers.last(s.ID).current {
			continue
		}
		if err := n.raft.AddVoter(s.ID, s.Address, 0, membershipTimeout).Error(); err != nil {
			n.log.Debug("promote", "id", s.ID, "err", err)
			continue
		}
		n.log.Info("node has caught up and can vote", "id", s.ID)
	}
}

// RemoveNode takes a node out of the cluster. A leader asked to remove itself
// hands over first, and the caller is sent on to its successor.
func (n *Node) RemoveNode(ctx context.Context, id string) error {
	if !n.IsLeader() {
		return n.NotLeader()
	}
	if id == n.cfg.ID {
		if err := n.StepDown(); err != nil {
			return err
		}
		return n.NotLeader()
	}
	n.membership.Lock()
	defer n.membership.Unlock()
	if err := n.raft.RemoveServer(raft.ServerID(id), 0, membershipTimeout).Error(); err != nil {
		return n.raftError(err)
	}
	_, err := n.Propose(ctx, &pb.Op{Op: &pb.Op_RemoveNode{RemoveNode: id}})
	return err
}

// StepDown hands leadership to the voter that is most up to date.
func (n *Node) StepDown() error {
	if !n.IsLeader() {
		return n.NotLeader()
	}
	if !slices.ContainsFunc(n.members(), func(s raft.Server) bool {
		return s.Suffrage == raft.Voter && string(s.ID) != n.cfg.ID
	}) {
		return errors.New("no other node can lead")
	}
	if err := n.raft.LeadershipTransfer().Error(); err != nil {
		return fmt.Errorf("could not hand over leadership: %w", err)
	}
	return nil
}
