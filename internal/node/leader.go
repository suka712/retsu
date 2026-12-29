package node

import (
	"context"
	"fmt"
	"math"
	"time"
	_ "time/tzdata" // schedules must not depend on the host's zone files

	"github.com/hashicorp/raft"
	"github.com/robfig/cron/v3"
	pb "github.com/suka712/retsu/api/retsuv1"
	"github.com/suka712/retsu/internal/fsm"
)

// timerResolution is how often the leader looks for due work.
const timerResolution = 10 * time.Millisecond

// lead does the leader's background work until ctx ends.
func (n *Node) lead(ctx context.Context) {
	// Catch up with everything earlier leaders committed before acting on it.
	term := n.raft.CurrentTerm()
	if err := waitFor(ctx, n.raft.Barrier(30*time.Second)); err != nil {
		n.log.Debug("barrier", "err", err)
		return
	}
	n.caughtUp.Store(term)
	n.registerNodes(ctx)
	defer n.startUpkeep(ctx)()
	t := time.NewTicker(timerResolution)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		// A schedule that comes due while there is no room stays due.
		if now, ok := n.Now(); ok && n.checkRoom(fsm.Size{}) == nil {
			for _, s := range n.fsm.DueSchedules(now.UnixMilli()) {
				n.fire(ctx, s, now)
			}
		}
		n.wakeForRates()
		// Any command advances the clock, so an explicit tick is only needed
		// when nothing else has done so. Loop: one tick expires a bounded batch.
		now := n.clock.stamp(ctx)
		for at, ok := n.fsm.NextTimer(); ok && at <= now; at, ok = n.fsm.NextTimer() {
			if _, err := n.Propose(ctx, &pb.Op{Op: &pb.Op_Tick{Tick: &pb.Tick{}}}); err != nil {
				break
			}
		}
	}
}

// waitFor waits for f or for ctx to end. If Raft shuts down at the wrong moment, it
// forgets about a barrier that is on its way through the state machine, and f by
// itself would wait forever.
func waitFor(ctx context.Context, f raft.Future) error {
	done := make(chan error, 1)
	go func() { done <- f.Error() }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (n *Node) registerNodes(ctx context.Context) {
	known := n.fsm.Nodes()
	put := func(p *pb.Node) {
		if _, err := n.Propose(ctx, &pb.Op{Op: &pb.Op_PutNode{PutNode: p}}); err != nil {
			n.log.Debug("register node", "id", p.Id, "err", err)
		}
	}
	if me := known[n.cfg.ID]; me == nil || me.ApiAddr != n.cfg.APIAddr {
		put(&pb.Node{Id: n.cfg.ID, RaftAddr: n.cfg.RaftAddr, ApiAddr: n.cfg.APIAddr})
	}
	for _, p := range n.cfg.Peers {
		if known[p.ID] == nil && p.ID != n.cfg.ID {
			put(&pb.Node{Id: p.ID, RaftAddr: p.RaftAddr, ApiAddr: p.APIAddr})
		}
	}
}

func (n *Node) fire(ctx context.Context, s *pb.Schedule, now time.Time) {
	// Counting from now, not from the missed time, collapses fires missed
	// during an outage into this one.
	next, err := NextFire(s.Cron, s.Timezone, now)
	if err != nil {
		n.log.Error("schedule disabled", "name", s.Name, "err", err)
		next = math.MaxInt64
	}
	op := &pb.Op{Op: &pb.Op_Fire{Fire: &pb.FireSchedule{Name: s.Name, AtMs: s.NextMs, NextMs: next}}}
	if _, err := n.Propose(ctx, op); err != nil {
		n.log.Debug("fire", "name", s.Name, "err", err)
	}
}

// NextFire returns the first time after t, in Unix milliseconds, that spec
// matches in the given zone.
func NextFire(spec, zone string, t time.Time) (int64, error) {
	loc, err := time.LoadLocation(zone)
	if err != nil {
		return 0, err
	}
	s, err := cron.ParseStandard(spec)
	if err != nil {
		return 0, err
	}
	next := s.Next(t.In(loc))
	if next.IsZero() {
		return 0, fmt.Errorf("schedule %q never fires", spec)
	}
	return next.UnixMilli(), nil
}
