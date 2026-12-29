package node

import (
	"context"
	"slices"
	"sync"
	"time"

	"github.com/hashicorp/raft"
)

// clock tells the time by the cluster rather than by this machine. Leases,
// delays and retries all hang on the time the leader writes into the log, so
// one machine with its clock set wrong must not decide it.
//
// The time has reached T once a majority of the nodes' clocks say so. Between
// comparisons it runs on this machine's elapsed time, which setting a clock
// does not touch.
type clock struct {
	n     *Node
	start time.Time // zero of elapsed

	mu     sync.Mutex
	alone  bool          // gave up on hearing from a majority
	last   time.Duration // newest time given out, since the Unix epoch
	lastAt time.Duration // when that was, in elapsed time
}

// elapsed counts from the start of the process and ignores changes to the clock.
func (c *clock) elapsed() time.Duration { return time.Since(c.start) }

// own is how far this machine's clock is ahead of elapsed.
func (c *clock) own() time.Duration {
	return time.Duration(c.n.cfg.Now().UnixNano()) - c.elapsed()
}

// agreed is the time according to a majority. It is not ok until enough nodes
// have been heard from.
func (c *clock) agreed() (t time.Duration, ok bool) {
	var ahead []time.Duration
	voters := 0
	for _, s := range c.n.members() {
		if s.Suffrage != raft.Voter {
			continue
		}
		voters++
		if string(s.ID) == c.n.cfg.ID {
			ahead = append(ahead, c.own())
		} else if a := c.n.peers.last(s.ID); a.HelloResponse != nil {
			// Even an old answer will do: clocks drift apart very slowly.
			ahead = append(ahead, a.ahead)
		}
	}
	quorum := voters/2 + 1
	if len(ahead) < quorum {
		return 0, false
	}
	slices.Sort(ahead)
	return c.elapsed() + ahead[len(ahead)-quorum], true
}

// next is the time for the leader to write into the log. If the log is ahead of
// the time agreed on, it moves a little slower than real time until the two
// meet: standing still would freeze every lease and delay for as long.
func (c *clock) next() time.Duration {
	now, _ := c.agreed()
	c.mu.Lock()
	defer c.mu.Unlock()
	at := c.elapsed()
	slow := c.last + (at-c.lastAt)*9/10
	c.last = max(now, slow, time.Duration(c.n.fsm.Now())*time.Millisecond)
	c.lastAt = at
	return c.last
}

// stamp returns the time for the next log entry in Unix milliseconds. A leader
// that has not heard a majority's clocks asks them first, since acting on a time
// that is about to leap forward would cut short any lease granted meanwhile.
func (c *clock) stamp(ctx context.Context) int64 {
	if c.n.fsm.Version() < clockVersion {
		return c.n.cfg.Now().UnixMilli()
	}
	_, ok := c.agreed()
	c.mu.Lock()
	alone := c.alone
	c.mu.Unlock()
	if !ok && !alone {
		ok = c.n.peers.wait(ctx, func() bool { _, ok := c.agreed(); return ok })
	}
	c.mu.Lock()
	c.alone = !ok
	c.mu.Unlock()
	return c.next().Milliseconds()
}

// now is about what stamp would return, without asking anyone.
func (c *clock) now() int64 {
	if c.n.fsm.Version() < clockVersion {
		return c.n.cfg.Now().UnixMilli()
	}
	return c.next().Milliseconds()
}

// Now is the agreed time, for judging when something is due by the calendar.
func (n *Node) Now() (time.Time, bool) {
	if n.fsm.Version() < clockVersion {
		return n.cfg.Now(), true
	}
	t, ok := n.clock.agreed()
	return time.Unix(0, int64(t)), ok
}
