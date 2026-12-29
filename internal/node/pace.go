package node

import (
	"sync"
	"sync/atomic"
	"time"
)

const (
	minInFlight = 2
	maxInFlight = maxAppendsInFlight
	// pacePeriod is how long the shortest commit counts for. It has to be long
	// enough to see one that did not have to queue.
	pacePeriod = 5 * time.Second
)

// pace works out how many batches may be on their way through Raft at once.
//
// Each batch keeps the disk busy for a while and then mostly waits for the
// network, so as many fit as the time to commit one is longer than the time to
// store it. Between machines that are 10 ms apart that is about ten. Any fewer
// leaves the disk idle. In one rack it is two, and any more would cut the same
// work into smaller batches that queue for the disk: always allowing 16 halved
// the throughput there.
type pace struct {
	store atomic.Int64 // average time to store a batch, in nanoseconds

	mu    sync.Mutex
	best  [2]time.Duration // shortest commit in this period and the last; 0 is none
	since time.Time
}

// stored notes how long a write to the log took.
func (p *pace) stored(took time.Duration) {
	old := p.store.Load()
	if old == 0 {
		old = int64(took)
	}
	p.store.Store(old + (int64(took)-old)/16) // racing updates may lose one, which is fine
}

// committed notes how long a batch took from start to finish. The shortest time
// is the one to go by, as the others include waiting for each other.
func (p *pace) committed(took time.Duration) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if time.Since(p.since) > pacePeriod {
		p.best = [2]time.Duration{0, p.best[0]}
		p.since = time.Now()
	}
	if p.best[0] == 0 || took < p.best[0] {
		p.best[0] = took
	}
}

func (p *pace) inFlight() int {
	p.mu.Lock()
	best := p.best[0]
	if last := p.best[1]; best == 0 || last > 0 && last < best {
		best = last
	}
	p.mu.Unlock()
	return min(max(int(int64(best)/max(p.store.Load(), 1)), minInFlight), maxInFlight)
}
