package fsm

// timer is an intrusive heap node. Embedding it in the thing that expires lets
// us cancel and reschedule in O(log n) without leaving stale entries behind.
type timer struct {
	at  int64
	id  uint64 // breaks ties, so expiry order is the same on every replica
	pos int    // index in the heap plus one; 0 when not scheduled
}

func (t *timer) node() *timer { return t }

type timed interface{ node() *timer }

// timerHeap is a min-heap on (at, id).
type timerHeap[T timed] struct{ items []T }

func (h *timerHeap[T]) peek() (T, bool) {
	if len(h.items) == 0 {
		var zero T
		return zero, false
	}
	return h.items[0], true
}

// set schedules x at the given time, moving it if already scheduled.
func (h *timerHeap[T]) set(x T, at int64) {
	n := x.node()
	n.at = at
	if n.pos == 0 {
		h.items = append(h.items, x)
		n.pos = len(h.items)
	}
	i := n.pos - 1
	if !h.up(i) {
		h.down(i)
	}
}

func (h *timerHeap[T]) remove(x T) {
	n := x.node()
	if n.pos == 0 {
		return
	}
	i, last := n.pos-1, len(h.items)-1
	if i != last {
		h.swap(i, last)
	}
	var zero T
	h.items[last] = zero
	h.items = h.items[:last]
	n.pos = 0
	if i != last && !h.up(i) {
		h.down(i)
	}
}

func (h *timerHeap[T]) less(i, j int) bool {
	a, b := h.items[i].node(), h.items[j].node()
	return a.at < b.at || (a.at == b.at && a.id < b.id)
}

func (h *timerHeap[T]) swap(i, j int) {
	h.items[i], h.items[j] = h.items[j], h.items[i]
	h.items[i].node().pos = i + 1
	h.items[j].node().pos = j + 1
}

func (h *timerHeap[T]) up(i int) bool {
	moved := false
	for i > 0 {
		parent := (i - 1) / 2
		if !h.less(i, parent) {
			break
		}
		h.swap(i, parent)
		i, moved = parent, true
	}
	return moved
}

func (h *timerHeap[T]) down(i int) {
	for {
		c := 2*i + 1
		if c >= len(h.items) {
			return
		}
		if c+1 < len(h.items) && h.less(c+1, c) {
			c++
		}
		if !h.less(c, i) {
			return
		}
		h.swap(i, c)
		i = c
	}
}
