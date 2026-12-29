package fsm

import (
	"math/bits"
	"slices"

	pb "github.com/suka712/retsu/api/retsuv1"
)

// index finds a queue's jobs by state, in id order. Ids only ever grow, so it is
// a sorted list of blocks of 64 ids with a bitmap for each state: a new job goes
// at the end, and one that changes state flips two bits.
type index struct {
	blocks []block
	empty  int // blocks with no jobs left, removed once they are the majority
}

type block struct {
	base uint64                    // of its ids, over 64
	has  [len(counts{}) - 1]uint64 // by JobState, less one
}

func (b *block) none() bool { return *b == block{base: b.base} }

// move records that a job went from one state to another, where UNSPECIFIED
// stands for not being in the queue. Jobs must be added in id order.
func (x *index) move(id uint64, from, to pb.JobState) {
	i := x.find(id / 64)
	if i == len(x.blocks) {
		x.blocks = append(x.blocks, block{base: id / 64})
	}
	b, bit := &x.blocks[i], uint64(1)<<(id%64)
	if from != pb.JobState_JOB_STATE_UNSPECIFIED {
		b.has[from-1] &^= bit
	}
	if to != pb.JobState_JOB_STATE_UNSPECIFIED {
		b.has[to-1] |= bit
		return
	}
	// A block can fill up again only if it is the last, as ids are not reused.
	if b.none() && i < len(x.blocks)-1 {
		x.empty++
		x.compact()
	}
}

// find returns the position of the first block at or after base.
func (x *index) find(base uint64) int {
	lo, hi := 0, len(x.blocks)
	if hi > 0 && x.blocks[hi-1].base <= base { // new jobs, mostly
		if x.blocks[hi-1].base == base {
			return hi - 1
		}
		return hi
	}
	for lo < hi {
		if mid := (lo + hi) / 2; x.blocks[mid].base < base {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

func (x *index) compact() {
	if x.empty < 64 || x.empty < len(x.blocks)/2 {
		return
	}
	x.blocks = slices.DeleteFunc(x.blocks, func(b block) bool { return b.none() })
	x.empty = 0
	if cap(x.blocks) > 4*len(x.blocks) {
		x.blocks = slices.Clone(x.blocks)
	}
}

// each calls f with the ids above after of jobs in the given state, or in any if
// it is UNSPECIFIED, until f returns false. f must not change the index.
func (x *index) each(s pb.JobState, after uint64, f func(id uint64) bool) {
	from := after + 1
	if from == 0 {
		return
	}
	for i := x.find(from / 64); i < len(x.blocks); i++ {
		b := &x.blocks[i]
		var set uint64
		if s == pb.JobState_JOB_STATE_UNSPECIFIED {
			for _, has := range b.has {
				set |= has
			}
		} else {
			set = b.has[s-1]
		}
		if b.base == from/64 {
			set &^= 1<<(from%64) - 1
		}
		for ; set != 0; set &= set - 1 {
			if !f(b.base*64 + uint64(bits.TrailingZeros64(set))) {
				return
			}
		}
	}
}
