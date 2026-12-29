package fsm

import (
	"bytes"
	"fmt"
	"io"
	"math/rand/v2"
	"testing"

	pb "github.com/suka712/retsu/api/retsuv1"
)

func (h *h) fill(n int, priorities ...uint32) {
	h.Helper()
	for _, p := range priorities {
		jobs := make([]*pb.NewJob, n)
		for i := range jobs {
			jobs[i] = &pb.NewJob{Queue: "q", Priority: p}
		}
		h.enqueue(jobs...)
	}
}

// TestRateLimit leases at random moments. Between any two of them no more jobs may
// be handed out than the time between them and a burst allow, and in the long run
// not noticeably fewer either. A snapshot must not start the count afresh.
func TestRateLimit(t *testing.T) {
	for i, c := range []*pb.QueueConfig{
		{RateJobs: 100},
		{RateJobs: 100, RateBurst: 1},
		{RateJobs: 7, RatePeriodMs: 60_000},
		{RateJobs: 3000, RatePeriodMs: 1000, RateBurst: 500},
	} {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			t.Parallel()
			const jobs = 1000
			h := newH(t)
			h.config(c)
			h.fill(jobs, 0)
			cfg := h.f.queues["q"].cfg
			perMs := float64(cfg.RateJobs) / float64(cfg.RatePeriodMs)
			late := min(0.5/perMs, 20)
			burst := float64(cfg.RateBurst) + late*perMs
			// Asks often enough that no job goes unused.
			step := int64(late + float64(cfg.RateBurst-1)/perMs/4)
			r := rand.New(rand.NewPCG(1, 2))
			type grant struct {
				at     int64
				before int // jobs handed out up to then
			}
			var grants []grant
			start, total := h.now, 0
			for total < jobs {
				h.now += 1 + r.Int64N(step)
				got := len(h.lease(1 + r.Uint32N(600)))
				if got == 0 {
					continue
				}
				grants = append(grants, grant{h.now, total})
				total += got
				for _, g := range grants {
					if most := float64(h.now-g.at)*perMs + burst; float64(total-g.before) > most+1e-6 {
						t.Fatalf("%d jobs in %d ms, over %.2f", total-g.before, h.now-g.at, most)
					}
				}
				if r.IntN(10) == 0 {
					s := dump(t, h.f)
					h.f = New(nil)
					if err := h.f.Restore(io.NopCloser(bytes.NewReader(s))); err != nil {
						t.Fatal(err)
					}
				}
			}
			if want := float64(h.now-start) * perMs; float64(total) < want*0.98-1 {
				t.Errorf("only %d jobs where %.0f were allowed", total, want)
			}
		})
	}
}

func TestRateBurst(t *testing.T) {
	h := newH(t)
	h.config(&pb.QueueConfig{RateJobs: 10, RateBurst: 4})
	h.fill(100, 0)
	want := func(after int64, n int) {
		t.Helper()
		h.now += after
		if got := len(h.lease(50)); got != n {
			t.Fatalf("leased %d jobs after %d ms, want %d", got, after, n)
		}
	}
	want(0, 4)  // a new queue counts as having been quiet
	want(79, 0) // 20 ms early, as those four may have come that much late
	want(1, 1)
	want(250, 2)
	want(50, 1)     // the half that was left over still counts
	want(60_000, 4) // but not more than a burst of them
	h.config(&pb.QueueConfig{})
	want(0, 50)
}

func TestWeights(t *testing.T) {
	const each = 6000
	share := func(h *h, leases int) map[uint32]int {
		got := map[uint32]int{}
		for range leases {
			for _, j := range h.lease(10) {
				got[j.Priority]++
			}
		}
		return got
	}
	h := newH(t)
	h.fill(each, 0, 1, 3, 5, 9)
	h.config(&pb.QueueConfig{Weights: []uint32{1, 2, 0, 0, 0, 5}})
	got := share(h, 800)
	for p, w := range map[uint32]int{0: 1, 1: 2, 3: 0, 5: 5, 9: 0} {
		if want := 1000 * w; got[p] < want*9/10 || got[p] > want*11/10 {
			t.Errorf("priority %d got %d of 8000 jobs, want about %d", p, got[p], want)
		}
	}
	// Once those with a weight are empty, the others have their turn, highest first.
	got = share(h, (3*each-8000)/10)
	if got[3]+got[9] != 0 {
		t.Errorf("priorities 3 and 9 got %d and %d jobs before their turn", got[3], got[9])
	}
	if got = share(h, 1); got[9] != 10 {
		t.Errorf("got %v, want 10 jobs of priority 9", got)
	}

	h = newH(t)
	h.fill(20, 0, 9)
	if got := share(h, 2); got[9] != 20 {
		t.Errorf("without weights the highest priority got %d of 20", got[9])
	}
}
