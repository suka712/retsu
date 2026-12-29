package fsm

import (
	"bytes"
	"fmt"
	"io"
	"testing"
	"time"

	pb "github.com/suka712/retsu/api/retsuv1"
)

// BenchmarkSnapshot reports how long a large backlog blocks the apply loop
// (pause) and how long writing and restoring it take in the background.
func BenchmarkSnapshot(b *testing.B) {
	for _, n := range []int{100_000, 1_000_000} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			f := New(nil)
			for range n / 1000 {
				r := &pb.EnqueueRequest{}
				for range 1000 {
					r.Jobs = append(r.Jobs, &pb.NewJob{Queue: "q", Kind: "k", Payload: make([]byte, 128)})
				}
				f.ApplyCommand(&pb.Command{NowMs: 1, Ops: []*pb.Op{{Op: &pb.Op_Enqueue{Enqueue: r}}}})
			}
			var pause, write, restore time.Duration
			var size int
			for b.Loop() {
				t := time.Now()
				s, _ := f.Snapshot()
				pause += time.Since(t)
				t = time.Now()
				var buf bytes.Buffer
				if err := s.(*snapshot).write(&buf); err != nil {
					b.Fatal(err)
				}
				write += time.Since(t)
				size = buf.Len()
				t = time.Now()
				if err := New(nil).Restore(io.NopCloser(&buf)); err != nil {
					b.Fatal(err)
				}
				restore += time.Since(t)
			}
			ms := func(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 / float64(b.N) }
			b.ReportMetric(0, "ns/op")
			b.ReportMetric(ms(pause), "pause-ms")
			b.ReportMetric(ms(write), "write-ms")
			b.ReportMetric(ms(restore), "restore-ms")
			b.ReportMetric(float64(size)/float64(n), "bytes/job")
		})
	}
}

// BenchmarkCycle is one enqueue, lease and ack, with a backlog of a million
// scheduled jobs to keep the timer heap honest.
func BenchmarkCycle(b *testing.B) {
	f := New(nil)
	for range 1000 {
		r := &pb.EnqueueRequest{}
		for range 1000 {
			r.Jobs = append(r.Jobs, &pb.NewJob{Queue: "later", DelayMs: 1e9})
		}
		f.ApplyCommand(&pb.Command{NowMs: 1, Ops: []*pb.Op{{Op: &pb.Op_Enqueue{Enqueue: r}}}})
	}
	enqueue := &pb.Op{Op: &pb.Op_Enqueue{Enqueue: &pb.EnqueueRequest{Jobs: []*pb.NewJob{{Queue: "q"}}}}}
	lease := &pb.Op{Op: &pb.Op_Lease{Lease: &pb.LeaseRequest{Queue: "q", MaxJobs: 1, LeaseMs: 1000}}}
	b.ReportAllocs()
	for b.Loop() {
		res := f.ApplyCommand(&pb.Command{NowMs: 1, Ops: []*pb.Op{enqueue, lease}})
		j := res[1].Msg.(*pb.LeaseResponse).Jobs[0]
		f.ApplyCommand(&pb.Command{NowMs: 1, Ops: []*pb.Op{{Op: &pb.Op_Settle{Settle: &pb.SettleRequest{
			Settlements: []*pb.Settlement{{Id: j.Id, Token: j.Token, Action: pb.Settlement_ACTION_ACK}}}}}}})
	}
}

// BenchmarkAdmin times the calls people make by hand, which must not hold up a
// busy cluster, with a million ready jobs in the queue and none dead.
func BenchmarkAdmin(b *testing.B) {
	f := New(nil)
	for range 1000 {
		r := &pb.EnqueueRequest{}
		for range 1000 {
			r.Jobs = append(r.Jobs, &pb.NewJob{Queue: "q", Kind: "k"})
		}
		f.ApplyCommand(&pb.Command{NowMs: 1, Ops: []*pb.Op{{Op: &pb.Op_Enqueue{Enqueue: r}}}})
	}
	b.Run("requeue dead", func(b *testing.B) {
		op := &pb.Op{Op: &pb.Op_RequeueDead{RequeueDead: &pb.DeadRequest{Queue: "q"}}}
		for b.Loop() {
			f.ApplyCommand(&pb.Command{NowMs: 1, Ops: []*pb.Op{op}})
		}
	})
	for name, r := range map[string]*pb.ListJobsRequest{
		"list first":  {Queue: "q", Limit: 10},
		"list middle": {Queue: "q", Limit: 10, AfterId: 500_000},
		"list dead":   {Queue: "q", Limit: 10, State: pb.JobState_JOB_STATE_DEAD},
	} {
		b.Run(name, func(b *testing.B) {
			for b.Loop() {
				f.ListJobs(r)
			}
		})
	}
}
