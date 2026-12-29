package fsm

import (
	"fmt"
	"os"
	"testing"
	"time"

	pb "github.com/suka712/retsu/api/retsuv1"
)

// BenchmarkSnapshot reports how long a snapshot of a large backlog holds up
// commands at a time (pause), and how long it takes to write and to restore.
// "copied" is the kind that nodes write until the cluster is upgraded. Give it
// -benchtime 3x or so, and TMPDIR on a real disk.
func BenchmarkSnapshot(b *testing.B) {
	for _, kind := range []string{"copied", "captured"} {
		for _, n := range []int{100_000, 1_000_000} {
			b.Run(fmt.Sprint(kind, "/", n), func(b *testing.B) {
				node := newDiskNode(b, 16<<20)
				f := node.FSM
				if kind == "captured" {
					f.ApplyCommand(&pb.Command{Ops: []*pb.Op{{Op: &pb.Op_SetVersion{SetVersion: Version}}}})
				}
				for range n / 1000 {
					r := &pb.EnqueueRequest{}
					for range 1000 {
						r.Jobs = append(r.Jobs, &pb.NewJob{Queue: "q", Kind: "k", Payload: make([]byte, 128)})
					}
					f.ApplyCommand(&pb.Command{NowMs: 1, Ops: []*pb.Op{{Op: &pb.Op_Enqueue{Enqueue: r}}}})
				}
				var pause, write, restore time.Duration
				var size int64
				for b.Loop() {
					t := time.Now()
					s, _ := f.Snapshot()
					pause = max(pause, time.Since(t))
					stop, stopped := make(chan struct{}), make(chan time.Duration)
					if kind == "captured" {
						// The rest of the pauses are waits for the lock.
						go func() {
							worst := time.Duration(0)
							for {
								select {
								case <-stop:
									stopped <- worst
									return
								default:
								}
								t := time.Now()
								f.mu.Lock()
								worst = max(worst, time.Since(t))
								f.mu.Unlock()
								time.Sleep(50 * time.Microsecond)
							}
						}()
					}
					t = time.Now()
					file, err := os.Create(node.path() + ".tmp")
					if err != nil {
						b.Fatal(err)
					}
					if err := s.Persist(fileSink{file}); err != nil {
						b.Fatal(err)
					}
					write += time.Since(t)
					if kind == "captured" {
						close(stop)
						pause = max(pause, <-stopped)
					}
					s.Release()
					info, err := os.Stat(node.path())
					if err != nil {
						b.Fatal(err)
					}
					size = info.Size()
					t = time.Now()
					fresh := New(nil)
					fresh.Disk = node.Disk
					rc, _ := node.saved()
					if err := fresh.Restore(rc); err != nil {
						b.Fatal(err)
					}
					restore += time.Since(t)
				}
				ms := func(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }
				b.ReportMetric(0, "ns/op")
				b.ReportMetric(ms(pause), "worst-pause-ms")
				b.ReportMetric(ms(write)/float64(b.N), "write-ms")
				b.ReportMetric(ms(restore)/float64(b.N), "restore-ms")
				b.ReportMetric(float64(size)/float64(n), "bytes/job")
			})
		}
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
				f.ListJobs(r, 1<<20)
			}
		})
	}
}
