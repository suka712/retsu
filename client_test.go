package retsu_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/suka712/retsu"
	pb "github.com/suka712/retsu/api/retsuv1"
	"github.com/suka712/retsu/test/ports"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// failing has no jobs, and is gone 300 ms into each of the first calls.
type failing struct {
	pb.UnimplementedRetsuServer
	calls atomic.Int32
}

func (f *failing) Lease(_ context.Context, r *pb.LeaseRequest) (*pb.LeaseResponse, error) {
	wait := time.Duration(r.WaitMs) * time.Millisecond
	if f.calls.Add(1) <= 3 {
		time.Sleep(min(wait, 300*time.Millisecond))
		return nil, status.Error(codes.Unavailable, "gone")
	}
	time.Sleep(wait)
	return &pb.LeaseResponse{}, nil
}

func TestLeaseWaitsNoLongerThanAsked(t *testing.T) {
	t.Parallel()
	l, f := ports.Listen(t), &failing{}
	s := grpc.NewServer()
	pb.RegisterRetsuServer(s, f)
	go s.Serve(l)
	defer s.Stop()
	c, err := retsu.Dial([]string{l.Addr().String()})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	start := time.Now()
	jobs, err := c.Lease(t.Context(), "q", "w", 1, time.Minute, 1500*time.Millisecond)
	if took := time.Since(start); err != nil || len(jobs) > 0 || took < 1500*time.Millisecond || took > 2*time.Second {
		t.Errorf("%d jobs and %v after %v", len(jobs), err, took)
	}
	if n := f.calls.Load(); n != 4 {
		t.Errorf("asked %d times", n)
	}
}
