package node

import (
	"context"
	"testing"
	"time"

	pb "github.com/suka712/retsu/api/retsuv1"
	"github.com/suka712/retsu/test/ports"
)

func TestFailedLogWriteIsReported(t *testing.T) {
	addr := ports.Addr(t)
	n, err := open(Config{ID: "n1", DataDir: t.TempDir(), RaftAddr: addr, APIAddr: "x",
		Peers: []Peer{{"n1", addr, "x"}}, ElectionTimeout: 100 * time.Millisecond, SegmentSize: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer n.Kill()
	for !n.IsLeader() {
		time.Sleep(5 * time.Millisecond)
	}
	select {
	case err := <-n.Failed():
		t.Fatal("healthy node failed:", err)
	case <-time.After(50 * time.Millisecond):
	}
	n.wal.Close() // every write fails from here
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := n.Propose(ctx, &pb.Op{Op: &pb.Op_Tick{Tick: &pb.Tick{}}}); err == nil {
		t.Error("accepted an operation it could not store")
	}
	select {
	case <-n.Failed():
	case <-ctx.Done():
		t.Fatal("failure not reported")
	}
}
