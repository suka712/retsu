package node

import (
	"context"
	"net"
	"testing"
	"time"

	pb "github.com/suka712/retsu/api/retsuv1"
)

func TestFailedLogWriteIsReported(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	n, err := Open(Config{ID: "n1", DataDir: t.TempDir(), RaftAddr: addr, APIAddr: "x",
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
