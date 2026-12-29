package fsm

import (
	"bytes"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"path/filepath"
	"testing"

	"github.com/hashicorp/raft"
	pb "github.com/suka712/retsu/api/retsuv1"
	"github.com/suka712/retsu/internal/payload"
	"google.golang.org/protobuf/proto"
)

// diskNode is a state machine with its payloads on disk and its last snapshot in a
// file, as a node has them.
type diskNode struct {
	*FSM
	t      testing.TB
	dir    string
	memory int64
}

func newDiskNode(t testing.TB, memory int64) *diskNode {
	n := &diskNode{t: t, dir: t.TempDir(), memory: memory}
	n.open()
	return n
}

func (n *diskNode) path() string { return filepath.Join(n.dir, "snapshot") }

func (n *diskNode) kept() (map[uint32]bool, error) {
	keep := map[uint32]bool{}
	if _, err := os.Stat(n.path()); err != nil {
		return keep, nil
	}
	foot, err := ReadFooter(n.path())
	for _, id := range foot.GetFiles() {
		keep[id] = true
	}
	return keep, err
}

func (n *diskNode) open() {
	keep, err := n.kept()
	if err != nil {
		n.t.Fatal(err)
	}
	store, err := payload.Open(filepath.Join(n.dir, "payloads"), 20_000, keep)
	if err != nil {
		n.t.Fatal(err)
	}
	n.t.Cleanup(func() { store.Close() })
	n.FSM = New(nil)
	n.Disk = &Disk{Store: store, Memory: n.memory, Kept: n.kept, Fail: func(err error) { n.t.Error(err) }}
}

type fileSink struct{ *os.File }

func (s fileSink) ID() string    { return s.Name() }
func (s fileSink) Cancel() error { return s.Close() }
func (s fileSink) Close() error {
	s.File.Close()
	return os.Rename(s.Name(), s.Name()[:len(s.Name())-len(".tmp")])
}

// save writes a snapshot, running between after every few jobs.
func (n *diskNode) save(between func()) {
	n.t.Helper()
	s, err := n.Snapshot()
	if err != nil {
		n.t.Fatal(err)
	}
	defer s.Release()
	if c, ok := s.(*capture); ok {
		c.size, c.between = 3, between
	}
	f, err := os.Create(n.path() + ".tmp")
	if err != nil {
		n.t.Fatal(err)
	}
	if err := s.Persist(fileSink{f}); err != nil {
		n.t.Fatal(err)
	}
}

// saved opens the last snapshot, and says how long it is for another node.
func (n *diskNode) saved() (io.ReadCloser, int64) {
	n.t.Helper()
	foot, err := ReadFooter(n.path())
	if err != nil {
		n.t.Fatal(err)
	}
	f, err := os.Open(n.path())
	if err != nil {
		n.t.Fatal(err)
	}
	if foot == nil {
		info, _ := f.Stat()
		return f, info.Size()
	}
	return StoredSnapshot(f, n.Disk.Files()), foot.FullSize
}

// restart loses everything but the disk, as a crash does.
func (n *diskNode) restart() {
	n.t.Helper()
	n.open()
	rc, _ := n.saved()
	if err := n.Restore(rc); err != nil {
		n.t.Fatal(err)
	}
}

// checkUse compares what the store believes to be in use with what is.
func (n *diskNode) checkUse() {
	n.t.Helper()
	use, held := map[*payload.File]int64{}, int64(0)
	for _, j := range n.jobs {
		if !j.ref.IsZero() {
			use[j.ref.File()] += int64(j.ref.Len())
		}
		if j.payload != nil && j.length() > smallPayload {
			held += int64(len(j.payload))
		}
	}
	for id, f := range n.Disk.Files() {
		if f.Live() != use[f] {
			n.t.Fatalf("file %d has %d bytes in use, not %d", id, use[f], f.Live())
		}
	}
	if n.held != held {
		n.t.Fatalf("%d bytes held in memory, not %d", held, n.held)
	}
	if n.version >= SpillVersion && held > n.memory {
		n.t.Fatalf("%d bytes held in memory, over the limit of %d", held, n.memory)
	}
}

// TestSnapshotWhileChanging drives random commands into two replicas. One keeps
// everything in memory and never restarts. The other has little memory, writes its
// snapshots while commands go on, and time and again starts over from the last one
// and the commands since, or hands it to a new node. They must stay equal.
func TestSnapshotWhileChanging(t *testing.T) {
	for seed := range uint64(24) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			r := rand.New(rand.NewPCG(seed, 2))
			a, b := New(nil), newDiskNode(t, 5000)
			raise := &pb.Command{NowMs: 1, Ops: []*pb.Op{{Op: &pb.Op_SetVersion{SetVersion: Version}}}}
			a.ApplyCommand(raise)
			b.ApplyCommand(raise)
			b.save(nil)
			want, _ := a.Hash()

			var since []*pb.Command // after the last snapshot
			now := int64(1_000_000)
			var held []*pb.LeasedJob
			apply := func() {
				now += r.Int64N(400)
				if r.IntN(500) == 0 {
					now += SessionTTLMs / 2
				}
				cmd := &pb.Command{NowMs: now - r.Int64N(50)}
				for range 1 + r.IntN(4) {
					op := randomOp(r, now, &held)
					for _, j := range op.GetEnqueue().GetJobs() {
						j.Payload = bytes.Repeat(j.Payload, r.IntN(400))
					}
					cmd.Ops = append(cmd.Ops, op)
				}
				ra, rb := a.ApplyCommand(cmd), b.ApplyCommand(proto.Clone(cmd).(*pb.Command))
				since = append(since, cmd)
				for i := range ra {
					if err := b.Load(rb[i]); err != nil {
						t.Fatal(err)
					}
					if ra[i].Err != rb[i].Err || (ra[i].Msg != nil && !proto.Equal(ra[i].Msg, rb[i].Msg)) {
						t.Fatalf("results differ: %v vs %v", ra[i], rb[i])
					}
					if l, ok := ra[i].Msg.(*pb.LeaseResponse); ok {
						held = append(held, l.Jobs...)
					}
				}
			}
			for step := range 1500 {
				apply()
				switch r.IntN(60) {
				case 0, 1:
					want, _ = a.Hash()
					since = nil
					b.save(func() {
						for range r.IntN(3) {
							apply()
						}
					})
				case 2: // a crash
					b.restart()
					if got, _ := b.Hash(); got != want {
						t.Fatalf("step %d: snapshot is not what the state was", step)
					}
					for _, cmd := range since {
						b.ApplyCommand(proto.Clone(cmd).(*pb.Command))
					}
				case 3: // sent to a new node
					rc, size := b.saved()
					sent, err := io.ReadAll(rc)
					if err != nil || int64(len(sent)) != size {
						t.Fatalf("step %d: sent %d bytes and announced %d, %v", step, len(sent), size, err)
					}
					fresh := newDiskNode(t, 5000)
					if err := fresh.Restore(io.NopCloser(bytes.NewReader(sent))); err != nil {
						t.Fatal(err)
					}
					if got, _ := fresh.Hash(); got != want {
						t.Fatalf("step %d: snapshot sent is not what the state was", step)
					}
					fresh.checkUse()
				}
				if step%20 == 0 {
					check(t, a)
					check(t, b.FSM)
					b.checkUse()
					ha, _ := a.Hash()
					if hb, _ := b.Hash(); ha != hb {
						t.Fatalf("step %d: replicas diverged", step)
					}
				}
			}
			if n := b.Disk.Size(); n == 0 {
				t.Error("nothing was ever written to disk")
			}
		})
	}
}

// A snapshot from another node replaces the state, even halfway through writing one.
func TestRestoreEndsCapture(t *testing.T) {
	n := newDiskNode(t, 1000)
	n.ApplyCommand(&pb.Command{NowMs: 1, Ops: []*pb.Op{{Op: &pb.Op_SetVersion{SetVersion: Version}}}})
	add := func() {
		n.ApplyCommand(&pb.Command{NowMs: 1, Ops: []*pb.Op{{Op: &pb.Op_Enqueue{Enqueue: &pb.EnqueueRequest{
			Jobs: []*pb.NewJob{{Queue: "q", Payload: make([]byte, 300)}}}}}}})
	}
	for range 20 {
		add()
	}
	n.save(nil)
	want, _ := n.Hash()
	add()

	s, _ := n.Snapshot()
	s.(*capture).size = 3
	s.(*capture).between = func() {
		if n.capture != nil {
			rc, _ := n.saved()
			if err := n.Restore(rc); err != nil {
				t.Error(err)
			}
		}
	}
	if err := s.Persist(&raft.DiscardSnapshotSink{}); err != errReplaced {
		t.Errorf("carried on with a state that is gone: %v", err)
	}
	s.Release()
	if got, _ := n.Hash(); got != want {
		t.Error("not the state that was restored")
	}
	n.checkUse()
}
