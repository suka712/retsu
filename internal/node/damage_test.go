package node

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/hashicorp/raft"
	pb "github.com/suka712/retsu/api/retsuv1"
)

// TestDamageIsNoticed changes a byte of what a node has on disk. It must not start, or
// must stop once it comes across the damage, instead of going on with less or other
// jobs than it has confirmed.
func TestDamageIsNoticed(t *testing.T) {
	const jobs = 500
	payload := func(i int) []byte { return fmt.Appendf(nil, "payload %04d%80s", i, "") }
	flip := func(t *testing.T, pattern string, change func(b []byte)) {
		t.Helper()
		files, err := filepath.Glob(pattern)
		if err != nil || len(files) == 0 {
			t.Fatalf("no %s, %v", pattern, err)
		}
		for _, f := range files {
			b, err := os.ReadFile(f)
			if err != nil {
				t.Fatal(err)
			}
			change(b)
			if err := os.WriteFile(f, b, 0o600); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, c := range []struct {
		name     string
		snapshot bool
		change   func(t *testing.T, dir string)
	}{
		{"nothing", false, func(*testing.T, string) {}},
		{"nothing after a snapshot", true, func(*testing.T, string) {}},
		{"entry", false, func(t *testing.T, dir string) {
			flip(t, dir+"/wal/*.wal", func(b []byte) { b[bytes.Index(b, payload(200))] ^= 1 })
		}},
		{"last entry", false, func(t *testing.T, dir string) {
			flip(t, dir+"/wal/*.wal", func(b []byte) { b[bytes.Index(b, payload(jobs-1))] ^= 1 })
		}},
		{"frame", false, func(t *testing.T, dir string) {
			flip(t, dir+"/wal/*.wal", func(b []byte) {
				at := bytes.Index(b, payload(200)) &^ 7
				for !bytes.Equal(b[at:at+4], []byte{3, 0, 0, 0}) { // that of a commit
					at -= 8
				}
				b[at] = 77
			})
		}},
		{"end of the log", false, func(t *testing.T, dir string) {
			flip(t, dir+"/wal/*.wal", func(b []byte) { clear(b[bytes.Index(b, payload(300))&^7-80:]) })
		}},
		{"snapshot", true, func(t *testing.T, dir string) {
			flip(t, dir+"/snapshots/*/state.bin", func(b []byte) { b[len(b)/2] ^= 1 })
		}},
		{"what describes the snapshot", true, func(t *testing.T, dir string) {
			flip(t, dir+"/snapshots/*/meta.json", func(b []byte) { b[0] ^= 1 })
		}},
		{"term", false, func(t *testing.T, dir string) {
			flip(t, dir+"/wal/wal-meta.db", func(b []byte) { copy(b[bytes.LastIndex(b, []byte(keyTerm)):], "Cuzzent") })
		}},
		{"vote", false, func(t *testing.T, dir string) {
			flip(t, dir+"/wal/wal-meta.db", func(b []byte) { copy(b[bytes.LastIndex(b, []byte(keyCandidate)):], "Lazt") })
		}},
		{"payload", true, func(t *testing.T, dir string) {
			flip(t, dir+"/payloads/*", func(b []byte) { b[bytes.Index(b, payload(200))] ^= 1 })
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			n := openOne(t, func(cfg *Config) { cfg.TrailingLogs = 1 })
			for i := range jobs {
				n.put(t, enqueueOp(&pb.NewJob{Queue: "q", Payload: payload(i)}))
			}
			if c.snapshot {
				if err := n.raft.Snapshot().Error(); err != nil {
					t.Fatal(err)
				}
				n.put(t, enqueueOp(&pb.NewJob{Queue: "q", Payload: payload(jobs)}))
			}
			cfg := n.cfg
			n.Kill()
			c.change(t, cfg.DataDir)

			n, err := open(cfg)
			if err == nil {
				defer n.Kill()
				eventually(t, "a leader or a failure", func() bool {
					return n.IsLeader() && n.ReadBarrier(t.Context()) == nil || len(n.failed) > 0
				})
				got := 0
				for len(n.failed) == 0 {
					res, err := n.Lease(t.Context(), &pb.LeaseRequest{Queue: "q", Worker: "w", MaxJobs: 100, LeaseMs: 60_000})
					if err != nil || len(res.Jobs) == 0 {
						break
					}
					got += len(res.Jobs)
				}
				select {
				case err = <-n.Failed():
				default:
					if got < jobs {
						t.Fatalf("the node went on with %d of %d jobs", got, jobs)
					}
				}
			}
			if damaged := len(c.name) < 7 || c.name[:7] != "nothing"; damaged != (err != nil) {
				t.Fatalf("got %v", err)
			}
			if err != nil {
				t.Log(err)
			}
		})
	}
}

// TestLogMayShrink takes entries back as Raft does. That must not look like damage.
func TestLogMayShrink(t *testing.T) {
	dir := t.TempDir()
	var s *logStore
	open := func() {
		t.Helper()
		var err error
		if s, err = openLog(dir, 1<<20, hclog.NewNullLogger()); err != nil {
			t.Fatal(err)
		}
		s.fail, s.stored = func(err error) { t.Error(err) }, func(time.Duration) {}
	}
	store := func(from, to uint64) {
		t.Helper()
		var ls []*raft.Log
		for i := from; i <= to; i++ {
			ls = append(ls, &raft.Log{Index: i, Term: 1, Data: []byte("data")})
		}
		if err := s.StoreLogs(ls); err != nil {
			t.Fatal(err)
		}
	}
	reopen := func(end uint64, damaged bool) {
		t.Helper()
		s.Close()
		open()
		if last, _ := s.LastIndex(); last != end && !damaged || s.witness.last != end {
			t.Fatalf("the log ends at %d and the witness says %d, want %d", last, s.witness.last, end)
		}
		if err := s.verify(0); errors.As(err, new(damagedError)) != damaged {
			t.Fatal(err)
		}
	}
	open()
	defer func() { s.Close() }()
	store(1, 10)
	reopen(10, false)
	if err := s.DeleteRange(6, 10); err != nil {
		t.Fatal(err)
	}
	reopen(5, false)
	store(6, 8)
	reopen(8, false)
	if err := s.DeleteRange(1, 8); err != nil {
		t.Fatal(err)
	}
	reopen(0, false)
	store(1, 3)
	// Behind the witness's back, on the other hand, it does.
	if err := s.WAL.DeleteRange(3, 3); err != nil {
		t.Fatal(err)
	}
	reopen(3, true)
}
