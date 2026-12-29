//go:build linux

package node

import (
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/hashicorp/raft"
	"github.com/suka712/retsu/test/powerfs"
)

// TestLogSurvivesPowerLoss does what Raft does to a log and cuts the power at any
// point. Everything confirmed must be there afterwards, what was under way may or may
// not be, and none of it may be taken for damage.
//
// The log is in a process of its own. It maps a file into memory, and the one that
// serves the file system must never wait for itself.
func TestLogSurvivesPowerLoss(t *testing.T) {
	if dir := os.Getenv("RETSU_TEST_LOG"); dir != "" {
		var h history
		if err := json.NewDecoder(os.Stdin).Decode(&h); err != nil {
			t.Fatal(err)
		}
		if err := h.live(dir); errors.As(err, new(wrongError)) || errors.As(err, new(damagedError)) {
			t.Fatal(err)
		} else {
			h.End = err.Error()
		}
		if err := json.NewEncoder(os.Stderr).Encode(h); err != nil {
			t.Fatal(err)
		}
		return
	}
	t.Parallel()
	for i := range 8 {
		t.Run("", func(t *testing.T) {
			t.Parallel()
			seed := uint64(time.Now().UnixNano()) + uint64(i)
			t.Logf("seed %d", seed)
			r := rand.New(rand.NewPCG(seed, 0))
			dir := t.TempDir()
			d, err := powerfs.Mount(dir)
			if err != nil {
				t.Skip("cannot mount a file system: ", err)
			}
			t.Cleanup(func() { d.Unmount() })
			h := history{First: 1}
			for range 25 {
				d.CutAfter(r.IntN(300))
				h.Seed = r.Uint64()
				in, err := json.Marshal(h)
				if err != nil {
					t.Fatal(err)
				}
				var out, state strings.Builder
				cmd := exec.Command(os.Args[0], "-test.run=^TestLogSurvivesPowerLoss$", "-test.timeout=20s")
				cmd.Env = append(os.Environ(), "RETSU_TEST_LOG="+dir)
				cmd.Stdin, cmd.Stdout, cmd.Stderr = strings.NewReader(string(in)), &out, &state
				if err := cmd.Run(); err != nil {
					t.Fatalf("%v after %+v\n%s%s", err, h.Underway, &out, &state)
				}
				h = history{}
				if err := json.Unmarshal([]byte(state.String()), &h); err != nil {
					t.Fatal(err)
				}
				if !d.Off() {
					t.Fatalf("failed without a power cut: %s", h.End)
				}
				if err := d.Restore(r); err != nil {
					t.Fatal(err)
				}
			}
			if h.Writes < 100 {
				t.Errorf("only %d entries written", h.Writes)
			}
		})
	}
}

// history is what a log has been told to hold.
type history struct {
	Seed        uint64
	First, Last uint64            // Last+1 is the next to be written
	Entries     map[uint64]uint64 // which write each is from
	Writes      uint64
	Term        uint64
	Underway    *change // when the power went
	End         string  // the error that ended it
}

// wrongError means that the log is not as it should be.
type wrongError struct{ error }

// change says what entries there are after it. Of an append it may be only some.
type change struct{ First, LastFrom, LastTo, Term uint64 }

func content(write uint64) []byte {
	return fmt.Append(nil, write, strings.Repeat(" data", int(write*7919%400)))
}

// live uses the log until something fails.
func (h *history) live(dir string) error {
	s, err := openLog(dir, 8<<10, hclog.NewNullLogger())
	if err != nil {
		return err
	}
	s.fail, s.stored = func(error) {}, func(time.Duration) {}
	if err := h.check(s); err != nil {
		return err
	}
	for r := rand.New(rand.NewPCG(h.Seed, 0)); ; {
		to := change{h.First, h.Last, h.Last, h.Term}
		var do func() error
		switch n := r.IntN(20); {
		case n < 14:
			var ls []*raft.Log
			for range 1 + r.IntN(5) {
				h.Writes++
				to.LastTo++
				h.Entries[to.LastTo] = h.Writes
				ls = append(ls, &raft.Log{Index: to.LastTo, Term: h.Term, Data: content(h.Writes)})
			}
			do = func() error { return s.StoreLogs(ls) }
		case n >= 18:
			to.Term++
			do = func() error { return s.SetUint64([]byte(keyTerm), to.Term) }
		case h.First > h.Last:
			continue
		case n < 16: // a new leader has other entries
			from := h.First + r.Uint64N(h.Last-h.First+1)
			to.LastFrom, to.LastTo = from-1, from-1
			do = func() error { return s.DeleteRange(from, h.Last) }
		default: // a snapshot has them
			last := h.First + r.Uint64N(h.Last-h.First+1)
			to.First = last + 1
			do = func() error { return s.DeleteRange(h.First, last) }
		}
		h.Underway = &to
		if err := do(); err != nil {
			return err
		}
		h.First, h.Last, h.Term, h.Underway = to.First, to.LastTo, to.Term, nil
	}
}

// check compares the log with what it should be, and goes on from what it is.
func (h *history) check(s *logStore) error {
	first, err1 := s.FirstIndex()
	last, err2 := s.LastIndex()
	term, err3 := s.GetUint64([]byte(keyTerm))
	if err := errors.Join(err1, err2, err3); err != nil {
		return err
	}
	fits := func(c change) bool {
		if term != c.Term {
			return false
		}
		if last == 0 {
			return c.First > c.LastFrom
		}
		return first == c.First && c.LastFrom <= last && last <= c.LastTo
	}
	if before := (change{h.First, h.Last, h.Last, h.Term}); !fits(before) {
		if h.Underway == nil || !fits(*h.Underway) {
			return wrongError{fmt.Errorf("the log has entries %d to %d and term %d, want %+v or %+v", first, last, term, before, h.Underway)}
		}
		h.First, h.Last = h.Underway.First, h.Underway.LastFrom
	}
	if h.Term = term; last > 0 {
		h.First, h.Last = first, last
	}
	h.Underway = nil
	if err := s.verify(h.First - 1); err != nil {
		return err
	}
	if h.Entries == nil {
		h.Entries = map[uint64]uint64{}
	}
	for i := h.First; i <= h.Last; i++ {
		var l raft.Log
		if err := s.GetLog(i, &l); err != nil {
			return err
		}
		if string(l.Data) != string(content(h.Entries[i])) {
			return wrongError{fmt.Errorf("entry %d is not what was last written there", i)}
		}
	}
	for i := range h.Entries {
		if i < h.First || i > h.Last {
			delete(h.Entries, i)
		}
	}
	return nil
}
