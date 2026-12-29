package payload

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func open(t *testing.T, dir string, keep map[uint32]bool) *Store {
	t.Helper()
	s, err := Open(dir, 1000, keep)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func write(t *testing.T, s *Store, payloads ...[]byte) []Ref {
	t.Helper()
	refs, err := s.Append(payloads)
	if err != nil {
		t.Fatal(err)
	}
	return refs
}

func files(t *testing.T, dir string) int {
	t.Helper()
	found, err := filepath.Glob(filepath.Join(dir, "*"))
	if err != nil {
		t.Fatal(err)
	}
	return len(found)
}

func TestReadBack(t *testing.T) {
	dir := t.TempDir()
	s := open(t, dir, nil)
	var all [][]byte
	for i := range 40 {
		all = append(all, bytes.Repeat([]byte{byte(i)}, i*7))
	}
	refs := append(write(t, s, all[:25]...), write(t, s, all[25:]...)...)
	if n := files(t, dir); n < 5 {
		t.Errorf("%d files; none may grow far past 1000 bytes", n)
	}
	if err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	// As a snapshot would, find them again after a restart.
	keep := map[uint32]bool{}
	for _, r := range refs {
		id, _, _ := r.Location()
		keep[id] = true
	}
	again := open(t, dir, keep)
	for i, r := range refs {
		id, offset, length := r.Location()
		for _, r := range []Ref{r, again.Files()[id].At(offset, length)} {
			if got, err := r.Read(); err != nil || !bytes.Equal(got, all[i]) {
				t.Fatalf("payload %d: read %d bytes, %v", i, len(got), err)
			}
		}
	}
	// What was there before is not written to again.
	last, _, _ := refs[len(refs)-1].Location()
	if id, _, _ := write(t, again, []byte("x"))[0].Location(); id <= last {
		t.Errorf("wrote to file %d, which is from before the restart", id)
	}
}

func TestSweepSparesWhatIsNeeded(t *testing.T) {
	dir := t.TempDir()
	s := open(t, dir, nil)
	big := make([]byte, 992) // fills a file
	refs := write(t, s, big, big, big, big)
	refs[0].Release()
	refs[1].Release()
	pinned, _, _ := refs[1].Location()
	if err := s.Sweep(map[uint32]bool{pinned: true}); err != nil {
		t.Fatal(err)
	}
	if n := files(t, dir); n != 3 {
		t.Errorf("%d files left, want 3", n)
	}
	// Whoever was about to read the deleted one still can.
	for i, r := range refs {
		if _, err := r.Read(); err != nil {
			t.Errorf("payload %d: %v", i, err)
		}
	}
	if s.Size() != 3000 {
		t.Errorf("files take up %d bytes, want 3000", s.Size())
	}
}

func TestSparse(t *testing.T) {
	s := open(t, t.TempDir(), nil)
	third := make([]byte, 326) // three fill a file
	refs := write(t, s, third, third, third, third, third, third, third)
	refs[0].Release() // two thirds of the first are still in use
	refs[3].Release()
	refs[4].Release() // a third of the second
	refs[6].Release() // none of the last, which is still being written
	if got := s.Sparse(1 << 20); len(got) != 1 || !got[refs[3].File()] {
		t.Errorf("found %d files, want just the second", len(got))
	}
	if got := s.Sparse(100); len(got) != 0 {
		t.Errorf("found %d files that need more moved than allowed", len(got))
	}
}

func TestDamageIsNoticed(t *testing.T) {
	dir := t.TempDir()
	s := open(t, dir, nil)
	refs := write(t, s, []byte("first"), []byte("second"), []byte("third"))
	id, offset, _ := refs[1].Location()
	f, err := os.OpenFile(filepath.Join(dir, fmt.Sprintf("%010d%s", id, suffix)), os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.WriteAt([]byte("S"), int64(offset)+headerSize); err != nil {
		t.Fatal(err)
	}
	for i, r := range refs {
		if _, err := r.Read(); (err != nil) != (i == 1) {
			t.Errorf("payload %d: %v", i, err)
		}
	}
}
