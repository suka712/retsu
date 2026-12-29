//go:build linux

package powerfs

import (
	"bytes"
	"math/rand/v2"
	"os"
	"path/filepath"
	"testing"
)

func mounted(t *testing.T) (*Disk, string) {
	t.Helper()
	dir := t.TempDir()
	d, err := Mount(dir)
	if err != nil {
		t.Skip("cannot mount: ", err)
	}
	t.Cleanup(func() { d.Unmount() })
	return d, dir
}

func must(t *testing.T, errs ...error) {
	t.Helper()
	for _, err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
}

func syncDir(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}

// TestPowerCut does everything that a file can go through, and cuts the power many
// times. What was synced must be there each time. What was not must be there some of
// the time, or this would test nothing.
func TestPowerCut(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewPCG(1, 1))
	seen := map[string]int{}
	const rounds = 60
	for range rounds {
		d, dir := mounted(t)
		path := func(name string) string { return filepath.Join(dir, name) }
		write := func(name, s string, sync bool) {
			t.Helper()
			f, err := os.OpenFile(path(name), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
			must(t, err)
			_, err = f.WriteString(s)
			must(t, err)
			if sync {
				must(t, f.Sync())
			}
			must(t, f.Close())
		}
		page := string(bytes.Repeat([]byte("x"), pageSize))
		write("kept", "synced ", true)
		must(t, os.Mkdir(path("dir.tmp"), 0o700))
		write("dir.tmp/file", "in a directory", true)
		must(t, syncDir(path("dir.tmp")), os.Rename(path("dir.tmp"), path("dir")))
		write("replaced", "old", true)
		must(t, syncDir(dir))
		// Syncing a file does not save its name.
		write("dir/unsynced name", "x", true)
		// From here on not all of it has to last.
		write("kept", "appended", false)
		write("large", page+page+page, false)
		write("new", "new", true)
		write("replacement", "newer", true)
		must(t, os.Rename(path("replacement"), path("replaced")))
		must(t, os.Remove(path("dir/file")))

		d.Cut()
		if err := os.WriteFile(path("late"), nil, 0o600); err == nil {
			t.Fatal("made a file without power")
		}
		must(t, d.Restore(r))

		read := func(name string) string {
			b, err := os.ReadFile(path(name))
			if err != nil && !os.IsNotExist(err) {
				t.Fatal(err)
			}
			return string(b)
		}
		if s := read("kept"); s[:min(len(s), 7)] != "synced " {
			t.Fatalf("a synced file has %q", s)
		} else if s == "synced appended" {
			seen["append"]++
		}
		if s := read("large"); len(s) > 0 && s != page+page+page {
			seen["torn write"]++
		}
		if s := read("replaced"); s == "newer" {
			seen["rename"]++
		} else if s != "old" {
			t.Fatalf("a file replaced by renaming has %q", s)
		}
		if read("new") == "new" {
			seen["create"]++
		}
		if _, err := os.Stat(path("dir")); err != nil {
			t.Fatal(err)
		}
		if read("dir/unsynced name") == "" {
			seen["name"]++
		}
		if s := read("dir/file"); s == "" {
			seen["remove"]++
		} else if s != "in a directory" {
			t.Fatalf("a file in a renamed directory has %q", s)
		}
		must(t, d.Unmount())
	}
	for _, what := range []string{"append", "torn write", "rename", "create", "remove", "name"} {
		if n := seen[what]; n == 0 || n == rounds {
			t.Errorf("%s: %d of %d times", what, n, rounds)
		}
	}
	t.Log(seen)
}
