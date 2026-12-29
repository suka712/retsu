//go:build linux

package chaos

import (
	"math/rand/v2"
	"os"
	"testing"
	"time"

	"github.com/suka712/retsu/internal/fsm"
	"github.com/suka712/retsu/test/powerfs"
)

// TestPowerLoss cuts the power to one, two or all nodes under load. They come back
// with everything that they synced, and only some of what they did not.
func TestPowerLoss(t *testing.T) {
	t.Parallel()
	disks := map[string]*powerfs.Disk{}
	p := startBinary(t, build(t, "../.."), 3, func(id, dir string) {
		if err := os.Mkdir(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		d, err := powerfs.Mount(dir)
		if err != nil {
			t.Skip("cannot mount a file system: ", err)
		}
		t.Cleanup(func() { d.Unmount() })
		disks[id] = d
	}, "-election-timeout", "300ms", "-max-memory", "4M", "-snapshot-every", "64K")
	p.mayStop = true
	p.leader()
	for _, x := range p.procs {
		waitFor(t, x.id+" to run the newest version", func() bool { return x.runsVersion(fsm.Version) })
	}
	w := startWorkload(t, p.addrs, true)
	h := startHistory(t, p.addrs)

	lose := func(r *rand.Rand, xs ...*proc) {
		for _, x := range xs {
			disks[x.id].Cut()
		}
		for _, x := range xs {
			p.kill(x)
		}
		time.Sleep(200*time.Millisecond + time.Duration(r.IntN(800))*time.Millisecond)
		for _, x := range xs {
			if err := disks[x.id].Restore(r); err != nil {
				t.Fatal(err)
			}
			p.start(x)
		}
	}
	nemesis(t, *chaosTime, map[string]func(*rand.Rand){
		"leader loses power": func(r *rand.Rand) { lose(r, p.leader()) },
		"two lose power": func(r *rand.Rand) {
			i := r.Perm(len(p.procs))
			lose(r, p.procs[i[0]], p.procs[i[1]])
		},
		"everyone loses power": func(r *rand.Rand) { lose(r, p.procs...) },
	})
	h.finish()
	w.finish()
	p.checkTotals()
}
