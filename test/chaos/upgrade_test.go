package chaos

import (
	"context"
	"flag"
	"fmt"
	"math/rand/v2"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/suka712/retsu"
	"github.com/suka712/retsu/internal/fsm"
	"github.com/suka712/retsu/internal/node"
)

// The default is from before nodes told each other their version.
var oldRef = flag.String("chaos.old", "fc83b53", "git revision that TestRollingUpgrade starts from")

// TestRollingUpgrade replaces the nodes of a loaded cluster one by one, from a
// real build of an older revision to this one.
func TestRollingUpgrade(t *testing.T) {
	t.Parallel()
	src := t.TempDir()
	if out, err := exec.Command("sh", "-c", "git -C ../.. archive "+*oldRef+" | tar -xf - -C '"+src+"' cmd internal api go.mod go.sum client.go admin.go worker.go").CombinedOutput(); err != nil {
		t.Skipf("no source for %s: %v\n%s", *oldRef, err, out)
	}
	p := startBinary(t, build(t, src), 3, "-election-timeout", "300ms")
	upgraded := build(t, "../..")
	version := func(x *proc, v uint32) bool {
		return slices.Contains(x.metrics(), fmt.Sprint("retsu_cluster_version ", v))
	}
	p.leader()
	w := startWorkload(t, p.addrs)
	for _, i := range rand.Perm(len(p.procs)) {
		x := p.procs[i]
		time.Sleep(time.Second)
		p.kill(x)
		time.Sleep(200 * time.Millisecond)
		x.bin = upgraded
		p.start(x)
		p.leader()
		for _, y := range p.procs {
			if y.bin != upgraded && slices.ContainsFunc(p.procs, func(z *proc) bool { return version(z, fsm.Version) }) {
				t.Error("cluster version raised with an old node still in it")
			}
		}
	}
	for _, x := range p.procs {
		for deadline := time.Now().Add(20 * time.Second); !version(x, fsm.Version); time.Sleep(50 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("%s never reached version %d", x.id, fsm.Version)
			}
		}
	}
	time.Sleep(time.Second)
	w.finish()
	p.checkTotals()
}

func (c *cluster) version() uint32 {
	c.t.Helper()
	v := c.members[0].node.FSM().Version()
	for _, m := range c.members[1:] {
		if m.node.FSM().Version() != v {
			return 0
		}
	}
	return v
}

func (c *cluster) waitForVersion(want uint32) {
	c.t.Helper()
	for range 200 {
		if c.version() == want {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	c.t.Fatalf("cluster runs at version %d, want %d", c.version(), want)
}

// TestVersionWaitsForEveryNode upgrades a loaded cluster one node at a time.
// The cluster version must not move until the last one is done.
func TestVersionWaitsForEveryNode(t *testing.T) {
	t.Parallel()
	c := startCluster(t, 3, func(_ int, cfg *node.Config) { cfg.MaxVersion = new(uint32(0)) })
	c.leader()
	w := startWorkload(t, c.addrs())
	cl, err := retsu.Dial(c.addrs())
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if _, err := cl.Enqueue(ctx, retsu.Job{Queue: "old"}); err != nil {
		t.Fatal(err)
	}
	for _, m := range c.members {
		time.Sleep(1500 * time.Millisecond) // long enough for the leader to notice
		if err := cl.DeleteQueue(ctx, "old", true); err == nil || !strings.Contains(err.Error(), "version") {
			t.Fatalf("an operation that older nodes do not know gave: %v", err)
		}
		if v := c.version(); v != 0 {
			t.Fatalf("version %d before every node supports it", v)
		}
		c.kill(m)
		m.cfg.MaxVersion = nil
		c.restart(m)
	}
	c.waitForVersion(fsm.Version)
	if err := cl.DeleteQueue(ctx, "old", true); err != nil {
		t.Error("still refused after the upgrade:", err)
	}
	w.finish()
	c.checkConverged()
}

// A node too old for the cluster must be turned away before it is a member.
func TestOldNodeIsNotAdmitted(t *testing.T) {
	t.Parallel()
	c := startCluster(t, 1, nil)
	c.leader()
	c.waitForVersion(fsm.Version)
	old := c.join("old", func(cfg *node.Config) { cfg.MaxVersion = new(uint32(0)) })

	cl, err := retsu.Dial([]string{c.members[0].cfg.APIAddr})
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := cl.AddNode(ctx, "old", old.cfg.RaftAddr, old.cfg.APIAddr); err == nil {
		t.Error("admitted a node that cannot run the cluster's version")
	}
	if err := cl.AddNode(ctx, "new", old.cfg.RaftAddr, old.cfg.APIAddr); err == nil {
		t.Error("admitted a node under another's name")
	}
	if err := cl.AddNode(ctx, "ghost", "127.0.0.1:1", "127.0.0.1:1"); err == nil {
		t.Error("admitted a node that is not there")
	}
	st, err := cl.Cluster(ctx)
	if err != nil || len(st.Nodes) != 1 {
		t.Fatalf("members %v, %v", st, err)
	}
}
