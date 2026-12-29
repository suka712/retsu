package chaos

import (
	"bufio"
	"fmt"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/suka712/retsu/internal/fsm"
	"github.com/suka712/retsu/test/ports"
)

type proc struct {
	id, http string
	bin      string
	args     []string
	cmd      *exec.Cmd
}

func (x *proc) runsVersion(v uint32) bool {
	return slices.Contains(x.metrics(), fmt.Sprint("retsu_cluster_version ", v))
}

// processes runs real server processes, so they can be killed outright. They
// talk to each other over mutual TLS.
type processes struct {
	t     *testing.T
	log   *os.File
	procs []*proc
	addrs []string

	mayStop bool // because its disk fails
}

func startProcesses(t *testing.T, size int, flags ...string) *processes {
	return startBinary(t, build(t, "../.."), size, nil, flags...)
}

// build compiles the server from the repository at dir.
func build(t *testing.T, dir string) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "retsu")
	cmd := exec.Command("go", "build", "-o", bin, "./cmd/retsu")
	cmd.Dir = dir
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	return bin
}

// startBinary starts nodes n1, n2 and so on. If prepare is given, it is called with the
// data directory of each before that.
func startBinary(t *testing.T, bin string, size int, prepare func(id, dir string), flags ...string) *processes {
	dir := t.TempDir()
	p := &processes{t: t}
	var err error
	if p.log, err = os.Create(filepath.Join(dir, "log")); err != nil {
		t.Fatal(err)
	}
	// Reserve ports together, so none is handed out twice.
	var ls []net.Listener
	port := func() string {
		l := ports.Listen(t)
		ls = append(ls, l)
		return l.Addr().String()
	}
	certs := filepath.Join(dir, "certs")
	issue := []string{"certs", "-dir", certs}
	for i := range size {
		issue = append(issue, fmt.Sprintf("n%d=127.0.0.1", i+1))
	}
	if out, err := exec.Command(bin, issue...).CombinedOutput(); err != nil {
		t.Fatalf("certs: %v\n%s", err, out)
	}
	var peers []string
	for i := range size {
		id, raft, api, web := fmt.Sprint("n", i+1), port(), port(), port()
		if prepare != nil {
			prepare(id, filepath.Join(dir, id))
		}
		peers = append(peers, "-peer", id+"="+raft+"/"+api)
		p.addrs = append(p.addrs, api)
		p.procs = append(p.procs, &proc{id: id, http: web, bin: bin, args: append([]string{
			"server", "-id", id, "-data", filepath.Join(dir, id), "-raft", raft, "-api", api, "-http", web,
			"-raft-ca", filepath.Join(certs, "ca.crt"), "-raft-cert", filepath.Join(certs, id+".crt"), "-raft-key", filepath.Join(certs, id+".key"),
		}, flags...)})
	}
	for _, l := range ls {
		l.Close()
	}
	t.Cleanup(func() {
		for _, x := range p.procs {
			p.kill(x)
		}
		if t.Failed() {
			if b, err := os.ReadFile(p.log.Name()); err == nil {
				t.Logf("server log tail:\n%s", b[max(0, len(b)-4000):])
			}
		}
	})
	for _, x := range p.procs {
		x.args = append(x.args, peers...)
		p.start(x)
	}
	return p
}

func (p *processes) start(x *proc) {
	x.cmd = exec.Command(x.bin, x.args...)
	x.cmd.Stdout, x.cmd.Stderr = p.log, p.log
	if err := x.cmd.Start(); err != nil {
		p.t.Fatal(err)
	}
}

func (p *processes) kill(x *proc) {
	if x.cmd != nil {
		x.cmd.Process.Kill()
		x.cmd.Wait()
		if s := x.cmd.ProcessState; s.Exited() && !p.mayStop {
			p.t.Errorf("%s stopped by itself: %v", x.id, s)
		}
		x.cmd = nil
	}
}

func (x *proc) metrics() []string {
	c := http.Client{Timeout: 500 * time.Millisecond}
	res, err := c.Get("http://" + x.http + "/metrics")
	if err != nil {
		return nil
	}
	defer res.Body.Close()
	var out []string
	for s := bufio.NewScanner(res.Body); s.Scan(); {
		if strings.HasPrefix(s.Text(), "retsu_") {
			out = append(out, s.Text())
		}
	}
	return out
}

func (p *processes) leader() *proc {
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		for _, x := range p.procs {
			if slices.Contains(x.metrics(), "retsu_raft_leader 1") {
				return x
			}
		}
	}
	p.t.Fatal("no leader")
	return nil
}

// checkTotals waits for every node to report the same replicated totals.
func (p *processes) checkTotals() {
	p.t.Helper()
	totals := func(x *proc) string {
		var out []string
		for _, line := range x.metrics() {
			if strings.HasPrefix(line, "retsu_queue_") {
				out = append(out, line)
			}
		}
		return strings.Join(out, "\n")
	}
	for range 100 {
		a := totals(p.procs[0])
		if a != "" && !slices.ContainsFunc(p.procs[1:], func(x *proc) bool { return totals(x) != a }) {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	all := map[string][]string{}
	for _, x := range p.procs {
		for line := range strings.Lines(totals(x) + "\n") {
			all[strings.TrimSpace(line)] = append(all[strings.TrimSpace(line)], x.id)
		}
	}
	for line, ids := range all {
		if len(ids) < len(p.procs) {
			p.t.Errorf("only %v report %q", ids, line)
		}
	}
	p.t.Error("nodes disagree about queue totals")
}

func TestProcessFaults(t *testing.T) {
	t.Parallel()
	// Little memory and many snapshots, so that payloads go through files too. Until
	// the cluster version is raised, which faults can put off, all must fit.
	p := startProcesses(t, 3, "-election-timeout", "300ms", "-max-memory", "4M", "-snapshot-every", "64K")
	p.leader()
	for _, x := range p.procs {
		waitFor(t, x.id+" to run the newest version", func() bool { return x.runsVersion(fsm.Version) })
	}
	w := startWorkload(t, p.addrs, true)
	h := startHistory(t, p.addrs)
	hold := func(r *rand.Rand) { time.Sleep(300*time.Millisecond + time.Duration(r.IntN(1500))*time.Millisecond) }

	nemesis(t, *chaosTime, map[string]func(*rand.Rand){
		"kill leader": func(r *rand.Rand) {
			l := p.leader()
			p.kill(l)
			hold(r)
			p.start(l)
		},
		"kill follower": func(r *rand.Rand) {
			l := p.leader()
			x := p.procs[r.IntN(len(p.procs))]
			for x == l {
				x = p.procs[r.IntN(len(p.procs))]
			}
			p.kill(x)
			hold(r)
			p.start(x)
		},
		"kill everyone": func(r *rand.Rand) {
			for _, x := range p.procs {
				x.cmd.Process.Kill()
			}
			for _, x := range p.procs {
				p.kill(x)
			}
			hold(r)
			for _, x := range p.procs {
				p.start(x)
			}
		},
		// Wakes believing it still leads, holding requests from before.
		"freeze leader": func(r *rand.Rand) {
			l := p.leader()
			l.cmd.Process.Signal(syscall.SIGSTOP)
			hold(r)
			time.Sleep(time.Second)
			l.cmd.Process.Signal(syscall.SIGCONT)
		},
	})
	h.finish()
	w.finish()

	p.checkTotals()
}
