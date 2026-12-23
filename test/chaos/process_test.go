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
)

type proc struct {
	id, http string
	args     []string
	cmd      *exec.Cmd
}

// processes runs real server processes, so they can be killed outright. They
// talk to each other over mutual TLS.
type processes struct {
	t     *testing.T
	bin   string
	log   *os.File
	procs []*proc
	addrs []string
}

func startProcesses(t *testing.T, size int, flags ...string) *processes {
	dir := t.TempDir()
	p := &processes{t: t, bin: filepath.Join(dir, "retsu")}
	if out, err := exec.Command("go", "build", "-o", p.bin, "../../cmd/retsu").CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	var err error
	if p.log, err = os.Create(filepath.Join(dir, "log")); err != nil {
		t.Fatal(err)
	}
	// Reserve ports together, so none is handed out twice.
	var ls []net.Listener
	port := func() string {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		ls = append(ls, l)
		return l.Addr().String()
	}
	certs := filepath.Join(dir, "certs")
	issue := []string{"certs", "-dir", certs}
	for i := range size {
		issue = append(issue, fmt.Sprintf("n%d=127.0.0.1", i+1))
	}
	if out, err := exec.Command(p.bin, issue...).CombinedOutput(); err != nil {
		t.Fatalf("certs: %v\n%s", err, out)
	}
	var peers []string
	for i := range size {
		id, raft, api, web := fmt.Sprint("n", i+1), port(), port(), port()
		peers = append(peers, "-peer", id+"="+raft+"/"+api)
		p.addrs = append(p.addrs, api)
		p.procs = append(p.procs, &proc{id: id, http: web, args: append([]string{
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
	x.cmd = exec.Command(p.bin, x.args...)
	x.cmd.Stdout, x.cmd.Stderr = p.log, p.log
	if err := x.cmd.Start(); err != nil {
		p.t.Fatal(err)
	}
}

func (p *processes) kill(x *proc) {
	if x.cmd != nil {
		x.cmd.Process.Kill()
		x.cmd.Wait()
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

func TestProcessFaults(t *testing.T) {
	t.Parallel()
	p := startProcesses(t, 3, "-election-timeout", "300ms")
	p.leader()
	w := startWorkload(t, p.addrs)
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
	w.finish()

	// Replicated totals must agree on every node.
	totals := func(x *proc) string {
		var out []string
		for _, line := range x.metrics() {
			if strings.HasPrefix(line, "retsu_queue_") {
				out = append(out, line)
			}
		}
		return strings.Join(out, "\n")
	}
	agree := false
	for range 100 {
		a := totals(p.procs[0])
		if agree = a != "" && a == totals(p.procs[1]) && a == totals(p.procs[2]); agree {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if !agree {
		t.Error("nodes disagree about queue totals")
	}
}
