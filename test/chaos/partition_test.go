package chaos

import (
	"flag"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net"
	"os"
	"testing"
	"time"

	"github.com/suka712/retsu/internal/fsm"
	"github.com/suka712/retsu/internal/node"
	"github.com/suka712/retsu/internal/server"
	"google.golang.org/grpc"
)

var (
	chaosTime = flag.Duration("chaos.time", 15*time.Second, "how long to inject faults")
	chaosLog  = flag.String("chaos.log", "", "write node logs from TestPartitions to this file")
)

type member struct {
	cfg  node.Config
	node *node.Node
	api  *grpc.Server
}

// cluster runs nodes in this process, joined by a breakable network.
type cluster struct {
	t       testing.TB
	net     *network
	members []*member
}

// startCluster starts nodes n1, n2 and so on. tune, if set, adjusts the
// configuration of each before it starts.
func startCluster(t testing.TB, size int, tune func(i int, cfg *node.Config)) *cluster {
	return startClusterOn(t, newNetwork(), size, tune)
}

func startClusterOn(t testing.TB, wire *network, size int, tune func(i int, cfg *node.Config)) *cluster {
	c := &cluster{t: t, net: wire}
	logger := slog.New(slog.DiscardHandler)
	if *chaosLog != "" {
		f, err := os.Create(*chaosLog)
		if err != nil {
			t.Fatal(err)
		}
		logger = slog.New(slog.NewTextHandler(f, nil))
	}
	var peers []node.Peer
	var streams []*streamLayer
	var listeners []net.Listener
	for i := range size {
		id := fmt.Sprint("n", i+1)
		s, err := c.net.listen(id, "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		streams, listeners = append(streams, s), append(listeners, l)
		peers = append(peers, node.Peer{ID: id, RaftAddr: s.Addr().String(), APIAddr: l.Addr().String()})
	}
	for i, p := range peers {
		m := &member{cfg: node.Config{
			ID: p.ID, DataDir: t.TempDir(), RaftAddr: p.RaftAddr, APIAddr: p.APIAddr,
			Peers: peers, ElectionTimeout: 300 * time.Millisecond, Logger: logger,
			SegmentSize: 4 << 20, // small: exercises rotation, and spares a RAM-backed /tmp
			// Likewise, a snapshot every second or so, some of them sent to nodes that
			// fell behind.
			SnapshotBytes: 32 << 10, TrailingLogs: 64,
		}}
		if tune != nil {
			tune(i, &m.cfg)
		}
		c.members = append(c.members, m)
		c.start(m, streams[i], listeners[i])
	}
	t.Cleanup(func() {
		for _, m := range c.members {
			if m.node != nil {
				c.kill(m)
			}
		}
	})
	return c
}

// join starts a node that is waiting to be added to the cluster.
func (c *cluster) join(id string, tune func(*node.Config)) *member {
	c.t.Helper()
	s, err := c.net.listen(id, "127.0.0.1:0")
	if err != nil {
		c.t.Fatal(err)
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		c.t.Fatal(err)
	}
	m := &member{cfg: c.members[0].cfg}
	m.cfg.ID, m.cfg.DataDir, m.cfg.Peers = id, c.t.TempDir(), nil
	m.cfg.RaftAddr, m.cfg.APIAddr = s.Addr().String(), l.Addr().String()
	if tune != nil {
		tune(&m.cfg)
	}
	c.members = append(c.members, m)
	c.start(m, s, l)
	return m
}

func (c *cluster) start(m *member, s *streamLayer, l net.Listener) {
	c.t.Helper()
	m.cfg.Stream = s
	n, err := node.Open(m.cfg)
	if err != nil {
		c.t.Fatal(err)
	}
	m.node, m.api = n, server.New(n, server.Tokens{})
	go m.api.Serve(l)
}

func (c *cluster) kill(m *member) {
	m.api.Stop()
	if err := m.node.Kill(); err != nil {
		c.t.Logf("kill %s: %v", m.cfg.ID, err)
	}
	m.node = nil
}

func (c *cluster) restart(m *member) {
	c.t.Helper()
	s, err := c.net.listen(m.cfg.ID, m.cfg.RaftAddr)
	if err != nil {
		c.t.Fatal(err)
	}
	l, err := net.Listen("tcp", m.cfg.APIAddr)
	if err != nil {
		c.t.Fatal(err)
	}
	c.start(m, s, l)
}

func (c *cluster) leader() *member {
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		for _, m := range c.members {
			if m.node != nil && m.node.IsLeader() {
				return m
			}
		}
	}
	c.t.Fatal("no leader")
	return nil
}

func (c *cluster) addrs() (out []string) {
	for _, m := range c.members {
		out = append(out, m.cfg.APIAddr)
	}
	return out
}

// split cuts every link between the two groups.
func (c *cluster) split(in func(*member) bool) {
	for _, a := range c.members {
		for _, b := range c.members {
			if in(a) != in(b) {
				c.net.cutLink(a.cfg.ID, b.cfg.ID)
			}
		}
	}
}

func (c *cluster) checkConverged() {
	c.t.Helper()
	hashes := func() map[string][]string {
		out := map[string][]string{}
		for _, m := range c.members {
			h, err := m.node.FSM().Hash()
			if err != nil {
				c.t.Fatal(err)
			}
			out[h] = append(out[h], m.cfg.ID)
		}
		return out
	}
	var last map[string][]string
	for range 100 {
		if last = hashes(); len(last) == 1 {
			c.t.Logf("all %d replicas hold identical state", len(c.members))
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	c.t.Errorf("replicas diverged: %v", last)
}

func TestPartitions(t *testing.T) {
	t.Parallel()
	clocks := make(skewed, 5)
	c := startCluster(t, 5, func(i int, cfg *node.Config) {
		clocks.tune(i, cfg)
		cfg.MaxBytes = 4 << 20 // half of the payloads go to disk
	})
	c.leader()
	c.waitForVersion(fsm.Version)
	w := startWorkload(t, c.addrs(), true)
	h := startHistory(t, c.addrs())
	hold := func(r *rand.Rand) { time.Sleep(500*time.Millisecond + time.Duration(r.IntN(1500))*time.Millisecond) }

	nemesis(t, *chaosTime, map[string]func(*rand.Rand){
		"isolate leader": func(r *rand.Rand) {
			l := c.leader()
			c.split(func(m *member) bool { return m == l })
			hold(r)
			c.net.heal()
		},
		"leader in minority": func(r *rand.Rand) {
			l := c.leader()
			buddy := c.members[r.IntN(len(c.members))]
			c.split(func(m *member) bool { return m == l || m == buddy })
			hold(r)
			c.net.heal()
		},
		"leader goes deaf": func(r *rand.Rand) { // it can send but not hear
			l := c.leader()
			for _, m := range c.members {
				if m != l {
					c.net.cutLink(m.cfg.ID, l.cfg.ID)
				}
			}
			hold(r)
			c.net.heal()
		},
		"leader goes mute": func(r *rand.Rand) {
			l := c.leader()
			for _, m := range c.members {
				if m != l {
					c.net.cutLink(l.cfg.ID, m.cfg.ID)
				}
			}
			hold(r)
			c.net.heal()
		},
		"no majority": func(r *rand.Rand) { // 2 + 2 + 1
			group := map[string]int{}
			for i, x := range r.Perm(len(c.members)) {
				group[c.members[x].cfg.ID] = i / 2
			}
			for _, a := range c.members {
				for _, b := range c.members {
					if group[a.cfg.ID] != group[b.cfg.ID] {
						c.net.cutLink(a.cfg.ID, b.cfg.ID)
					}
				}
			}
			hold(r)
			c.net.heal()
		},
		"wrong clock": func(r *rand.Rand) { // one at a time, until the next
			for i := range clocks {
				clocks[i].Store(0)
			}
			clocks[r.IntN(len(clocks))].Store(int64(time.Hour) * int64(1-2*r.IntN(2)))
		},
		"restart leader": func(r *rand.Rand) {
			l := c.leader()
			c.kill(l)
			hold(r)
			c.restart(l)
		},
	})
	h.finish()
	w.finish()
	c.checkConverged()
}
