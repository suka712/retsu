// Package node runs one member of a Retsu cluster: the replicated state machine
// plus the work only the leader does (batching proposals, driving timers,
// firing schedules and waking consumers).
package node

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/hashicorp/raft"
	wal "github.com/hashicorp/raft-wal"
	pb "github.com/suka712/retsu/api/retsuv1"
	"github.com/suka712/retsu/internal/fsm"
	"google.golang.org/grpc"
)

const (
	// Raft counts log entries, not bytes, and ours can be large. Snapshot on
	// bytes too, but never write a snapshot bigger than the log it replaces.
	snapshotLogBytes = 64 << 20
	trailingLogs     = 2048
	maxAppendEntries = 32
)

// Peer is a member of the initial cluster.
type Peer struct{ ID, RaftAddr, APIAddr string }

type Config struct {
	ID       string
	DataDir  string
	RaftAddr string // address peers dial
	APIAddr  string // address clients dial, handed out in redirects
	// RaftListen is the address to bind, if not RaftAddr.
	RaftListen string
	// RaftTLS, if set, secures traffic between nodes. It must hold this node's
	// certificate and verify peers both as RootCAs and as ClientCAs.
	RaftTLS *tls.Config

	// Peers is the initial membership, identical on every initial node. Leave
	// it empty on a node that will be added to a running cluster.
	Peers []Peer

	// ElectionTimeout is how long followers wait for a silent leader. Lower
	// fails over faster but tolerates shorter stalls.
	ElectionTimeout time.Duration

	// MaxBytes is how much memory jobs may take up on this node, roughly. As
	// every node holds every job, the cluster goes by the lowest of its members.
	// 0 is unlimited.
	MaxBytes int64

	// SegmentSize is the size of each log file, allocated in full up front. 0
	// is 64 MiB.
	SegmentSize int

	Logger *slog.Logger
	// MaxVersion makes the node act as a build whose newest cluster version is
	// this one, for testing upgrades.
	MaxVersion *uint32
	// Now replaces the machine's clock, for testing wrong ones.
	Now func() time.Time
	// Stream replaces the TCP transport, for fault injection.
	Stream raft.StreamLayer
}

type Node struct {
	cfg     Config
	log     *slog.Logger
	raft    *raft.Raft
	fsm     *raftFSM
	wal     *wal.WAL
	failed  chan error
	mux     *mux
	trans   *raft.NetworkTransport
	batch   *batcher
	waiters *waiters
	metrics *metrics
	peers   *peers
	clock   *clock
	greeter *grpc.Server

	// membership is held while the leader admits a node or raises the cluster
	// version, since each decision rests on the other.
	membership sync.Mutex

	stop context.CancelFunc
	done sync.WaitGroup
}

// raftFSM counts the bytes applied since the last snapshot.
type raftFSM struct {
	*fsm.FSM
	bytes atomic.Int64
}

func (f *raftFSM) Apply(l *raft.Log) any {
	f.bytes.Add(int64(len(l.Data)))
	return f.FSM.Apply(l)
}

func (f *raftFSM) Snapshot() (raft.FSMSnapshot, error) {
	f.bytes.Store(0)
	return f.FSM.Snapshot()
}

func Open(cfg Config) (n *Node, err error) {
	if cfg.ID == "" || cfg.DataDir == "" {
		return nil, errors.New("node ID and data directory are required")
	}
	if cfg.ElectionTimeout == 0 {
		cfg.ElectionTimeout = time.Second
	}
	if cfg.SegmentSize == 0 {
		cfg.SegmentSize = wal.DefaultSegmentSize
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.DiscardHandler)
	}
	n = &Node{cfg: cfg, log: cfg.Logger.With("node", cfg.ID), waiters: newWaiters(), failed: make(chan error, 1)}
	n.fsm = &raftFSM{FSM: fsm.New(n.waiters.wake)}
	if cfg.MaxVersion != nil {
		n.fsm.MaxVersion = *cfg.MaxVersion
	}
	n.metrics = newMetrics(n)

	var undo []func()
	defer func() {
		if err != nil {
			for i := len(undo) - 1; i >= 0; i-- {
				undo[i]()
			}
		}
	}()

	hlog := hclog.New(&hclog.LoggerOptions{Name: "raft", Level: hclog.Warn, Output: slogWriter{n.log}, DisableTime: true})
	walDir := filepath.Join(cfg.DataDir, "wal")
	if err := os.MkdirAll(walDir, 0o700); err != nil {
		return nil, err
	}
	if n.wal, err = wal.Open(walDir, wal.WithLogger(hlog), wal.WithSegmentSize(cfg.SegmentSize)); err != nil {
		return nil, fmt.Errorf("open log: %w", err)
	}
	undo = append(undo, func() { n.wal.Close() })
	store := &failStop{WAL: n.wal, fail: func(err error) { n.failed <- err }}
	snaps, err := raft.NewFileSnapshotStoreWithLogger(cfg.DataDir, 2, hlog)
	if err != nil {
		return nil, fmt.Errorf("open snapshots: %w", err)
	}

	tc := &raft.NetworkTransportConfig{
		MaxPool: 3, Timeout: 10 * time.Second, Logger: hlog,
		// 1 turns pipelining off. In raft v1.8.0 a pipeline deadlocks if its
		// decoder quits, on a rejected append or a newer term, while a send
		// waits to hand over: replication to that peer stops for good and
		// shutdown hangs. test/chaos found this.
		MaxRPCsInFlight: 1,
	}
	stream := cfg.Stream
	if stream == nil {
		adv, err := net.ResolveTCPAddr("tcp", cfg.RaftAddr)
		if err != nil {
			return nil, err
		}
		listen := cfg.RaftListen
		if listen == "" {
			listen = cfg.RaftAddr
		}
		if cfg.RaftTLS != nil {
			stream, err = listenTLS(listen, adv, cfg.RaftTLS)
		} else {
			stream, err = listenTCP(listen, adv)
		}
		if err != nil {
			return nil, fmt.Errorf("raft listener: %w", err)
		}
	}
	n.mux = newMux(stream)
	tc.Stream = n.mux
	n.trans = raft.NewNetworkTransportWithConfig(tc)
	undo = append(undo, func() { n.trans.Close() })

	leadership := make(chan bool, 16)
	rc := raft.DefaultConfig()
	rc.LocalID = raft.ServerID(cfg.ID)
	rc.HeartbeatTimeout = cfg.ElectionTimeout
	rc.ElectionTimeout = cfg.ElectionTimeout
	rc.LeaderLeaseTimeout = cfg.ElectionTimeout / 2
	rc.CommitTimeout = 20 * time.Millisecond
	rc.MaxAppendEntries = maxAppendEntries
	rc.BatchApplyCh = true
	rc.TrailingLogs = trailingLogs
	rc.SnapshotThreshold = 16384
	rc.SnapshotInterval = 30 * time.Second
	rc.NotifyCh = leadership
	rc.Logger = hlog

	if len(cfg.Peers) > 0 {
		exists, err := raft.HasExistingState(store, store, snaps)
		if err != nil {
			return nil, err
		}
		if !exists {
			var members raft.Configuration
			for _, p := range cfg.Peers {
				members.Servers = append(members.Servers, raft.Server{ID: raft.ServerID(p.ID), Address: raft.ServerAddress(p.RaftAddr)})
			}
			if err := raft.BootstrapCluster(rc, store, store, snaps, n.trans, members); err != nil {
				return nil, fmt.Errorf("bootstrap: %w", err)
			}
		}
	}
	if n.raft, err = raft.NewRaft(rc, n.fsm, store, store, snaps, n.trans); err != nil {
		return nil, err
	}

	ctx, cancel := context.WithCancel(context.Background())
	n.stop = cancel
	n.batch = newBatcher(n)
	n.clock = &clock{n: n, start: time.Now()}
	n.peers = newPeers(n)
	n.greeter = servePeers(n)
	n.done.Go(func() { n.peers.run(ctx) })
	n.done.Go(func() { n.batch.run(ctx) })
	n.done.Go(func() { n.watchLeadership(ctx, leadership) })
	n.done.Go(func() { n.snapshotBySize(ctx) })
	return n, nil
}

// Close hands leadership to a peer if possible, then stops the node.
func (n *Node) Close() error {
	if n.raft.State() == raft.Leader {
		if err := n.raft.LeadershipTransfer().Error(); err != nil {
			n.log.Debug("no leadership transfer", "err", err)
		}
	}
	return n.Kill()
}

// Kill stops the node without handing over leadership.
func (n *Node) Kill() error {
	err := n.raft.Shutdown().Error()
	n.stop()
	n.greeter.Stop()
	n.waiters.wakeAll()
	n.done.Wait()
	return errors.Join(err, n.trans.Close(), n.wal.Close())
}

// Failed delivers an error if the node can no longer write its log. The process
// must then exit and be restarted; see failStop.
func (n *Node) Failed() <-chan error { return n.failed }

func (n *Node) IsLeader() bool { return n.raft.State() == raft.Leader }

// FSM exposes the local replica for reads. Off the leader it may lag.
func (n *Node) FSM() *fsm.FSM { return n.fsm.FSM }

func (n *Node) AppliedIndex() uint64 { return n.raft.AppliedIndex() }

func (n *Node) watchLeadership(ctx context.Context, ch <-chan bool) {
	stop := func() {}
	defer func() { stop() }()
	for {
		select {
		case <-ctx.Done():
			return
		case leader := <-ch:
			stop()
			stop = func() {}
			n.log.Info("leadership changed", "leader", leader, "term", n.raft.CurrentTerm())
			if leader {
				stop = n.startLeading(ctx)
			} else {
				// Consumers waiting here must go and find the new leader.
				n.waiters.wakeAll()
			}
		}
	}
}

// startLeading runs lead in the background; the returned function ends it.
func (n *Node) startLeading(ctx context.Context) func() {
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		n.lead(ctx)
	}()
	return func() { cancel(); <-done }
}

func (n *Node) snapshotBySize(ctx context.Context) {
	threshold := int64(snapshotLogBytes)
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		if n.fsm.bytes.Load() < threshold {
			continue
		}
		start := time.Now()
		f := n.raft.Snapshot()
		if err := f.Error(); err != nil {
			if !errors.Is(err, raft.ErrNothingNewToSnapshot) && !errors.Is(err, raft.ErrRaftShutdown) {
				n.log.Warn("snapshot failed", "err", err)
			}
			continue
		}
		meta, rc, err := f.Open()
		if err != nil {
			continue
		}
		rc.Close()
		threshold = max(snapshotLogBytes, meta.Size)
		n.log.Info("snapshot", "bytes", meta.Size, "took", time.Since(start))
	}
}

// Status describes the cluster as this node sees it.
func (n *Node) Status() (*pb.ClusterStatusResponse, error) {
	cf := n.raft.GetConfiguration()
	if err := cf.Error(); err != nil {
		return nil, err
	}
	_, leader := n.raft.LeaderWithID()
	out := &pb.ClusterStatusResponse{
		NodeId: n.cfg.ID, State: n.raft.State().String(), Term: n.raft.CurrentTerm(),
		LastIndex: n.raft.LastIndex(), CommitIndex: n.raft.CommitIndex(), AppliedIndex: n.raft.AppliedIndex(),
		Version: n.fsm.Version(),
	}
	for _, s := range cf.Configuration().Servers {
		version := n.peers.last(s.ID).GetVersion()
		if string(s.ID) == n.cfg.ID {
			version = n.fsm.MaxVersion
		}
		out.Nodes = append(out.Nodes, &pb.Node{
			Id: string(s.ID), RaftAddr: string(s.Address), ApiAddr: n.apiAddr(s.ID),
			Leader: s.ID == leader, Voter: s.Suffrage == raft.Voter, Version: version,
		})
	}
	return out, nil
}

func (n *Node) apiAddr(id raft.ServerID) string {
	if id == "" {
		return ""
	}
	if p := n.fsm.Nodes()[string(id)]; p != nil {
		return p.ApiAddr
	}
	for _, p := range n.cfg.Peers {
		if p.ID == string(id) {
			return p.APIAddr
		}
	}
	return ""
}

func (n *Node) AddNode(ctx context.Context, p *pb.Node) error {
	if !n.IsLeader() {
		return n.NotLeader()
	}
	n.membership.Lock()
	defer n.membership.Unlock()
	if runs := n.fsm.Version(); runs > 0 {
		h, err := n.peers.askStranger(ctx, p.RaftAddr)
		switch {
		case err != nil:
			return fmt.Errorf("no answer from %s at %s; is it running, and as new as the rest? %w", p.Id, p.RaftAddr, err)
		case h.Id != p.Id:
			return fmt.Errorf("the node at %s is %s, not %s", p.RaftAddr, h.Id, p.Id)
		case h.Version < runs:
			return fmt.Errorf("the cluster runs at version %d and %s supports only %d; upgrade it first", runs, p.Id, h.Version)
		case h.MaxBytes > 0 && h.MaxBytes < n.fsm.Bytes():
			return fmt.Errorf("%s allows jobs %d MiB of memory, but they already take up %d MiB", p.Id, h.MaxBytes>>20, n.fsm.Bytes()>>20)
		}
	}
	if err := n.raft.AddVoter(raft.ServerID(p.Id), raft.ServerAddress(p.RaftAddr), 0, 10*time.Second).Error(); err != nil {
		return n.raftError(err)
	}
	_, err := n.Propose(ctx, &pb.Op{Op: &pb.Op_PutNode{PutNode: p}})
	return err
}

func (n *Node) RemoveNode(ctx context.Context, id string) error {
	if id == n.cfg.ID {
		return errors.New("a leader cannot remove itself; stop it first and ask its successor")
	}
	if err := n.raft.RemoveServer(raft.ServerID(id), 0, 10*time.Second).Error(); err != nil {
		return n.raftError(err)
	}
	_, err := n.Propose(ctx, &pb.Op{Op: &pb.Op_RemoveNode{RemoveNode: id}})
	return err
}

// NotLeaderError means the request was not applied and belongs elsewhere.
type NotLeaderError struct{ LeaderAPIAddr string }

func (e *NotLeaderError) Error() string {
	if e.LeaderAPIAddr == "" {
		return "no leader elected"
	}
	return "not the leader; try " + e.LeaderAPIAddr
}

// ErrUncertain means leadership changed mid-request: it may or may not have
// been applied. Retrying is safe with a session.
var ErrUncertain = errors.New("leadership lost; outcome unknown")

// NotLeader is the error to give a caller who should ask the leader instead.
func (n *Node) NotLeader() error {
	_, id := n.raft.LeaderWithID()
	if string(id) == n.cfg.ID {
		id = "" // Stepping down; do not send the client back here.
	}
	return &NotLeaderError{LeaderAPIAddr: n.apiAddr(id)}
}

func (n *Node) raftError(err error) error {
	switch {
	case errors.Is(err, raft.ErrNotLeader), errors.Is(err, raft.ErrLeadershipTransferInProgress):
		return n.NotLeader()
	case errors.Is(err, raft.ErrLeadershipLost), errors.Is(err, raft.ErrAbortedByRestore), errors.Is(err, raft.ErrRaftShutdown):
		return ErrUncertain
	}
	return err
}

type slogWriter struct{ l *slog.Logger }

func (w slogWriter) Write(p []byte) (int, error) {
	w.l.Warn(string(p[:max(len(p)-1, 0)]))
	return len(p), nil
}
