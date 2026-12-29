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
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/hashicorp/raft"
	wal "github.com/hashicorp/raft-wal"
	pb "github.com/suka712/retsu/api/retsuv1"
	"github.com/suka712/retsu/internal/fsm"
	"github.com/suka712/retsu/internal/payload"
	"google.golang.org/grpc"
)

const (
	// DefaultSnapshotBytes is how much log to write before taking a snapshot.
	DefaultSnapshotBytes = 64 << 20
	defaultTrailingLogs  = 2048
	maxAppendEntries     = 32
	// maxAppendsInFlight is how many messages a follower may have yet to answer.
	maxAppendsInFlight = 64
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
	// Payloads get at most 64 MiB or a quarter of it, and the rest go to disk.
	// 0 is unlimited.
	MaxBytes int64

	// SegmentSize is the size of each log file, allocated in full up front, and
	// about how large a file of payloads grows. 0 is 64 MiB.
	SegmentSize int

	// SnapshotBytes is how much log to write between snapshots, unless the last
	// one was bigger. A restart has to replay that much. 0 is 64 MiB.
	SnapshotBytes int64
	// TrailingLogs is how many entries to keep after a snapshot. A follower that
	// is further behind is sent the snapshot. 0 is 2048.
	TrailingLogs uint64

	Logger *slog.Logger
	// MaxVersion makes the node act as a build whose newest cluster version is
	// this one, for testing upgrades.
	MaxVersion *uint32
	// Now replaces the machine's clock, for testing wrong ones.
	Now func() time.Time
	// DiskSpace replaces how much disk the machine has, for testing full ones.
	DiskSpace func() (free, total int64)
	// Stream replaces the TCP transport, for fault injection.
	Stream raft.StreamLayer
}

type Node struct {
	cfg     Config
	log     *slog.Logger
	raft    *raft.Raft
	fsm     *raftFSM
	wal     *logStore
	snaps   *snapshots
	failed  chan error
	mux     *mux
	trans   *raft.NetworkTransport
	batch   *batcher
	pace    pace
	waiters *waiters
	metrics *metrics
	peers   *peers
	clock   *clock
	space   *space
	greeter *grpc.Server

	// caughtUp is the last term in which this node, as leader, had applied
	// everything that earlier leaders committed.
	caughtUp atomic.Uint64
	answers  *answers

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
	if cfg.SnapshotBytes == 0 {
		cfg.SnapshotBytes = DefaultSnapshotBytes
	}
	if cfg.TrailingLogs == 0 {
		cfg.TrailingLogs = defaultTrailingLogs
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
	n.space = newSpace(&cfg)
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
	store, err := openLog(cfg.DataDir, cfg.SegmentSize, hlog)
	if err != nil {
		return nil, fmt.Errorf("open log: %w", err)
	}
	store.fail, store.stored = n.fail, n.pace.stored
	n.wal = store
	undo = append(undo, func() { store.Close() })
	snaps := &snapshots{dir: cfg.DataDir, fail: n.fail}
	if snaps.FileSnapshotStore, err = raft.NewFileSnapshotStoreWithLogger(cfg.DataDir, 2, hlog); err != nil {
		return nil, fmt.Errorf("open snapshots: %w", err)
	}
	n.snaps = snaps
	metas, err := snaps.List()
	if err != nil {
		return nil, fmt.Errorf("list snapshots: %w", err)
	}
	var snapshot uint64
	if len(metas) > 0 {
		snapshot = metas[0].Index
	}
	if err := store.verify(snapshot); err != nil {
		return nil, err
	}
	if n.fsm.MaxVersion >= fsm.SpillVersion {
		keep, err := snaps.kept()
		if err != nil {
			return nil, fmt.Errorf("read snapshots: %w", err)
		}
		files, err := payload.Open(filepath.Join(cfg.DataDir, "payloads"), int64(cfg.SegmentSize), keep)
		if err != nil {
			return nil, fmt.Errorf("open payloads: %w", err)
		}
		undo = append(undo, func() { files.Close() })
		snaps.disk = &fsm.Disk{Store: files, Memory: payloadMemory(cfg.MaxBytes), Kept: snaps.kept, Fail: n.failDisk}
		n.fsm.Disk = snaps.disk
	}

	tc := &raft.NetworkTransportConfig{
		MaxPool: 3, Timeout: 10 * time.Second, Logger: hlog,
		// Followers get entries without waiting for the reply to the last ones.
		// Safe only behind safeTransport.
		MaxRPCsInFlight: maxAppendsInFlight,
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
	trans := raft.NewNetworkTransportWithConfig(tc)
	n.trans = trans
	n.answers = newAnswers()
	beats := newHeartbeats(readTransport{safeTransport{trans}, n.answers})
	undo = append(undo, func() { beats.Close() })

	leadership := make(chan bool, 16)
	rc := raft.DefaultConfig()
	rc.LocalID = raft.ServerID(cfg.ID)
	rc.HeartbeatTimeout = cfg.ElectionTimeout
	rc.ElectionTimeout = cfg.ElectionTimeout
	rc.LeaderLeaseTimeout = cfg.ElectionTimeout / 2
	rc.CommitTimeout = 20 * time.Millisecond
	rc.MaxAppendEntries = maxAppendEntries
	rc.BatchApplyCh = true
	rc.TrailingLogs = cfg.TrailingLogs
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
	if n.raft, err = raft.NewRaft(rc, n.fsm, store, store, snaps, beats); err != nil {
		if damaged := snaps.damaged(); damaged != nil {
			return nil, damaged
		}
		return nil, err
	}

	beats.answer(n.raft, cfg.ID)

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
	err = errors.Join(err, n.trans.Close(), n.wal.Close())
	if d := n.fsm.Disk; d != nil {
		err = errors.Join(err, d.Close())
	}
	return err
}

// Failed delivers an error if the node can no longer write its log or payloads, or
// read them. The process must then exit and be restarted; see logStore.
func (n *Node) Failed() <-chan error { return n.failed }

func (n *Node) fail(err error) {
	select {
	case n.failed <- err:
	default: // the first is enough
	}
}

func (n *Node) failDisk(err error) {
	if errors.Is(err, payload.ErrDamaged) {
		err = damagedError{err.Error()}
	}
	n.fail(err)
}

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

// snapshotBySize takes snapshots by bytes of log, as Raft itself counts only
// entries and ours can be large.
func (n *Node) snapshotBySize(ctx context.Context) {
	threshold := n.cfg.SnapshotBytes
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
		took := time.Since(start)
		metas, err := n.snaps.List()
		if err != nil || len(metas) == 0 {
			continue
		}
		size := metas[0].Size // the newest
		threshold = max(n.cfg.SnapshotBytes, size)
		n.log.Info("snapshot", "bytes", size, "took", took)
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
