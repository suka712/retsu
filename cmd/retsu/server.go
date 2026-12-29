package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"math"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/suka712/retsu/internal/node"
	"github.com/suka712/retsu/internal/server"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

type peerList []node.Peer

func (p *peerList) String() string { return "" }

func (p *peerList) Set(s string) error {
	peer, err := parsePeer(s)
	if err == nil {
		*p = append(*p, peer)
	}
	return err
}

func parsePeer(s string) (node.Peer, error) {
	id, addrs, ok1 := strings.Cut(s, "=")
	raft, api, ok2 := strings.Cut(addrs, "/")
	if !ok1 || !ok2 || id == "" || raft == "" || api == "" {
		return node.Peer{}, fmt.Errorf("%q is not ID=RAFT_ADDR/API_ADDR", s)
	}
	return node.Peer{ID: id, RaftAddr: raft, APIAddr: api}, nil
}

func parseBytes(s string) (int64, error) {
	digits, shift := s, 0
	if i := strings.IndexAny(strings.ToUpper(s), "KMGT"); i > 0 && i == len(s)-1 {
		digits, shift = s[:i], 10*(1+strings.IndexByte("KMGT", strings.ToUpper(s)[i]))
	}
	n, err := strconv.ParseInt(digits, 10, 64)
	if err != nil || n < 0 || n > math.MaxInt64>>shift {
		return 0, errors.New("want a number, optionally with K, M, G or T")
	}
	return n << shift, nil
}

func runServer(ctx context.Context, fs *flag.FlagSet, args []string) error {
	var peers peerList
	cfg := node.Config{}
	fs.StringVar(&cfg.ID, "id", "n1", "node id, unique and permanent")
	fs.StringVar(&cfg.DataDir, "data", "data", "data directory")
	fs.StringVar(&cfg.RaftAddr, "raft", "127.0.0.1:7100", "address other nodes reach this one at")
	fs.StringVar(&cfg.APIAddr, "api", "127.0.0.1:7000", "address clients reach this one at")
	fs.StringVar(&cfg.RaftListen, "raft-listen", "", "address to bind for -raft, if different")
	apiListen := fs.String("api-listen", "", "address to bind for -api, if different")
	httpListen := fs.String("http", "127.0.0.1:7200", "address for /metrics, /healthz and /readyz; empty disables")
	fs.Var(&peers, "peer", "initial member as ID=RAFT_ADDR/API_ADDR; repeat for each, including this node")
	join := fs.Bool("join", false, "start empty and wait to be added with 'retsu cluster -add'")
	fs.DurationVar(&cfg.ElectionTimeout, "election-timeout", time.Second, "how long to wait for a silent leader before replacing it")
	cfg.MaxBytes = node.DefaultMaxBytes()
	fs.Func("max-memory", "memory that jobs may take up, such as 512M or 4G; 0 is unlimited (default a quarter of what is available, "+
		fmt.Sprintf("%dM here", cfg.MaxBytes>>20)+")", func(s string) (err error) {
		cfg.MaxBytes, err = parseBytes(s)
		return err
	})
	fs.Func("snapshot-every", "how much log to write between snapshots; with less, a restart is faster and the disk busier (default 64M)", func(s string) (err error) {
		cfg.SnapshotBytes, err = parseBytes(s)
		return err
	})
	cert := fs.String("tls-cert", "", "certificate file; with -tls-key, serves the API over TLS")
	key := fs.String("tls-key", "", "private key file")
	raftCA := fs.String("raft-ca", "", "CA file; with -raft-cert and -raft-key, nodes talk over mutual TLS (see 'retsu certs')")
	raftCert := fs.String("raft-cert", "", "this node's certificate, naming the host in -raft")
	raftKey := fs.String("raft-key", "", "its private key file")
	verbose := fs.Bool("v", false, "log more")
	fs.Usage = func() {
		fmt.Fprintln(fs.Output(), "Runs a node. With no -peer it is a cluster of one.\n\n"+
			"If RETSU_TOKEN is set, clients must present it. RETSU_WORKER_TOKEN is a second one that\n"+
			"may only enqueue and run jobs, and RETSU_METRICS_TOKEN protects /metrics.")
		fs.PrintDefaults()
	}
	fs.Parse(args)

	level := slog.LevelInfo
	if *verbose {
		level = slog.LevelDebug
	}
	cfg.Logger = slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))
	switch {
	case *join && len(peers) > 0:
		return errors.New("-join and -peer are mutually exclusive")
	case *join:
	case len(peers) == 0:
		cfg.Peers = []node.Peer{{ID: cfg.ID, RaftAddr: cfg.RaftAddr, APIAddr: cfg.APIAddr}}
	default:
		found := false
		for _, p := range peers {
			found = found || p == node.Peer{ID: cfg.ID, RaftAddr: cfg.RaftAddr, APIAddr: cfg.APIAddr}
		}
		if !found {
			return errors.New("the -peer list must include this node, with the same -id, -raft and -api")
		}
		cfg.Peers = peers
	}
	if *raftCA != "" || *raftCert != "" || *raftKey != "" {
		var err error
		if cfg.RaftTLS, err = mutualTLS(*raftCA, *raftCert, *raftKey); err != nil {
			return fmt.Errorf("raft tls: %w", err)
		}
	}
	if *apiListen == "" {
		*apiListen = cfg.APIAddr
	}

	var extra []grpc.ServerOption
	if *cert != "" || *key != "" {
		creds, err := credentials.NewServerTLSFromFile(*cert, *key)
		if err != nil {
			return fmt.Errorf("tls: %w", err)
		}
		extra = append(extra, grpc.Creds(creds))
	}
	tokens := server.Tokens{Admin: os.Getenv("RETSU_TOKEN"), Worker: os.Getenv("RETSU_WORKER_TOKEN"), Metrics: os.Getenv("RETSU_METRICS_TOKEN")}
	if tokens.Worker != "" && tokens.Admin == "" {
		return errors.New("RETSU_WORKER_TOKEN needs RETSU_TOKEN, or the API would be open to all")
	}
	lis, err := net.Listen("tcp", *apiListen)
	if err != nil {
		return err
	}
	n, err := node.Open(cfg)
	if err != nil {
		return err
	}
	api := server.New(n, tokens, extra...)
	failed := make(chan error, 2)
	go func() { failed <- api.Serve(lis) }()
	if *httpListen != "" {
		h := &http.Server{Addr: *httpListen, Handler: server.HTTP(n, tokens), ReadHeaderTimeout: 5 * time.Second}
		go func() { failed <- h.ListenAndServe() }()
		defer h.Close()
	}
	cfg.Logger.Info("serving", "id", cfg.ID, "api", *apiListen, "raft", cfg.RaftAddr)

	select {
	case <-ctx.Done():
		err = nil
	case err = <-failed:
	case err = <-n.Failed():
		// Leave at once, so that a healthy node takes over.
		return fmt.Errorf("cannot write the log, stopping; is the disk full? %w", err)
	}
	// Hand over leadership first, so clients are redirected, not dropped.
	cfg.Logger.Info("shutting down")
	err = errors.Join(err, n.Close())
	stopped := make(chan struct{})
	go func() { api.GracefulStop(); close(stopped) }()
	select {
	case <-stopped:
	case <-time.After(3 * time.Second):
		api.Stop()
	}
	return err
}
