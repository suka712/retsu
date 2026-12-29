// Package retsu is the Go client for Retsu, a distributed job queue.
//
//	c, err := retsu.Dial([]string{"10.0.0.1:7000", "10.0.0.2:7000", "10.0.0.3:7000"})
//	c.Enqueue(ctx, retsu.Job{Queue: "email", Kind: "welcome", Payload: body})
//
//	w := &retsu.Worker{Client: c, Queue: "email", Handler: send}
//	w.Run(ctx)
//
// Jobs are delivered at least once: a handler may see the same job again if its
// worker stalls or its acknowledgement is lost, so handlers should be idempotent.
package retsu

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	mrand "math/rand/v2"
	"slices"
	"sync"
	"time"

	pb "github.com/suka712/retsu/api/retsuv1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/status"
)

// ErrNotFound is returned for a job, queue or schedule that does not exist.
var ErrNotFound = errors.New("retsu: not found")

// ErrQueueFull is returned when there is no room for more jobs, either in the
// queue (see QueueConfig.MaxJobs) or in the cluster's memory. None of the call's
// jobs were added. The client does not retry: the producer knows best whether to
// wait, slow down or drop the work.
var ErrQueueFull = errors.New("retsu: queue full")

// attemptTimeout is how long to wait on one node before asking another. It
// bounds how long a frozen or partitioned leader can hold up a call.
const attemptTimeout = 5 * time.Second

// Client talks to a cluster, following the leader as it moves. It is safe for
// concurrent use; share one per process.
//
// Calls retry until their context ends, so give them a deadline. Enqueues and
// settlements carry a sequence number the cluster remembers, so a retry after a
// timeout or failover never applies twice.
type Client struct {
	opts  []grpc.DialOption
	id    uint64
	seeds []string // as given to Dial

	mu     sync.Mutex
	conns  map[string]*grpc.ClientConn
	leader string   // best guess; empty when unknown
	nodes  []string // seeds, then members learned from the cluster
	next   int      // round-robin position in nodes
	learnt time.Time
	closed bool

	seqMu    sync.Mutex
	seq      uint64
	low      uint64 // every seq below this is finished
	finished map[uint64]struct{}
}

type options struct {
	token string
	creds credentials.TransportCredentials
}

type Option func(*options)

// WithToken authenticates with the cluster's shared token.
func WithToken(token string) Option { return func(o *options) { o.token = token } }

// WithTLS encrypts connections. The default is plaintext.
func WithTLS(c credentials.TransportCredentials) Option { return func(o *options) { o.creds = c } }

type tokenCreds string

func (t tokenCreds) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	return map[string]string{"authorization": "Bearer " + string(t)}, nil
}
func (tokenCreds) RequireTransportSecurity() bool { return false }

// Dial returns a client for the cluster. addrs are the API addresses of some or
// all nodes; the rest are discovered. No connection is made until first use.
func Dial(addrs []string, opts ...Option) (*Client, error) {
	if len(addrs) == 0 {
		return nil, errors.New("retsu: no addresses")
	}
	o := options{creds: insecure.NewCredentials()}
	for _, f := range opts {
		f(&o)
	}
	bo := backoff.DefaultConfig
	bo.BaseDelay, bo.MaxDelay = 50*time.Millisecond, time.Second
	c := &Client{
		seeds: addrs, nodes: addrs, conns: map[string]*grpc.ClientConn{},
		seq: 1, low: 1, finished: map[uint64]struct{}{},
		opts: []grpc.DialOption{
			grpc.WithTransportCredentials(o.creds),
			grpc.WithConnectParams(grpc.ConnectParams{Backoff: bo, MinConnectTimeout: 2 * time.Second}),
			grpc.WithKeepaliveParams(keepalive.ClientParameters{Time: 10 * time.Second, Timeout: 5 * time.Second}),
			grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(64 << 20)),
		},
	}
	if o.token != "" {
		c.opts = append(c.opts, grpc.WithPerRPCCredentials(tokenCreds(o.token)))
	}
	var b [8]byte
	for c.id == 0 {
		rand.Read(b[:])
		c.id = binary.LittleEndian.Uint64(b[:])
	}
	return c, nil
}

// Close releases the client's connections.
func (c *Client) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	var errs []error
	for _, conn := range c.conns {
		errs = append(errs, conn.Close())
	}
	clear(c.conns)
	return errors.Join(errs...)
}

func (c *Client) pick() (addr string, api pb.RetsuClient, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return "", nil, errors.New("retsu: client is closed")
	}
	addr = c.leader
	if addr == "" {
		addr = c.nodes[c.next%len(c.nodes)]
		c.next++
	}
	conn := c.conns[addr]
	if conn == nil {
		if conn, err = grpc.NewClient(addr, c.opts...); err != nil {
			return "", nil, err
		}
		c.conns[addr] = conn
	}
	return addr, pb.NewRetsuClient(conn), nil
}

func (c *Client) setLeader(from, to string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	// Ignore news from a node we have since moved on from.
	if c.leader == from || c.leader == "" {
		c.leader = to
	}
}

// discoverEvery limits how stale the list of other nodes can get.
const discoverEvery = 30 * time.Second

// succeeded notes that addr leads, and now and then asks it who else there is,
// so the client survives the loss of every address it was given.
func (c *Client) succeeded(addr string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.leader == addr && time.Since(c.learnt) < discoverEvery {
		return
	}
	c.leader, c.learnt = addr, time.Now()
	if conn := c.conns[addr]; conn != nil {
		go c.discover(pb.NewRetsuClient(conn))
	}
}

// rediscover makes the next success refresh the list of nodes.
func (c *Client) rediscover() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.learnt = time.Time{}
}

func (c *Client) discover(api pb.RetsuClient) {
	ctx, cancel := context.WithTimeout(context.Background(), attemptTimeout)
	defer cancel()
	st, err := api.ClusterStatus(ctx, &pb.ClusterStatusRequest{})
	if err != nil {
		return // the next success tries again
	}
	nodes := slices.Clone(c.seeds)
	for _, n := range st.Nodes {
		if n.ApiAddr != "" && !slices.Contains(nodes, n.ApiAddr) {
			nodes = append(nodes, n.ApiAddr)
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.nodes = nodes
}

// call runs f against the leader, retrying elsewhere on failures that another
// node, or a later try, could fix.
func call[T any](ctx context.Context, c *Client, timeout time.Duration, f func(context.Context, pb.RetsuClient) (T, error)) (T, error) {
	var zero T
	delay := 10 * time.Millisecond
	for {
		addr, api, err := c.pick()
		if err != nil {
			return zero, err
		}
		actx, cancel := context.WithTimeout(ctx, timeout)
		res, err := f(actx, api)
		cancel()
		if err == nil {
			c.succeeded(addr)
			return res, nil
		}
		if ctx.Err() != nil {
			return zero, fmt.Errorf("retsu: %w (last error: %v)", ctx.Err(), err)
		}
		st := status.Convert(err)
		switch st.Code() {
		case codes.FailedPrecondition:
			hint, notLeader := "", false
			for _, d := range st.Details() {
				if nl, ok := d.(*pb.NotLeader); ok {
					hint, notLeader = nl.LeaderApiAddr, true
				}
			}
			if !notLeader {
				return zero, fmt.Errorf("retsu: %s", st.Message())
			}
			c.setLeader(addr, hint)
			if hint != "" && hint != addr {
				delay = 10 * time.Millisecond
			}
		case codes.Unavailable, codes.DeadlineExceeded, codes.Canceled:
			c.setLeader(addr, "")
		case codes.NotFound:
			if m := st.Message(); m != "not found" {
				return zero, fmt.Errorf("%w: %s", ErrNotFound, m)
			}
			return zero, ErrNotFound
		case codes.ResourceExhausted:
			for _, d := range st.Details() {
				if _, ok := d.(*pb.Full); ok {
					return zero, fmt.Errorf("%w: %s", ErrQueueFull, st.Message())
				}
			}
			return zero, fmt.Errorf("retsu: %s", st.Message()) // a message too big
		default:
			return zero, fmt.Errorf("retsu: %s", st.Message())
		}
		// Jitter keeps clients from arriving at a new leader all at once.
		select {
		case <-time.After(delay/2 + mrand.N(delay)):
		case <-ctx.Done():
			return zero, fmt.Errorf("retsu: %w (last error: %v)", ctx.Err(), err)
		}
		delay = min(delay*2, 500*time.Millisecond)
	}
}

// session numbers a request. done must be called once it will not be retried.
func (c *Client) session() (s *pb.Session, done func()) {
	c.seqMu.Lock()
	defer c.seqMu.Unlock()
	seq := c.seq
	c.seq++
	return &pb.Session{ClientId: c.id, Seq: seq, AckBelow: c.low}, func() {
		c.seqMu.Lock()
		defer c.seqMu.Unlock()
		c.finished[seq] = struct{}{}
		for {
			if _, ok := c.finished[c.low]; !ok {
				return
			}
			delete(c.finished, c.low)
			c.low++
		}
	}
}

// Job is work to enqueue.
type Job struct {
	Queue   string
	Kind    string // tells handlers what the payload is
	Payload []byte
	// Priority is 0 to 9; higher runs first. Equal priorities run in order.
	Priority int
	// Delay and RunAt hold the job back; the later of the two wins.
	Delay time.Duration
	RunAt time.Time
	// MaxAttempts overrides the queue's limit when non-zero.
	MaxAttempts int
	// UniqueKey makes further enqueues with the same key return this job
	// instead, until it finishes or dies and UniqueFor has passed.
	UniqueKey string
	UniqueFor time.Duration

	// After holds the job back until these jobs have finished, whatever queues they
	// are in. They must exist: one that may have finished by now is only known if
	// its queue has a DoneRetention, or else the job fails with ErrNotFound.
	After []uint64
	// AfterIndex is the same for jobs earlier in the same EnqueueMany call, by
	// their position in it. So a whole workflow can be added at once.
	AfterIndex []int
	// WhenDead says what to do if one of those dies.
	WhenDead WhenDead
}

// WhenDead is what becomes of a job when one that it is to run after dies. If that
// one is cancelled or purged the job dies too, unless it is to RunAnyway.
type WhenDead int

const (
	WaitForRequeue WhenDead = iota // go on waiting: it may be requeued and finish yet
	DieToo
	RunAnyway
)

func (j Job) proto() *pb.NewJob {
	p := &pb.NewJob{
		Queue: j.Queue, Kind: j.Kind, Payload: j.Payload, Priority: uint32(j.Priority),
		DelayMs: millis(j.Delay), MaxAttempts: uint32(j.MaxAttempts),
		UniqueKey: j.UniqueKey, UniqueTtlMs: millis(j.UniqueFor),
	}
	if !j.RunAt.IsZero() {
		p.RunAtMs = j.RunAt.UnixMilli()
	}
	p.After, p.WhenDead = j.After, pb.WhenDead(j.WhenDead)
	for _, i := range j.AfterIndex {
		p.AfterIndex = append(p.AfterIndex, uint32(i))
	}
	return p
}

// millis rounds up, so a short positive duration never becomes zero.
func millis(d time.Duration) int64 {
	return int64((d + time.Millisecond - 1) / time.Millisecond)
}

// Receipt identifies an enqueued job.
type Receipt struct {
	ID uint64
	// Duplicate means UniqueKey matched and ID is the earlier job.
	Duplicate bool
}

// Enqueue adds a job. When it returns, a majority of nodes have it on disk.
func (c *Client) Enqueue(ctx context.Context, j Job) (Receipt, error) {
	r, err := c.EnqueueMany(ctx, []Job{j})
	if err != nil {
		return Receipt{}, err
	}
	return r[0], nil
}

// EnqueueMany adds jobs atomically: all of them or, on error, none, unless the
// error is the context ending, in which case the outcome is unknown. A call is
// limited to 10,000 jobs and 4 MiB.
func (c *Client) EnqueueMany(ctx context.Context, jobs []Job) ([]Receipt, error) {
	if len(jobs) == 0 {
		return nil, nil
	}
	req := &pb.EnqueueRequest{Jobs: make([]*pb.NewJob, len(jobs))}
	for i, j := range jobs {
		req.Jobs[i] = j.proto()
	}
	var done func()
	req.Session, done = c.session()
	defer done()
	res, err := call(ctx, c, attemptTimeout, func(ctx context.Context, api pb.RetsuClient) (*pb.EnqueueResponse, error) {
		return api.Enqueue(ctx, req)
	})
	if err != nil {
		return nil, err
	}
	out := make([]Receipt, len(res.Jobs))
	for i, e := range res.Jobs {
		out[i] = Receipt{ID: e.Id, Duplicate: e.Duplicate}
	}
	return out, nil
}

// Lease takes up to n jobs, waiting up to wait for the first. Most programs
// should use Worker, which also renews leases and settles results.
func (c *Client) Lease(ctx context.Context, queue, worker string, n int, lease, wait time.Duration) ([]*pb.LeasedJob, error) {
	req := &pb.LeaseRequest{Queue: queue, Worker: worker, MaxJobs: uint32(n), LeaseMs: millis(lease)}
	start := time.Now()
	res, err := call(ctx, c, wait+attemptTimeout, func(ctx context.Context, api pb.RetsuClient) (*pb.LeaseResponse, error) {
		// If a leader is lost meanwhile, the next one has only the rest of the time.
		req.WaitMs = millis(max(0, wait-time.Since(start)))
		return api.Lease(ctx, req)
	})
	return res.GetJobs(), err
}

// Settle reports outcomes for leased jobs. Each result is false if that lease
// had already been lost, in which case the settlement had no effect.
func (c *Client) Settle(ctx context.Context, s []*pb.Settlement) ([]bool, error) {
	if len(s) == 0 {
		return nil, nil
	}
	req := &pb.SettleRequest{Settlements: s}
	var done func()
	req.Session, done = c.session()
	defer done()
	res, err := call(ctx, c, attemptTimeout, func(ctx context.Context, api pb.RetsuClient) (*pb.SettleResponse, error) {
		return api.Settle(ctx, req)
	})
	return res.GetOk(), err
}
