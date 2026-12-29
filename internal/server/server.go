// Package server exposes a node over gRPC and HTTP.
package server

import (
	"context"
	"crypto/subtle"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	pb "github.com/suka712/retsu/api/retsuv1"
	"github.com/suka712/retsu/internal/fsm"
	"github.com/suka712/retsu/internal/node"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// Limits on one request. A request becomes a single Raft log entry, and big
// entries hold up everyone behind them.
const (
	MaxPayload  = 256 << 10
	MaxRequest  = 4 << 20
	MaxJobs     = 10_000
	MaxLease    = 24 * time.Hour
	MaxWait     = time.Minute
	maxNameLen  = 255
	maxErrorLen = 64 << 10
)

type server struct {
	pb.UnimplementedRetsuServer
	n *node.Node
}

// New returns a gRPC server for the node. If token is non-empty, callers must
// send it as a bearer token. extra can add transport credentials.
func New(n *node.Node, token string, extra ...grpc.ServerOption) *grpc.Server {
	opts := []grpc.ServerOption{
		grpc.MaxRecvMsgSize(MaxRequest),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{MinTime: 5 * time.Second, PermitWithoutStream: true}),
		grpc.KeepaliveParams(keepalive.ServerParameters{Time: 20 * time.Second, Timeout: 10 * time.Second}),
	}
	if token != "" {
		opts = append(opts, grpc.UnaryInterceptor(requireToken(token)))
	}
	s := grpc.NewServer(append(opts, extra...)...)
	pb.RegisterRetsuServer(s, &server{n: n})
	return s
}

func requireToken(token string) grpc.UnaryServerInterceptor {
	want := []byte("Bearer " + token)
	return func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		got := metadata.ValueFromIncomingContext(ctx, "authorization")
		if len(got) != 1 || subtle.ConstantTimeCompare([]byte(got[0]), want) != 1 {
			return nil, status.Error(codes.Unauthenticated, "missing or wrong token")
		}
		return next(ctx, req)
	}
}

// HTTP serves /metrics, /healthz (process is up) and /readyz (a leader is
// known, so requests can be served or redirected).
func HTTP(n *node.Node) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.HandlerFor(n.Registry(), promhttp.HandlerOpts{}))
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { fmt.Fprintln(w, "ok") })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		st, err := n.Status()
		if err == nil {
			for _, p := range st.Nodes {
				if p.Leader {
					fmt.Fprintln(w, "leader", p.Id)
					return
				}
			}
		}
		http.Error(w, "no leader", http.StatusServiceUnavailable)
	})
	return mux
}

func toStatus(err error) error {
	var (
		nl *node.NotLeaderError
		ve *node.VersionError
		fe fsm.FullError
		me *node.FullError
	)
	switch {
	case err == nil:
		return nil
	case errors.As(err, &ve):
		return status.Error(codes.Unimplemented, err.Error())
	case errors.As(err, &fe), errors.As(err, &me):
		st := status.New(codes.ResourceExhausted, err.Error())
		if d, derr := st.WithDetails(&pb.Full{}); derr == nil {
			st = d
		}
		return st.Err()
	case errors.As(err, &nl):
		st := status.New(codes.FailedPrecondition, err.Error())
		if d, derr := st.WithDetails(&pb.NotLeader{LeaderApiAddr: nl.LeaderAPIAddr}); derr == nil {
			st = d
		}
		return st.Err()
	case errors.Is(err, node.ErrUncertain):
		return status.Error(codes.Unavailable, err.Error())
	case errors.Is(err, fsm.ErrNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, fsm.ErrNotEmpty):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, fsm.ErrStaleSession):
		return status.Error(codes.AlreadyExists, err.Error())
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return status.FromContextError(err).Err()
	}
	return status.Error(codes.Internal, err.Error())
}

func invalid(format string, args ...any) error {
	return status.Errorf(codes.InvalidArgument, format, args...)
}

func propose[T proto.Message](ctx context.Context, s *server, op *pb.Op) (T, error) {
	var zero T
	m, err := s.n.Propose(ctx, op)
	if err != nil {
		return zero, toStatus(err)
	}
	return m.(T), nil
}

func checkName(what, s string) error {
	if s == "" || len(s) > maxNameLen {
		return invalid("%s must be 1 to %d bytes", what, maxNameLen)
	}
	return nil
}

func checkJob(j *pb.NewJob) error {
	if j == nil {
		return invalid("job is required")
	}
	if err := checkName("queue", j.Queue); err != nil {
		return err
	}
	switch {
	case len(j.Kind) > maxNameLen || len(j.UniqueKey) > maxNameLen:
		return invalid("kind and unique_key are limited to %d bytes", maxNameLen)
	case len(j.Payload) > MaxPayload:
		return invalid("payload is %d bytes; the limit is %d", len(j.Payload), MaxPayload)
	case j.Priority >= fsm.Priorities:
		return invalid("priority must be below %d", fsm.Priorities)
	case j.DelayMs < 0 || j.RunAtMs < 0 || j.UniqueTtlMs < 0:
		return invalid("times must not be negative")
	}
	return nil
}

func (s *server) Enqueue(ctx context.Context, r *pb.EnqueueRequest) (*pb.EnqueueResponse, error) {
	if len(r.Jobs) == 0 || len(r.Jobs) > MaxJobs {
		return nil, invalid("a request must have 1 to %d jobs", MaxJobs)
	}
	for _, j := range r.Jobs {
		if err := checkJob(j); err != nil {
			return nil, err
		}
	}
	return propose[*pb.EnqueueResponse](ctx, s, &pb.Op{Op: &pb.Op_Enqueue{Enqueue: r}})
}

func (s *server) Lease(ctx context.Context, r *pb.LeaseRequest) (*pb.LeaseResponse, error) {
	if err := checkName("queue", r.Queue); err != nil {
		return nil, err
	}
	switch {
	case r.MaxJobs == 0 || r.MaxJobs > MaxJobs:
		return nil, invalid("max_jobs must be 1 to %d", MaxJobs)
	case r.LeaseMs <= 0 || r.LeaseMs > MaxLease.Milliseconds():
		return nil, invalid("lease_ms must be positive and at most %v", MaxLease)
	case len(r.Worker) > maxNameLen:
		return nil, invalid("worker is limited to %d bytes", maxNameLen)
	}
	r.WaitMs = min(r.WaitMs, MaxWait.Milliseconds())
	res, err := s.n.Lease(ctx, r)
	if err == nil && ctx.Err() != nil {
		go s.n.Release(res.Jobs) // the reply has nowhere to go
	}
	return res, toStatus(err)
}

func (s *server) Settle(ctx context.Context, r *pb.SettleRequest) (*pb.SettleResponse, error) {
	if len(r.Settlements) == 0 || len(r.Settlements) > MaxJobs {
		return nil, invalid("a request must have 1 to %d settlements", MaxJobs)
	}
	for _, x := range r.Settlements {
		switch {
		case x.Action <= pb.Settlement_ACTION_UNSPECIFIED || x.Action > pb.Settlement_ACTION_RELEASE:
			return nil, invalid("unknown action %v", x.Action)
		case x.DurationMs < 0 || x.DurationMs > MaxLease.Milliseconds() && x.Action == pb.Settlement_ACTION_EXTEND:
			return nil, invalid("duration_ms out of range")
		case x.DurationMs == 0 && x.Action == pb.Settlement_ACTION_EXTEND:
			return nil, invalid("extend needs a duration_ms")
		case len(x.Error) > maxErrorLen:
			return nil, invalid("error is limited to %d bytes", maxErrorLen)
		}
	}
	return propose[*pb.SettleResponse](ctx, s, &pb.Op{Op: &pb.Op_Settle{Settle: r}})
}

func (s *server) GetJob(ctx context.Context, r *pb.GetJobRequest) (*pb.Job, error) {
	if err := s.n.ReadBarrier(ctx); err != nil {
		return nil, toStatus(err)
	}
	if j := s.n.FSM().Job(r.Id); j != nil {
		return j, nil
	}
	return nil, toStatus(fsm.ErrNotFound)
}

func (s *server) ListJobs(ctx context.Context, r *pb.ListJobsRequest) (*pb.ListJobsResponse, error) {
	if err := s.n.ReadBarrier(ctx); err != nil {
		return nil, toStatus(err)
	}
	if r.Limit == 0 {
		r.Limit = 100
	}
	r.Limit = min(r.Limit, 1000)
	jobs := s.n.FSM().ListJobs(r)
	// Keep the page under the client's default 4 MiB message limit; the caller
	// continues from the last id it received.
	size := 0
	for i, j := range jobs {
		if size += proto.Size(j) + 8; i > 0 && size > 3<<20 {
			jobs = jobs[:i]
			break
		}
	}
	return &pb.ListJobsResponse{Jobs: jobs}, nil
}

func (s *server) CancelJob(ctx context.Context, r *pb.CancelJobRequest) (*pb.CancelJobResponse, error) {
	return propose[*pb.CancelJobResponse](ctx, s, &pb.Op{Op: &pb.Op_Cancel{Cancel: r}})
}

func (s *server) PutQueue(ctx context.Context, r *pb.PutQueueRequest) (*pb.PutQueueResponse, error) {
	if err := checkName("queue", r.Name); err != nil {
		return nil, err
	}
	if c := r.Config; c.GetBackoffBaseMs() < 0 || c.GetBackoffMaxMs() < 0 || c.GetDeadRetentionMs() < 0 {
		return nil, invalid("durations must not be negative")
	}
	return propose[*pb.PutQueueResponse](ctx, s, &pb.Op{Op: &pb.Op_PutQueue{PutQueue: r}})
}

func (s *server) ListQueues(ctx context.Context, _ *pb.ListQueuesRequest) (*pb.ListQueuesResponse, error) {
	if err := s.n.ReadBarrier(ctx); err != nil {
		return nil, toStatus(err)
	}
	return &pb.ListQueuesResponse{Queues: s.n.FSM().Queues()}, nil
}

func (s *server) RequeueDead(ctx context.Context, r *pb.DeadRequest) (*pb.DeadResponse, error) {
	return propose[*pb.DeadResponse](ctx, s, &pb.Op{Op: &pb.Op_RequeueDead{RequeueDead: r}})
}

func (s *server) PurgeDead(ctx context.Context, r *pb.DeadRequest) (*pb.DeadResponse, error) {
	return propose[*pb.DeadResponse](ctx, s, &pb.Op{Op: &pb.Op_PurgeDead{PurgeDead: r}})
}

func (s *server) DeleteQueue(ctx context.Context, r *pb.DeleteQueueRequest) (*pb.DeleteQueueResponse, error) {
	total := uint64(0)
	for {
		res, err := propose[*pb.DeleteQueueResponse](ctx, s, &pb.Op{Op: &pb.Op_DeleteQueue{DeleteQueue: r}})
		if err != nil {
			return nil, err
		}
		if total += res.Deleted; res.Remaining == 0 {
			return &pb.DeleteQueueResponse{Deleted: total}, nil
		}
	}
}

func (s *server) PutSchedule(ctx context.Context, r *pb.PutScheduleRequest) (*pb.Schedule, error) {
	if err := checkName("schedule name", r.Name); err != nil {
		return nil, err
	}
	if err := checkJob(r.Job); err != nil {
		return nil, err
	}
	now, ok := s.n.Now()
	if !ok {
		now = time.Now()
	}
	next, err := node.NextFire(r.Cron, r.Timezone, now)
	if err != nil {
		return nil, invalid("%v", err)
	}
	return propose[*pb.Schedule](ctx, s, &pb.Op{Op: &pb.Op_PutSchedule{PutSchedule: &pb.Schedule{
		Name: r.Name, Cron: r.Cron, Timezone: r.Timezone, Job: r.Job, SkipIfRunning: r.SkipIfRunning, NextMs: next,
	}}})
}

func (s *server) DeleteSchedule(ctx context.Context, r *pb.DeleteScheduleRequest) (*pb.DeleteScheduleResponse, error) {
	return propose[*pb.DeleteScheduleResponse](ctx, s, &pb.Op{Op: &pb.Op_DeleteSchedule{DeleteSchedule: r}})
}

func (s *server) ListSchedules(ctx context.Context, _ *pb.ListSchedulesRequest) (*pb.ListSchedulesResponse, error) {
	if err := s.n.ReadBarrier(ctx); err != nil {
		return nil, toStatus(err)
	}
	return &pb.ListSchedulesResponse{Schedules: s.n.FSM().Schedules()}, nil
}

func (s *server) ClusterStatus(context.Context, *pb.ClusterStatusRequest) (*pb.ClusterStatusResponse, error) {
	st, err := s.n.Status()
	return st, toStatus(err)
}

func (s *server) AddNode(ctx context.Context, r *pb.AddNodeRequest) (*pb.AddNodeResponse, error) {
	if r.Node.GetId() == "" || r.Node.GetRaftAddr() == "" || r.Node.GetApiAddr() == "" {
		return nil, invalid("id, raft_addr and api_addr are required")
	}
	return &pb.AddNodeResponse{}, toStatus(s.n.AddNode(ctx, r.Node))
}

func (s *server) RemoveNode(ctx context.Context, r *pb.RemoveNodeRequest) (*pb.RemoveNodeResponse, error) {
	return &pb.RemoveNodeResponse{}, toStatus(s.n.RemoveNode(ctx, r.Id))
}

func (s *server) StepDown(context.Context, *pb.StepDownRequest) (*pb.StepDownResponse, error) {
	return &pb.StepDownResponse{}, toStatus(s.n.StepDown())
}
