package retsu

import (
	"context"
	"time"

	pb "github.com/suka712/retsu/api/retsuv1"
)

// QueueConfig sets a queue's policy. Zero fields take the defaults shown.
type QueueConfig struct {
	MaxAttempts   int           // 10
	BackoffBase   time.Duration // 1s, doubling per attempt with jitter
	BackoffMax    time.Duration // 10m
	MaxInFlight   int           // unlimited; caps jobs running at once across all workers
	MaxJobs       int           // unlimited; more enqueues fail with ErrQueueFull. Dead jobs do not count
	Paused        bool          // hand out no jobs
	DeadRetention time.Duration // 7 days
	DoneRetention time.Duration // none; keeps finished jobs with their result, but not their payload

	// RateLimit caps how many jobs are handed out per RatePeriod, retries
	// included. They are spread evenly, but up to RateBurst that went unused may
	// follow at once.
	RateLimit  int           // unlimited
	RatePeriod time.Duration // 1s
	RateBurst  int           // as many as fit in a tenth of a second

	// Weights shares workers out among priorities, lowest first: with {1, 2},
	// priority 1 gets two jobs for each that priority 0 gets, while both have any.
	// A priority without a weight waits for those that have one. By default a
	// higher priority always goes first.
	Weights []int
}

// ConfigureQueue creates or updates a queue, replacing its whole policy.
// Queues are otherwise created with the defaults on first enqueue.
func (c *Client) ConfigureQueue(ctx context.Context, name string, q QueueConfig) error {
	req := &pb.PutQueueRequest{Name: name, Config: &pb.QueueConfig{
		MaxAttempts: uint32(q.MaxAttempts), BackoffBaseMs: millis(q.BackoffBase), BackoffMaxMs: millis(q.BackoffMax),
		MaxInFlight: uint32(q.MaxInFlight), MaxJobs: uint64(max(q.MaxJobs, 0)), Paused: q.Paused, DeadRetentionMs: millis(q.DeadRetention), DoneRetentionMs: millis(q.DoneRetention),
		RateJobs: uint32(max(q.RateLimit, 0)), RatePeriodMs: millis(q.RatePeriod), RateBurst: uint32(max(q.RateBurst, 0)),
	}}
	for _, w := range q.Weights {
		req.Config.Weights = append(req.Config.Weights, uint32(max(w, 0)))
	}
	_, err := call(ctx, c, attemptTimeout, func(ctx context.Context, api pb.RetsuClient) (*pb.PutQueueResponse, error) {
		return api.PutQueue(ctx, req)
	})
	return err
}

// Queues describes every queue.
func (c *Client) Queues(ctx context.Context) ([]*pb.QueueInfo, error) {
	res, err := call(ctx, c, attemptTimeout, func(ctx context.Context, api pb.RetsuClient) (*pb.ListQueuesResponse, error) {
		return api.ListQueues(ctx, &pb.ListQueuesRequest{})
	})
	return res.GetQueues(), err
}

// Job looks up a job. One that has finished gives ErrNotFound, unless its queue has
// a DoneRetention.
func (c *Client) Job(ctx context.Context, id uint64) (*pb.Job, error) {
	return call(ctx, c, attemptTimeout, func(ctx context.Context, api pb.RetsuClient) (*pb.Job, error) {
		return api.GetJob(ctx, &pb.GetJobRequest{Id: id})
	})
}

// Jobs lists jobs in id order, starting after the given id. A state of
// JOB_STATE_UNSPECIFIED matches all.
func (c *Client) Jobs(ctx context.Context, queue string, state pb.JobState, after uint64, limit int) ([]*pb.Job, error) {
	res, err := call(ctx, c, attemptTimeout, func(ctx context.Context, api pb.RetsuClient) (*pb.ListJobsResponse, error) {
		return api.ListJobs(ctx, &pb.ListJobsRequest{Queue: queue, State: state, AfterId: after, Limit: uint32(limit)})
	})
	return res.GetJobs(), err
}

// Cancel removes a job in any state. A worker already running it is told its
// lease is lost at its next renewal.
func (c *Client) Cancel(ctx context.Context, id uint64) error {
	_, err := call(ctx, c, attemptTimeout, func(ctx context.Context, api pb.RetsuClient) (*pb.CancelJobResponse, error) {
		return api.CancelJob(ctx, &pb.CancelJobRequest{Id: id})
	})
	return err
}

// RequeueDead makes dead jobs ready again with a fresh set of attempts. With no
// ids it takes the queue's whole dead-letter list.
func (c *Client) RequeueDead(ctx context.Context, queue string, ids ...uint64) (int, error) {
	res, err := call(ctx, c, attemptTimeout, func(ctx context.Context, api pb.RetsuClient) (*pb.DeadResponse, error) {
		return api.RequeueDead(ctx, &pb.DeadRequest{Queue: queue, Ids: ids})
	})
	return int(res.GetAffected()), err
}

// PurgeDead deletes dead jobs. With no ids it deletes all of the queue's.
func (c *Client) PurgeDead(ctx context.Context, queue string, ids ...uint64) (int, error) {
	res, err := call(ctx, c, attemptTimeout, func(ctx context.Context, api pb.RetsuClient) (*pb.DeadResponse, error) {
		return api.PurgeDead(ctx, &pb.DeadRequest{Queue: queue, Ids: ids})
	})
	return int(res.GetAffected()), err
}

// DeleteQueue removes a queue with its policy, totals and unique keys. It fails
// if the queue holds any jobs, dead ones included, unless force is set, which
// deletes them as well; workers running them are told that the lease is lost. The
// queue comes back, with the default policy, if anything enqueues to it again.
func (c *Client) DeleteQueue(ctx context.Context, name string, force bool) error {
	_, err := call(ctx, c, 4*attemptTimeout, func(ctx context.Context, api pb.RetsuClient) (*pb.DeleteQueueResponse, error) {
		return api.DeleteQueue(ctx, &pb.DeleteQueueRequest{Name: name, Force: force})
	})
	return err
}

// Schedule enqueues a job repeatedly.
type Schedule struct {
	Name string
	// Cron is a five-field expression, or @hourly, @daily, @every 5m and so on.
	Cron     string
	Timezone string // IANA name; empty is UTC
	Job      Job    // Delay and RunAt are ignored
	// SkipIfRunning drops a fire if the last one's job is still unfinished.
	SkipIfRunning bool
}

// PutSchedule creates or updates a schedule. Registering an unchanged one, as
// on every deploy, does not disturb its next fire. Fires missed while the
// cluster was down are made up by a single one.
func (c *Client) PutSchedule(ctx context.Context, s Schedule) (*pb.Schedule, error) {
	req := &pb.PutScheduleRequest{Name: s.Name, Cron: s.Cron, Timezone: s.Timezone, Job: s.Job.proto(), SkipIfRunning: s.SkipIfRunning}
	return call(ctx, c, attemptTimeout, func(ctx context.Context, api pb.RetsuClient) (*pb.Schedule, error) {
		return api.PutSchedule(ctx, req)
	})
}

// DeleteSchedule stops future fires. Jobs already enqueued are unaffected.
func (c *Client) DeleteSchedule(ctx context.Context, name string) error {
	_, err := call(ctx, c, attemptTimeout, func(ctx context.Context, api pb.RetsuClient) (*pb.DeleteScheduleResponse, error) {
		return api.DeleteSchedule(ctx, &pb.DeleteScheduleRequest{Name: name})
	})
	return err
}

// Schedules lists every schedule.
func (c *Client) Schedules(ctx context.Context) ([]*pb.Schedule, error) {
	res, err := call(ctx, c, attemptTimeout, func(ctx context.Context, api pb.RetsuClient) (*pb.ListSchedulesResponse, error) {
		return api.ListSchedules(ctx, &pb.ListSchedulesRequest{})
	})
	return res.GetSchedules(), err
}

// Cluster reports membership as seen by whichever node answers.
func (c *Client) Cluster(ctx context.Context) (*pb.ClusterStatusResponse, error) {
	return call(ctx, c, attemptTimeout, func(ctx context.Context, api pb.RetsuClient) (*pb.ClusterStatusResponse, error) {
		return api.ClusterStatus(ctx, &pb.ClusterStatusRequest{})
	})
}

// AddNode admits a running, empty node to the cluster. The node starts to receive
// the cluster's state, and votes once it has caught up; Cluster shows when.
func (c *Client) AddNode(ctx context.Context, id, raftAddr, apiAddr string) error {
	defer c.rediscover()
	_, err := call(ctx, c, 4*attemptTimeout, func(ctx context.Context, api pb.RetsuClient) (*pb.AddNodeResponse, error) {
		return api.AddNode(ctx, &pb.AddNodeRequest{Node: &pb.Node{Id: id, RaftAddr: raftAddr, ApiAddr: apiAddr}})
	})
	return err
}

// StepDown has the leader hand over to another node, for instance before its
// machine is taken down.
func (c *Client) StepDown(ctx context.Context) error {
	_, err := call(ctx, c, 4*attemptTimeout, func(ctx context.Context, api pb.RetsuClient) (*pb.StepDownResponse, error) {
		return api.StepDown(ctx, &pb.StepDownRequest{})
	})
	return err
}

// RemoveNode takes a node out of the cluster for good. If it leads, it hands
// over first.
func (c *Client) RemoveNode(ctx context.Context, id string) error {
	defer c.rediscover()
	_, err := call(ctx, c, 4*attemptTimeout, func(ctx context.Context, api pb.RetsuClient) (*pb.RemoveNodeResponse, error) {
		return api.RemoveNode(ctx, &pb.RemoveNodeRequest{Id: id})
	})
	return err
}
