package retsu

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"runtime/debug"
	"strings"
	"sync"
	"time"

	pb "github.com/suka712/retsu/api/retsuv1"
)

// ErrLeaseLost is the cause of a handler's context being cancelled because its
// job may now be running elsewhere.
var ErrLeaseLost = errors.New("retsu: lease lost")

// maxResult is the server's limit. Results past it would never be accepted.
const maxResult = 256 << 10

var errShutdown = errors.New("retsu: worker shutting down")

// Task is a job being handled.
type Task struct {
	ID          uint64
	Kind        string
	Payload     []byte
	Priority    int
	Attempt     int // 1 on the first delivery
	MaxAttempts int
	EnqueuedAt  time.Time
	// Token increases with every lease granted by the cluster. Pass it to
	// systems that can reject writes older than ones they have already seen.
	Token uint64
	// After are the jobs that this one was to run after, as given to Enqueue, with
	// those of AfterIndex last. Client.Job returns their results, if they are kept.
	After []uint64
	// Result may be set by the handler. It is kept with the job if the queue has a
	// DoneRetention, and is limited to 256 KiB.
	Result []byte
}

// Handler processes a job. Returning nil completes it; an error retries it with
// backoff until its attempts run out, and then dead-letters it. See Permanent
// and RetryAfter for more control. A panic counts as an error.
type Handler func(ctx context.Context, t *Task) error

// Kinds returns a handler that dispatches on Task.Kind.
func Kinds(m map[string]Handler) Handler {
	return func(ctx context.Context, t *Task) error {
		h := m[t.Kind]
		if h == nil {
			return fmt.Errorf("no handler for kind %q", t.Kind)
		}
		return h(ctx, t)
	}
}

type permanentError struct{ error }

func (e permanentError) Unwrap() error { return e.error }

// Permanent marks an error as not worth retrying: the job is dead-lettered now.
func Permanent(err error) error { return permanentError{err} }

type retryError struct {
	error
	after time.Duration
}

func (e retryError) Unwrap() error { return e.error }

// RetryAfter overrides the queue's backoff for this failure.
func RetryAfter(err error, d time.Duration) error { return retryError{err, d} }

// Worker runs a handler over the jobs of one queue.
type Worker struct {
	Client  *Client
	Queue   string
	Handler Handler

	Name        string // shown on leased jobs; defaults to host and pid
	Concurrency int    // jobs handled at once; defaults to 10
	// Lease is how long the cluster waits on a silent worker before giving its
	// jobs to another. It is renewed while handlers run, so it need not cover
	// the longest job. Defaults to 30s.
	Lease time.Duration
	// ShutdownTimeout is how long Run lets handlers finish once its context
	// ends, before cancelling them and handing their jobs back. Defaults to 30s.
	ShutdownTimeout time.Duration
	Logger          *slog.Logger
}

type running struct {
	id, token uint64
	cancel    context.CancelCauseFunc
	until     time.Time // when, by our own clock, the lease may have ended
}

type run struct {
	Worker
	mu     sync.Mutex
	active map[uint64]*running // by token
	settle chan *pb.Settlement

	renewNow chan struct{}
}

// Run handles jobs until ctx ends, then shuts down gracefully. It rides out
// cluster outages, and returns an error only if misconfigured.
func (w *Worker) Run(ctx context.Context) error {
	r := &run{Worker: *w, active: map[uint64]*running{}, renewNow: make(chan struct{}, 1)}
	if r.Client == nil || r.Queue == "" || r.Handler == nil {
		return errors.New("retsu: Worker needs a Client, Queue and Handler")
	}
	if r.Name == "" {
		host, _ := os.Hostname()
		r.Name = fmt.Sprintf("%s/%d", host, os.Getpid())
	}
	if r.Concurrency <= 0 {
		r.Concurrency = 10
	}
	if r.Lease <= 0 {
		r.Lease = 30 * time.Second
	}
	if r.ShutdownTimeout <= 0 {
		r.ShutdownTimeout = 30 * time.Second
	}
	if r.Logger == nil {
		r.Logger = slog.Default()
	}
	r.settle = make(chan *pb.Settlement, r.Concurrency)

	// Handlers and settlements outlive ctx, so in-flight work can finish.
	hctx, cancelHandlers := context.WithCancelCause(context.WithoutCancel(ctx))
	defer cancelHandlers(nil)
	rctx, stopRenewing := context.WithCancel(context.WithoutCancel(ctx))

	var handlers, background sync.WaitGroup
	background.Go(r.settleLoop)
	background.Go(func() { r.renewLoop(rctx) })

	slots := make(chan struct{}, r.Concurrency)
	for r.fetch(ctx, hctx, slots, &handlers) {
	}

	drained := make(chan struct{})
	go func() { handlers.Wait(); close(drained) }()
	select {
	case <-drained:
	case <-time.After(r.ShutdownTimeout):
		cancelHandlers(errShutdown)
		<-drained
	}
	close(r.settle)
	stopRenewing()
	background.Wait()
	return nil
}

// fetch leases as many jobs as there are free slots and starts them. It returns
// false once ctx ends.
func (r *run) fetch(ctx, hctx context.Context, slots chan struct{}, wg *sync.WaitGroup) bool {
	select {
	case slots <- struct{}{}:
	case <-ctx.Done():
		return false
	}
	free := 1
	for free < r.Concurrency {
		select {
		case slots <- struct{}{}:
			free++
			continue
		default:
		}
		break
	}
	start := time.Now()
	jobs, err := r.Client.Lease(ctx, r.Queue, r.Name, free, r.Lease, 20*time.Second)
	for range free - len(jobs) {
		<-slots
	}
	if err != nil {
		if ctx.Err() != nil {
			return false
		}
		r.Logger.Error("retsu: lease failed", "queue", r.Queue, "err", err)
		select {
		case <-time.After(time.Second):
		case <-ctx.Done():
			return false
		}
		return true
	}
	for _, j := range jobs {
		jctx, cancel := context.WithCancelCause(hctx)
		a := &running{id: j.Id, token: j.Token, cancel: cancel}
		// The grant came some time after start, so this errs early.
		a.until = start.Add(r.Lease)
		r.mu.Lock()
		r.active[j.Token] = a
		r.mu.Unlock()
		wg.Go(func() {
			r.settle <- r.handle(jctx, j)
			cancel(nil)
			<-slots
		})
	}
	if len(jobs) > 0 && time.Since(start) > r.Lease/4 {
		// After a long poll that estimate is far too early; get a fresh one.
		select {
		case r.renewNow <- struct{}{}:
		default:
		}
	}
	return true
}

func (r *run) handle(ctx context.Context, j *pb.LeasedJob) *pb.Settlement {
	s := &pb.Settlement{Id: j.Id, Token: j.Token, Action: pb.Settlement_ACTION_ACK}
	t := &Task{
		ID: j.Id, Kind: j.Kind, Payload: j.Payload, Priority: int(j.Priority),
		Attempt: int(j.Attempt), MaxAttempts: int(j.MaxAttempts),
		EnqueuedAt: time.UnixMilli(j.EnqueuedAtMs), Token: j.Token, After: j.After,
	}
	err := r.invoke(ctx, t)
	if err == nil && len(t.Result) > maxResult {
		err = fmt.Errorf("the result is %d bytes and the limit is %d", len(t.Result), maxResult)
	}
	if err == nil {
		s.Result = t.Result
		return s
	}
	var (
		permanent permanentError
		retry     retryError
	)
	s.Action, s.Error = pb.Settlement_ACTION_NACK, cleanError(err)
	switch {
	case errors.As(err, &permanent):
		s.Action = pb.Settlement_ACTION_KILL
	case errors.As(err, &retry):
		s.DurationMs = max(millis(retry.after), 1)
	case errors.Is(context.Cause(ctx), errShutdown):
		s.Action = pb.Settlement_ACTION_RELEASE
	}
	return s
}

func (r *run) invoke(ctx context.Context, t *Task) (err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("panic: %v\n%s", p, debug.Stack())
		}
	}()
	return r.Handler(ctx, t)
}

// settleLoop reports outcomes, folding those that finish while a report is in
// flight into the next one.
func (r *run) settleLoop() {
	inFlight := make(chan struct{}, 4)
	var wg sync.WaitGroup
	defer wg.Wait()
	for s := range r.settle {
		inFlight <- struct{}{}
		batch, size := []*pb.Settlement{s}, len(s.Result)
	gather:
		for len(batch) < 1000 && size < 1<<20 {
			select {
			case s, ok := <-r.settle:
				if !ok {
					break gather
				}
				batch, size = append(batch, s), size+len(s.Result)
			default:
				break gather
			}
		}
		wg.Go(func() {
			r.report(batch)
			<-inFlight
		})
	}
}

func (r *run) report(batch []*pb.Settlement) {
	// Past the lease there is no point: the jobs will have been handed on.
	ctx, cancel := context.WithTimeout(context.Background(), r.Lease)
	defer cancel()
	ok, err := r.Client.Settle(ctx, batch)
	if err != nil {
		r.Logger.Error("retsu: could not settle; jobs will be redelivered", "queue", r.Queue, "jobs", len(batch), "err", err)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for i, s := range batch {
		delete(r.active, s.Token)
		if err == nil && !ok[i] {
			r.Logger.Warn("retsu: lease was lost before the job settled; it may run again", "queue", r.Queue, "job", s.Id)
		}
	}
}

func (r *run) renewLoop(ctx context.Context) {
	t := time.NewTicker(r.Lease / 3)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		case <-r.renewNow:
		}
		r.renew(ctx)
	}
}

func (r *run) renew(ctx context.Context) {
	now := time.Now()
	var (
		batch []*pb.Settlement
		held  []*running
	)
	r.mu.Lock()
	for _, a := range r.active {
		held = append(held, a)
		batch = append(batch, &pb.Settlement{Id: a.id, Token: a.token, Action: pb.Settlement_ACTION_EXTEND, DurationMs: millis(r.Lease)})
	}
	r.mu.Unlock()
	// Give up before the next renewal is due, so expiry is noticed on time.
	ctx, cancel := context.WithTimeout(ctx, r.Lease/4)
	defer cancel()
	ok, err := r.Client.Settle(ctx, batch)
	r.mu.Lock()
	defer r.mu.Unlock()
	for i, a := range held {
		switch {
		case err == nil && ok[i]:
			a.until = now.Add(r.Lease)
		case err == nil || time.Now().Add(r.Lease/3).After(a.until):
			// Refused, or unreachable and sure to lapse before we try again.
			a.cancel(ErrLeaseLost)
		}
	}
}

// cleanError renders err as valid UTF-8 of bounded length, which is all the
// wire format accepts.
func cleanError(err error) string {
	msg := err.Error()
	return strings.ToValidUTF8(msg[:min(len(msg), 2048)], "")
}
