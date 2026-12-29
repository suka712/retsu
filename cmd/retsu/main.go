// Command retsu runs a Retsu node and administers a cluster.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/suka712/retsu"
	pb "github.com/suka712/retsu/api/retsuv1"
	"google.golang.org/grpc/credentials"
)

const usage = `retsu is a distributed job queue.

  retsu server    run a node
  retsu enqueue   add a job
  retsu queues    show queues
  retsu queue     set a queue's policy, or delete it
  retsu jobs      list a queue's jobs
  retsu job       show one job
  retsu cancel    remove a job
  retsu requeue   retry dead jobs
  retsu purge     delete dead jobs
  retsu schedules show schedules
  retsu schedule  create or delete a schedule
  retsu cluster   show members, or add and remove them
  retsu certs     make certificates for a cluster
  retsu bench     measure a cluster

Client commands read RETSU_ADDRS (comma-separated, default 127.0.0.1:7000),
RETSU_TOKEN, and RETSU_CA, a certificate file that turns on TLS. Run any command
with -h for its flags.
`

type command func(ctx context.Context, fs *flag.FlagSet, args []string) error

var commands = map[string]command{
	"server": runServer, "bench": runBench, "certs": certs,
	"enqueue": enqueue, "queues": queues, "queue": queue, "jobs": jobs, "job": job, "cancel": cancel,
	"requeue": requeue, "purge": purge, "schedules": schedules, "schedule": schedule, "cluster": cluster,
}

func main() {
	if len(os.Args) < 2 || commands[os.Args[1]] == nil {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	fs := flag.NewFlagSet("retsu "+os.Args[1], flag.ExitOnError)
	if err := commands[os.Args[1]](ctx, fs, os.Args[2:]); err != nil {
		fmt.Fprintln(os.Stderr, "retsu:", strings.TrimPrefix(err.Error(), "retsu: "))
		os.Exit(1)
	}
}

func dial() (*retsu.Client, error) {
	addrs := os.Getenv("RETSU_ADDRS")
	if addrs == "" {
		addrs = "127.0.0.1:7000"
	}
	var opts []retsu.Option
	if t := os.Getenv("RETSU_TOKEN"); t != "" {
		opts = append(opts, retsu.WithToken(t))
	}
	if ca := os.Getenv("RETSU_CA"); ca != "" {
		creds, err := credentials.NewClientTLSFromFile(ca, "")
		if err != nil {
			return nil, fmt.Errorf("RETSU_CA: %w", err)
		}
		opts = append(opts, retsu.WithTLS(creds))
	}
	return retsu.Dial(strings.Split(addrs, ","), opts...)
}

func withClient(ctx context.Context, f func(context.Context, *retsu.Client) error) error {
	c, err := dial()
	if err != nil {
		return err
	}
	defer c.Close()
	ctx, stop := context.WithTimeout(ctx, 15*time.Second)
	defer stop()
	return f(ctx, c)
}

func jobFlags(fs *flag.FlagSet) func() (retsu.Job, error) {
	var j retsu.Job
	fs.StringVar(&j.Queue, "queue", "default", "queue name")
	fs.StringVar(&j.Kind, "kind", "", "job kind")
	fs.IntVar(&j.Priority, "priority", 0, "0 (lowest) to 9")
	fs.IntVar(&j.MaxAttempts, "attempts", 0, "attempt limit; 0 uses the queue's")
	fs.StringVar(&j.UniqueKey, "unique", "", "deduplication key")
	fs.DurationVar(&j.UniqueFor, "unique-for", 0, "hold the key at least this long")
	payload := fs.String("payload", "", "payload, or - to read standard input")
	return func() (retsu.Job, error) {
		j.Payload = []byte(*payload)
		if *payload == "-" {
			b, err := io.ReadAll(os.Stdin)
			if err != nil {
				return j, err
			}
			j.Payload = b
		}
		return j, nil
	}
}

func enqueue(ctx context.Context, fs *flag.FlagSet, args []string) error {
	job := jobFlags(fs)
	delay := fs.Duration("delay", 0, "hold the job back this long")
	var after []uint64
	fs.Func("after", "ids of jobs that have to finish first, such as 12,13", func(s string) (err error) {
		after, err = ids(strings.Split(s, ","))
		return err
	})
	var whenDead retsu.WhenDead
	fs.Func("when-dead", "if one of those dies: wait for it to be requeued, die too, or run anyway (default wait)", func(s string) error {
		v, ok := pb.WhenDead_value["WHEN_DEAD_"+strings.ToUpper(s)]
		if !ok {
			return errors.New("want wait, die or run")
		}
		whenDead = retsu.WhenDead(v)
		return nil
	})
	fs.Parse(args)
	j, err := job()
	if err != nil {
		return err
	}
	j.Delay, j.After, j.WhenDead = *delay, after, whenDead
	return withClient(ctx, func(ctx context.Context, c *retsu.Client) error {
		r, err := c.Enqueue(ctx, j)
		if err != nil {
			return err
		}
		if r.Duplicate {
			fmt.Println(r.ID, "(duplicate)")
		} else {
			fmt.Println(r.ID)
		}
		return nil
	})
}

func table(header string) (*tabwriter.Writer, func(...any)) {
	w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, header)
	return w, func(cells ...any) {
		for i, c := range cells {
			if i > 0 {
				fmt.Fprint(w, "\t")
			}
			fmt.Fprint(w, c)
		}
		fmt.Fprintln(w)
	}
}

func queues(ctx context.Context, fs *flag.FlagSet, args []string) error {
	fs.Parse(args)
	return withClient(ctx, func(ctx context.Context, c *retsu.Client) error {
		qs, err := c.Queues(ctx)
		if err != nil {
			return err
		}
		w, row := table("QUEUE\tREADY\tSCHEDULED\tWAITING\tLEASED\tDEAD\tDONE\tENQUEUED\tCOMPLETED\tRETRIED\tEXPIRED\tSTATE")
		for _, q := range qs {
			state := "active"
			if q.Config.Paused {
				state = "paused"
			}
			row(q.Name, q.Ready, q.Scheduled, q.Waiting, q.Leased, q.Dead, q.Done, q.EnqueuedTotal, q.CompletedTotal, q.RetriedTotal, q.ExpiredTotal, state)
		}
		return w.Flush()
	})
}

func queue(ctx context.Context, fs *flag.FlagSet, args []string) error {
	var q retsu.QueueConfig
	name := fs.String("queue", "default", "queue name")
	fs.IntVar(&q.MaxAttempts, "attempts", 0, "attempts before a job is dead (default 10)")
	fs.DurationVar(&q.BackoffBase, "backoff", 0, "delay after the first failure (default 1s)")
	fs.DurationVar(&q.BackoffMax, "backoff-max", 0, "longest delay (default 10m)")
	fs.IntVar(&q.MaxInFlight, "in-flight", 0, "limit on jobs running at once (default none)")
	fs.IntVar(&q.MaxJobs, "max-jobs", 0, "limit on unfinished jobs, past which enqueues fail (default none)")
	fs.BoolVar(&q.Paused, "paused", false, "stop handing out jobs")
	fs.DurationVar(&q.DeadRetention, "keep-dead", 0, "how long to keep dead jobs (default 168h)")
	fs.Func("rate", "limit on jobs handed out, such as 50 a second or 100/1m (default none)", func(s string) (err error) {
		n, per, ok := strings.Cut(s, "/")
		if ok {
			if q.RatePeriod, err = time.ParseDuration(per); err != nil {
				return err
			}
		}
		q.RateLimit, err = strconv.Atoi(n)
		return err
	})
	fs.IntVar(&q.RateBurst, "burst", 0, "how many jobs -rate lets through at once after a quiet time (default a tenth of a second's worth)")
	fs.Func("weights", "share workers out among priorities, lowest first, such as 1,2,4 (default highest first)", func(s string) error {
		for w := range strings.SplitSeq(s, ",") {
			n, err := strconv.Atoi(w)
			if err != nil {
				return err
			}
			q.Weights = append(q.Weights, n)
		}
		return nil
	})
	fs.DurationVar(&q.DoneRetention, "keep-done", 0, "how long to keep finished jobs and their results (default not at all)")
	del := fs.Bool("delete", false, "delete the queue instead; it must be empty")
	force := fs.Bool("force", false, "with -delete, delete its jobs too")
	fs.Usage = func() {
		fmt.Fprintln(fs.Output(), "Replaces the queue's whole policy; flags not given return to their defaults.")
		fs.PrintDefaults()
	}
	fs.Parse(args)
	return withClient(ctx, func(ctx context.Context, c *retsu.Client) error {
		if *del {
			return c.DeleteQueue(ctx, *name, *force)
		}
		return c.ConfigureQueue(ctx, *name, q)
	})
}

func when(ms int64) string {
	if ms == 0 {
		return "-"
	}
	return time.UnixMilli(ms).Format("2006-01-02 15:04:05")
}

func jobs(ctx context.Context, fs *flag.FlagSet, args []string) error {
	name := fs.String("queue", "default", "queue name")
	state := fs.String("state", "", "ready, scheduled, waiting, leased, dead or done (default all)")
	limit := fs.Int("limit", 50, "how many to show")
	after := fs.Uint64("after", 0, "start after this id")
	fs.Parse(args)
	st := pb.JobState_JOB_STATE_UNSPECIFIED
	if *state != "" {
		v, ok := pb.JobState_value["JOB_STATE_"+strings.ToUpper(*state)]
		if !ok {
			return fmt.Errorf("unknown state %q", *state)
		}
		st = pb.JobState(v)
	}
	return withClient(ctx, func(ctx context.Context, c *retsu.Client) error {
		js, err := c.Jobs(ctx, *name, st, *after, *limit)
		if err != nil {
			return err
		}
		w, row := table("ID\tKIND\tPRI\tSTATE\tATTEMPT\tENQUEUED\tDUE\tLAST ERROR")
		for _, j := range js {
			msg, _, _ := strings.Cut(j.LastError, "\n")
			row(j.Id, j.Kind, j.Priority, stateName(j.State), j.Attempt, when(j.EnqueuedAtMs), when(j.DueMs), msg)
		}
		return w.Flush()
	})
}

func stateName(s pb.JobState) string {
	return strings.ToLower(strings.TrimPrefix(s.String(), "JOB_STATE_"))
}

func job(ctx context.Context, fs *flag.FlagSet, args []string) error {
	fs.Parse(args)
	list, err := ids(fs.Args())
	if err != nil {
		return err
	}
	if len(list) != 1 {
		return errors.New("job needs one job id")
	}
	return withClient(ctx, func(ctx context.Context, c *retsu.Client) error {
		j, err := c.Job(ctx, list[0])
		if err != nil {
			return err
		}
		w, row := table(fmt.Sprintf("job\t%d", j.Id))
		show := func(name string, v any) {
			if s := fmt.Sprint(v); s != "" && s != "0" && s != "-" && s != "[]" {
				row(name, s)
			}
		}
		show("queue", j.Queue)
		show("kind", j.Kind)
		show("state", stateName(j.State))
		show("priority", j.Priority)
		show("attempt", j.Attempt)
		show("enqueued", when(j.EnqueuedAtMs))
		show("due", when(j.DueMs))
		show("after", j.After)
		show("waiting for", j.WaitingFor)
		show("worker", j.Worker)
		show("last error", j.LastError)
		show("payload", strings.TrimSpace(string(j.Payload)))
		show("result", strings.TrimSpace(string(j.Result)))
		return w.Flush()
	})
}

func ids(args []string) ([]uint64, error) {
	var out []uint64
	for _, a := range args {
		id, err := strconv.ParseUint(a, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("%q is not a job id", a)
		}
		out = append(out, id)
	}
	return out, nil
}

func cancel(ctx context.Context, fs *flag.FlagSet, args []string) error {
	fs.Parse(args)
	list, err := ids(fs.Args())
	if err != nil {
		return err
	}
	if len(list) == 0 {
		return errors.New("cancel needs at least one job id")
	}
	return withClient(ctx, func(ctx context.Context, c *retsu.Client) error {
		for _, id := range list {
			if err := c.Cancel(ctx, id); err != nil {
				return fmt.Errorf("job %d: %w", id, err)
			}
		}
		return nil
	})
}

func deadJobs(do func(*retsu.Client, context.Context, string, ...uint64) (int, error)) command {
	return func(ctx context.Context, fs *flag.FlagSet, args []string) error {
		name := fs.String("queue", "default", "queue name")
		all := fs.Bool("all", false, "every dead job in the queue")
		fs.Parse(args)
		list, err := ids(fs.Args())
		if err != nil {
			return err
		}
		if *all == (len(list) > 0) {
			return errors.New("give either job ids or -all")
		}
		return withClient(ctx, func(ctx context.Context, c *retsu.Client) error {
			n, err := do(c, ctx, *name, list...)
			if err == nil {
				fmt.Println(n, "jobs")
			}
			return err
		})
	}
}

var (
	requeue = deadJobs((*retsu.Client).RequeueDead)
	purge   = deadJobs((*retsu.Client).PurgeDead)
)

func schedules(ctx context.Context, fs *flag.FlagSet, args []string) error {
	fs.Parse(args)
	return withClient(ctx, func(ctx context.Context, c *retsu.Client) error {
		list, err := c.Schedules(ctx)
		if err != nil {
			return err
		}
		w, row := table("NAME\tCRON\tZONE\tQUEUE\tKIND\tNEXT\tLAST\tFIRED\tSKIPPED")
		for _, s := range list {
			zone := s.Timezone
			if zone == "" {
				zone = "UTC"
			}
			row(s.Name, s.Cron, zone, s.Job.Queue, s.Job.Kind, when(s.NextMs), when(s.LastMs), s.FiredTotal, s.SkippedTotal)
		}
		return w.Flush()
	})
}

func schedule(ctx context.Context, fs *flag.FlagSet, args []string) error {
	var s retsu.Schedule
	job := jobFlags(fs)
	fs.StringVar(&s.Name, "name", "", "schedule name")
	fs.StringVar(&s.Cron, "cron", "", `when to fire, such as "0 3 * * *" or "@every 5m"`)
	fs.StringVar(&s.Timezone, "tz", "", "IANA time zone (default UTC)")
	fs.BoolVar(&s.SkipIfRunning, "skip-if-running", false, "drop a fire while the last job is unfinished")
	del := fs.Bool("delete", false, "delete the named schedule")
	fs.Parse(args)
	return withClient(ctx, func(ctx context.Context, c *retsu.Client) (err error) {
		if *del {
			return c.DeleteSchedule(ctx, s.Name)
		}
		if s.Job, err = job(); err != nil {
			return err
		}
		out, err := c.PutSchedule(ctx, s)
		if err == nil {
			fmt.Println("next fire", when(out.NextMs))
		}
		return err
	})
}

func cluster(ctx context.Context, fs *flag.FlagSet, args []string) error {
	add := fs.String("add", "", "admit a node, given as ID=RAFT_ADDR/API_ADDR")
	remove := fs.String("remove", "", "remove the node with this id")
	stepDown := fs.Bool("step-down", false, "have the leader hand over to another node")
	fs.Parse(args)
	return withClient(ctx, func(ctx context.Context, c *retsu.Client) error {
		if *add != "" {
			p, err := parsePeer(*add)
			if err != nil {
				return err
			}
			if err := c.AddNode(ctx, p.ID, p.RaftAddr, p.APIAddr); err != nil {
				return err
			}
			fmt.Println(p.ID, "is joining; it votes once it has caught up, which 'retsu cluster' will show")
			return nil
		}
		if *remove != "" {
			return c.RemoveNode(ctx, *remove)
		}
		if *stepDown {
			return c.StepDown(ctx)
		}
		st, err := c.Cluster(ctx)
		if err != nil {
			return err
		}
		fmt.Printf("answered by %s (%s), term %d, applied %d of %d, cluster version %d\n",
			st.NodeId, st.State, st.Term, st.AppliedIndex, st.LastIndex, st.Version)
		w, row := table("NODE\tRAFT\tAPI\tROLE\tSUPPORTS")
		for _, n := range st.Nodes {
			role := "follower"
			if n.Leader {
				role = "leader"
			} else if !n.Voter {
				role = "joining"
			}
			row(n.Id, n.RaftAddr, n.ApiAddr, role, fmt.Sprint("version ", n.Version))
		}
		return w.Flush()
	})
}
