# Retsu

A distributed job queue in Go. Jobs are replicated with Raft, so an accepted job
survives the loss of any minority of nodes, and there is nothing else to run: no
Redis, no Postgres, one binary.

- **At-least-once delivery** with leases, automatic renewal and fencing tokens
- **Retries** with exponential backoff and jitter, then a **dead-letter queue**
- **Priorities**, strict or weighted, delayed jobs, pausing
- **Workflows**: jobs that run after others, and the results of finished ones
- **Limits per queue** on rate, concurrency and size
- **Cron schedules** with time zones, fired once per tick across the cluster
- **Safe client retries**: an enqueue retried through a failover is applied once
- Go SDK, CLI, Prometheus metrics

## Quick start

```sh
scripts/cluster.sh     # three nodes on this machine, data in ./data
```

In another terminal:

```sh
export RETSU_ADDRS=127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003
bin/retsu cluster
bin/retsu enqueue -queue email -kind welcome -payload '{"user":42}'
bin/retsu schedule -name cleanup -cron '0 3 * * *' -tz Asia/Ho_Chi_Minh -queue nightly -kind cleanup
bin/retsu queues
```

`bin/retsu server` with no flags runs a single node, which is durable but not
fault-tolerant.

## Using it from Go

```go
c, err := retsu.Dial([]string{"10.0.0.1:7000", "10.0.0.2:7000", "10.0.0.3:7000"})

// When this returns, a majority of nodes have the job on disk.
c.Enqueue(ctx, retsu.Job{Queue: "email", Kind: "welcome", Payload: body, Priority: 5})

// Safe to call on every deploy.
c.PutSchedule(ctx, retsu.Schedule{
	Name: "cleanup", Cron: "0 3 * * *", Timezone: "Asia/Ho_Chi_Minh",
	Job: retsu.Job{Queue: "nightly", Kind: "cleanup"}, SkipIfRunning: true,
})

w := &retsu.Worker{Client: c, Queue: "nightly", Handler: retsu.Kinds(map[string]retsu.Handler{
	"cleanup": func(ctx context.Context, t *retsu.Task) error {
		// nil completes the job and an error retries it. See also
		// retsu.Permanent(err) and retsu.RetryAfter(err, d).
		return cleanUp(ctx)
	},
})}
w.Run(ctx) // until ctx ends, then finishes or hands back what is in progress
```

A queue can be given a limit with `MaxJobs`. Past it `Enqueue` fails at once with
`retsu.ErrQueueFull`, so the producer can wait, slow down or drop the work, and a
schedule skips its turn.

With `RateLimit` a queue hands out only so many jobs a second, for work that calls an
API with a limit of its own. The count is part of the replicated state, so it holds
across all workers and through a failover. Retries count too.

Higher priorities go first, however long the others have waited. With `Weights` they
take turns instead, some more often than others.

A job can wait for others to finish, in any queue. `EnqueueMany` adds a whole workflow
at once, or none of it:

```go
c.EnqueueMany(ctx, []retsu.Job{
	{Queue: "etl", Kind: "fetch", Payload: north},
	{Queue: "etl", Kind: "fetch", Payload: south},
	{Queue: "etl", Kind: "report", AfterIndex: []int{0, 1}},
})
```

If one of those dies, the job goes on waiting for it to be requeued, dies too, or runs
anyway, as `WhenDead` says. In a queue with a `DoneRetention`, finished jobs are kept for
that long with what the handler put in `Task.Result`, so a later job can read it with
`Client.Job` and the ids in `Task.After`.

`DeleteQueue` removes a queue for good, along with its jobs if told to.

**Handlers must be idempotent.** A job runs again if its worker dies or stalls
past its lease, or if its acknowledgement cannot be delivered in time. The
handler's context is cancelled when the lease is lost, and `Task.Token` only ever
increases, so a store that remembers the highest token seen can refuse a stale
worker's writes.

## Design

```
 producers ──gRPC──▶ leader ──batch──▶ Raft log ──▶ state machine ◀── workers lease
                       │              (fsync on a         (memory, with
                       └─ timers, cron  majority)          payloads on disk)
```

**Everything is a log entry.** Enqueues, leases, settlements, timer ticks and
cron fires all go through one Raft log
([hashicorp/raft](https://github.com/hashicorp/raft) on
[raft-wal](https://github.com/hashicorp/raft-wal)). A lease is therefore a
replicated fact, and a new leader knows exactly who holds what.

**The state machine never looks at a clock.** Each entry carries the time, and
replicas move their clock to `max(current, entry)`. Expired leases, due retries and
backoff jitter (a hash, not a random number) come out identical on every node,
including one restored from a snapshot.

**No single clock is believed.** Nodes compare clocks every second, and the time has
reached T once a majority of them say so. A leader whose clock is an hour out
therefore neither ends every lease early nor stops the retries of whoever leads next,
yet after a long outage, when all clocks have moved on, late jobs are due at once. A
cluster of one has only its own clock to go by.

**Batches form by themselves.** An fsync costs the same for one operation as for
a thousand. While enough entries are in flight, arriving operations collect into the
next one, so batches grow with load and an idle cluster adds no delay.

**A lease rides with the job.** When a worker is already waiting on a queue, its lease
goes into the same log entry as the enqueue. The job then reaches it after one trip
through Raft instead of two: 14 ms rather than 27 between nodes 10 ms apart.

**How many are in flight depends on the network.** Each entry keeps the disk busy for a
moment and then mostly waits, so the leader allows as many as the time to commit one is
longer than the time to store it, and measures both as it goes. That comes to two on
one machine, where always allowing 16 halved the throughput because the same work
became more, smaller fsyncs. Between nodes 10 ms apart it is about ten, which carries
28% more than two would with 256 callers.

**Payloads need not fit in memory.** A node holds the newest 64 MiB of them and moves
older ones to files, so a job that is done quickly never gets that far. The files need
no fsync of their own: until a snapshot refers to a payload, the Raft log still has it.
The files are a node's own business, so a snapshot on its way to another node gets its
payloads put back in.

**Snapshots do not stop the queue.** One is written a few jobs at a time while commands
go on, and a command about to change a job that has not been written yet copies it
first. A snapshot says where payloads are instead of repeating them, so with 1 KB
payloads it is some thirty times smaller than the queue.

**Retries are exactly-once within the queue.** Clients number their requests, and
the replicated state remembers replies until the client confirms them. A retry
after a timeout or failover gets the original answer. This covers one client
process; to deduplicate across restarts, set `UniqueKey`.

**Reads are never stale.** Before it answers, the leader waits until it knows
everything its predecessors committed and confirms with a majority that it still
leads. Answers to heartbeats from before the read do not count: a leader that was frozen
wakes up to some. That costs a round trip and no disk write.

**Cron fires compare and set.** A fire names the exact time it is for and does
nothing if that time was already handled, so a deposed leader cannot fire twice.
Fires missed during an outage are made up by one, not a burst.

## Testing

```sh
go test ./...                                             # about 30 s
go test -race ./test/chaos -chaos.time 4m -timeout 10m    # soak
```

`test/chaos` runs producers and workers against a cluster while breaking it, then
heals it and checks that every accepted job completed, that no enqueue created two
jobs, that no fencing token was granted twice, that totals balance, and that all
replicas agree.

- **Partitions**, five nodes: isolate the leader, strand it in a minority, let it
  send but not hear (and the reverse), split so that nobody has a majority, set one
  clock an hour wrong, and restart it. Cut links swallow bytes silently, as real ones
  do.
- **Processes**, three nodes: SIGKILL the leader, a follower or every node at
  once, and SIGSTOP the leader so that it wakes up believing it still leads.
- **Upgrades**, three nodes: replace a build of an older revision with this one,
  one node at a time.

In the first two, nodes take a snapshot every second and have room for only part of the
payloads, so that jobs also pass through files and snapshots on their way. One enqueue
in ten is a workflow, whose jobs must run in their order.

Last soak, four minutes under the race detector with networks, processes and power
failing in a cluster each: 438 faults, 432,665 jobs accepted, none lost, none
duplicated, the replicas in agreement, and an order for all 124,793 calls on record.

**On separate machines.** `TestDeployed` kills and freezes the services of a real
cluster over SSH. Its last run, 90 seconds against three machines on two networks,
made 17 faults: 30,610 jobs accepted, none lost, none duplicated, and all replicas
reporting the same totals.

**Histories.** During the same faults a few more clients record every call and what they
were told, and ask every node whether it leads or not. Then the test looks for an order of
the calls that explains all of it, on a queue where one thing happens at a time. That
checks what counting jobs cannot: that jobs come in order, that no read is stale, and that
a lease, a settlement or a retry has just the effect that the client was told. It found a
stale read this way, one that took a frozen leader and a few milliseconds to happen.

**Damaged files.** A changed byte in the log, its metadata, a snapshot or a payload
keeps a node from starting, or stops it when it gets there, with a message that says
which file and what to do. raft-wal alone would hand on a damaged entry as if it were
good, end the log early at a damaged frame, or forget how the node voted. So entries
carry checksums, and a small file apart from the log says how far that went and what
the last vote was.

**Power loss.** Killing a process does not show what is on disk when the power goes,
as the kernel still writes what it was given. So nodes also run on a file system made
for this, in `test/powerfs`. When its power is cut, it keeps what was synced and a random
part of what was not: some writes, some sectors of others, some new or renamed files.
One, two or all nodes lose power under load, and the log by itself 200 times in each
run, at any point of any operation.

Testing found six problems in dependencies, all now worked around:

- hashicorp/raft 1.8.0 handles heartbeats beside its main thread, and one from a new
  leader changes the term there. An old leader that was about to write then wrote in the
  new term. Its entries passed for the new leader's, and from then on its state differed
  from that of the others. Raft now gets every heartbeat that could change something on
  its main thread.
- hashicorp/raft 1.8.0 can deadlock in its replication pipeline, which hung
  shutdown and could stop replication to a follower. Retsu wraps the pipeline so that
  it closes when the deadlock would begin.
- After one failed write, such as on a full disk, raft-wal cannot be used again
  until it is reopened. A node now exits as soon as it cannot write its log.
- hashicorp/raft never answers a barrier if it is shut down while the state machine
  has yet to get to it, so a node stopped just as it began to lead would hang.
- raft-wal goes on to a new file when one is full. If the node was killed or lost
  power in the middle of that, the log refused every write from then on, also after
  a restart. Retsu now finishes the step before it opens the log.
- hashicorp/raft does not sync the directory of a new snapshot. Most file systems keep
  the names of files that were synced anyway, but they need not.

To check the checker, three bugs were planted: replaying retried requests,
acknowledging before commit, and reading the local clock in the state machine. It
caught each one. The same was done to the histories, with reads that skip one of their
checks, leases that ignore the token and jobs handed out in the wrong order, and to the
power failures, by leaving out each sync in turn. A separate randomised test compares a replica with one that is
repeatedly rebuilt from snapshots.

## Performance

Three nodes, the clients and the workers **all on one laptop** (i5-11300H, 4
cores, one NVMe drive with btrfs, 0.8 ms fsync), 128-byte payloads, 8 s per run.
Real networks add latency; separate machines take away the contention. Reproduce
with `scripts/bench.sh`.

| Workload | Throughput | p50 | p99 |
|---|--:|--:|--:|
| Enqueue, 1 caller | 450 jobs/s | 2.2 ms | 2.8 ms |
| Enqueue, 256 callers | 46,400 jobs/s | 5.2 ms | 11.3 ms |
| Enqueue, 32 callers, batches of 100 | 238,000 jobs/s | 11.8 ms | 34.0 ms |
| Enqueue, run and acknowledge, 256 callers | 42,500 jobs/s | 5.9 ms | 23.2 ms |
| Same, 16 callers, batches of 100 | 75,800 jobs/s | 269 ms | 510 ms |

Latency is per call for the enqueue rows, and from enqueue to handler for the
others. The last row runs with a standing backlog, so its latency is mostly
queueing.

At a fixed arrival rate, timed from when each job was *due* to be sent:

| Rate | p50 to handler | p99 | p99.9 |
|---|--:|--:|--:|
| 1,000/s | 5.2 ms | 11.2 ms | 17.8 ms |
| 5,000/s | 6.1 ms | 9.6 ms | 32.3 ms |

Time from SIGKILL of the leader to each client's next successful enqueue, over 10
kills with 8 clients:

| `-election-timeout` | median | worst |
|---|--:|--:|
| 1 s (default) | 2.1 s | 2.7 s |
| 300 ms | 0.63 s | 1.2 s |

On three separate machines, two laptops and a home server joined by Tailscale with
9 to 15 ms round trips from the leader (clients ran beside it), the network sets
the pace. These are from before leases rode along with jobs and before followers got
entries without waiting for the reply to the last ones:

| Workload | Throughput | p50 | p99 |
|---|--:|--:|--:|
| Enqueue, 1 caller | 73 jobs/s | 12.7 ms | 29.4 ms |
| Enqueue, 256 callers | 4,550 jobs/s | 45 ms | 281 ms |
| Enqueue, 32 callers, batches of 100 | 17,200 jobs/s | 182 ms | 417 ms |
| Enqueue, run and acknowledge, 256 callers | 6,100 jobs/s | 48 ms | 108 ms |
| Fixed 1,000/s, due time to handler | 1,000 jobs/s | 42 ms | 77 ms |

With a million jobs queued, the longest that a snapshot held up a command was 16 ms.
Writing it takes about a second in the background, most of it to flush payloads, and
restoring it 0.8 s.

## Running a cluster

`scripts/deploy.sh` installs or upgrades a cluster over SSH, one node at a time, as
systemd user services (launchd on macOS), with mutual TLS and a token. Describe the
machines in `deploy/cluster.env`; see `deploy/cluster.env.example`. Then
`scripts/deploy-monitoring.sh NODE_ID` adds Prometheus and a Grafana dashboard on
one of them.

To do it by hand, give every initial node the same `-peer` list, including itself:

```sh
retsu server -id n1 -data /var/lib/retsu -raft 10.0.0.1:7100 -api 10.0.0.1:7000 \
  -peer n1=10.0.0.1:7100/10.0.0.1:7000 \
  -peer n2=10.0.0.2:7100/10.0.0.2:7000 \
  -peer n3=10.0.0.3:7100/10.0.0.3:7000
```

Run it under something that restarts it, such as systemd with `Restart=always`. A
node that cannot write its log exits on purpose; once there is space it restarts
with nothing lost.

To add a node later, start it with `-join`, then run
`retsu cluster -add n4=10.0.0.4:7100/10.0.0.4:7000`. It gets no vote until it has
caught up, so it is safe to add one while another is down; `retsu cluster` shows it as
joining until then. To retire one, run `retsu cluster -remove n4` and then stop it; if
it leads, it hands over first. `retsu cluster -step-down` moves leadership without
removing anything.

**Upgrading.** Replace nodes one at a time, as `scripts/deploy.sh` does. Nodes tell
each other which version they can run, and the cluster moves to a new one only when
every member can, so features that write new kinds of log entry are refused until
the last node is upgraded. There is no way back: a node that meets an entry it does
not know stops, rather than skip it and drift from the others. `retsu cluster` shows
both versions.

**Security.** Set `RETSU_TOKEN` on servers and clients to require it on the API. A
second one, `RETSU_WORKER_TOKEN`, allows only what producers and workers need: to
enqueue, lease and settle. `RETSU_METRICS_TOKEN` protects `/metrics`, as a bearer
token or as the password of a login; `/healthz` and `/readyz` stay open.
Without `-tls-cert` and `-tls-key` it travels in plaintext; clients then use
`retsu.WithTLS`, or `RETSU_CA` for the CLI.

Between nodes, `-raft-ca`, `-raft-cert` and `-raft-key` turn on mutual TLS: a node
talks only to peers with a certificate from the same CA. `retsu certs n1=10.0.0.1
n2=10.0.0.2 n3=10.0.0.3` makes the CA and certificates. Without these flags anyone
who can reach the Raft port can rewrite the queue. Switching an existing cluster
over means stopping every node first, since the two modes cannot talk.

**Memory and disk.** `-max-memory` is how much jobs may take up on a node, by default a
quarter of what the machine or its container has. A job counts for about 260 bytes,
however long its payload. As every node holds every job, the cluster goes by the
smallest member. Past the limit enqueues fail with `retsu.ErrQueueFull` and schedules
wait, while jobs already accepted go on being handled. The rest is headroom: at a limit
of 256 MB, a node holding 771,000 jobs of 1 KB measured 548 MB.

The same happens while any node has less than 1 GiB of disk left, or less than a
twentieth if its disk is small. `-snapshot-every` sets how much log to write between
snapshots, which is about how much a restart has to replay.

**Monitoring.** `-http` serves `/metrics`, `/healthz` and `/readyz`. Worth
alerting on: `retsu_queue_jobs{state="dead"}`, growth in
`retsu_queue_jobs{state="ready"}`, `sum(retsu_raft_leader) != 1`, and
`abs(retsu_clock_offset_seconds) > 1`, a machine whose clock is wrong, and how close
`retsu_jobs_bytes` is to `retsu_jobs_limit_bytes` and `retsu_disk_free_bytes` to
`retsu_disk_reserve_bytes`. Queue totals are replicated, so read them from one node
rather than summing across nodes.

## Limits

- Every node holds every job: about 260 bytes of it in memory, the payload on disk.
- One Raft group: adding nodes adds safety, not throughput.
- Finished jobs are kept only if the queue says so, and then without their payload.
- A job can wait for at most 1,000 others, and at most 10,000 can wait for the same one.
- Payloads are limited to 256 KiB, and a request to 4 MiB or 10,000 jobs.
- raft-wal, which stores the log, still calls itself experimental.

## License

[MIT](LICENSE)
