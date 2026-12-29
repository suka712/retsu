package node

import (
	"github.com/hashicorp/raft"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
)

type metrics struct {
	registry *prometheus.Registry
	batchOps prometheus.Histogram
	commit   prometheus.Histogram
	node     *Node
}

var (
	queueLabels = []string{"queue"}
	descJobs    = prometheus.NewDesc("retsu_queue_jobs", "Jobs in the queue, by state.", []string{"queue", "state"}, nil)
	descEvents  = map[string]*prometheus.Desc{}
	descLeader  = prometheus.NewDesc("retsu_raft_leader", "1 if this node is the leader.", nil, nil)
	descTerm    = prometheus.NewDesc("retsu_raft_term", "Current Raft term.", nil, nil)
	descCommit  = prometheus.NewDesc("retsu_raft_commit_index", "Highest log index known to be committed.", nil, nil)
	descApplied = prometheus.NewDesc("retsu_raft_applied_index", "Highest log index applied locally.", nil, nil)
	descVersion = prometheus.NewDesc("retsu_cluster_version", "Version the cluster runs at.", nil, nil)
	descBytes   = prometheus.NewDesc("retsu_jobs_bytes", "Memory that jobs take up, roughly.", nil, nil)
	descStored  = prometheus.NewDesc("retsu_payloads_bytes", "Payloads of all jobs, whether in memory or on disk.", nil, nil)
	descDisk    = prometheus.NewDesc("retsu_payload_files_bytes", "Disk that payload files take up.", nil, nil)
	descFree    = prometheus.NewDesc("retsu_disk_free_bytes", "Disk left where the data directory is.", nil, nil)
	descReserve = prometheus.NewDesc("retsu_disk_reserve_bytes", "Free disk below which the cluster takes no more jobs.", nil, nil)
	descLimit   = prometheus.NewDesc("retsu_jobs_limit_bytes", "Memory that jobs may take up before enqueues are refused.", nil, nil)
	descPace    = prometheus.NewDesc("retsu_batches_in_flight_limit", "Batches that the leader would now send without waiting for the first to commit.", nil, nil)
	descClock   = prometheus.NewDesc("retsu_clock_offset_seconds", "How far this machine's clock is ahead of the time a majority of nodes agree on.", nil, nil)
	descFires   = prometheus.NewDesc("retsu_schedule_fires_total", "Schedule fires, by outcome.", []string{"schedule", "outcome"}, nil)
	descNext    = prometheus.NewDesc("retsu_schedule_next_timestamp_seconds", "When the schedule next fires.", []string{"schedule"}, nil)
)

func init() {
	for name, help := range map[string]string{
		"enqueued":  "Jobs accepted.",
		"completed": "Jobs acknowledged.",
		"retried":   "Failed attempts that were rescheduled.",
		"dead":      "Jobs moved to the dead-letter queue.",
		"expired":   "Leases that ran out.",
	} {
		descEvents[name] = prometheus.NewDesc("retsu_queue_"+name+"_total", help, queueLabels, nil)
	}
}

func newMetrics(n *Node) *metrics {
	m := &metrics{
		registry: prometheus.NewRegistry(), node: n,
		batchOps: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "retsu_batch_ops", Help: "Operations per Raft log entry.",
			Buckets: prometheus.ExponentialBuckets(1, 2, 12),
		}),
		commit: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "retsu_commit_seconds", Help: "Time to replicate and apply one log entry.",
			Buckets: prometheus.ExponentialBuckets(0.00025, 2, 15),
		}),
	}
	m.registry.MustRegister(m, m.batchOps, m.commit, collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	return m
}

// Registry holds this node's metrics.
func (n *Node) Registry() *prometheus.Registry { return n.metrics.registry }

func (m *metrics) Describe(ch chan<- *prometheus.Desc) {
	prometheus.DescribeByCollect(m, ch)
}

// Collect reads queue totals from the replicated state, so they survive
// restarts and failovers and every node reports the same series.
func (m *metrics) Collect(ch chan<- prometheus.Metric) {
	gauge := func(d *prometheus.Desc, v float64, labels ...string) {
		ch <- prometheus.MustNewConstMetric(d, prometheus.GaugeValue, v, labels...)
	}
	count := func(d *prometheus.Desc, v uint64, labels ...string) {
		ch <- prometheus.MustNewConstMetric(d, prometheus.CounterValue, float64(v), labels...)
	}
	for _, q := range m.node.fsm.Queues() {
		gauge(descJobs, float64(q.Ready), q.Name, "ready")
		gauge(descJobs, float64(q.Scheduled), q.Name, "scheduled")
		gauge(descJobs, float64(q.Leased), q.Name, "leased")
		gauge(descJobs, float64(q.Waiting), q.Name, "waiting")
		gauge(descJobs, float64(q.Dead), q.Name, "dead")
		gauge(descJobs, float64(q.Done), q.Name, "done")
		count(descEvents["enqueued"], q.EnqueuedTotal, q.Name)
		count(descEvents["completed"], q.CompletedTotal, q.Name)
		count(descEvents["retried"], q.RetriedTotal, q.Name)
		count(descEvents["dead"], q.DeadTotal, q.Name)
		count(descEvents["expired"], q.ExpiredTotal, q.Name)
	}
	for _, s := range m.node.fsm.Schedules() {
		count(descFires, s.FiredTotal, s.Name, "fired")
		count(descFires, s.SkippedTotal, s.Name, "skipped")
		gauge(descNext, float64(s.NextMs)/1000, s.Name)
	}
	gauge(descVersion, float64(m.node.fsm.Version()))
	r := m.node.raft
	if r == nil { // registered before Raft starts
		return
	}
	limit, _ := m.node.limits()
	size := m.node.fsm.Size()
	gauge(descBytes, float64(m.node.memory(size, limit)))
	gauge(descStored, float64(size.Payloads))
	if d := m.node.fsm.Disk; d != nil {
		gauge(descDisk, float64(d.Size()))
	}
	leader := 0.0
	if r.State() == raft.Leader {
		leader = 1
	}
	gauge(descLeader, leader)
	gauge(descPace, float64(m.node.pace.inFlight()))
	if free, reserve := m.node.space.get(); reserve > 0 {
		gauge(descFree, float64(free))
		gauge(descReserve, float64(reserve))
	}
	if limit > 0 {
		gauge(descLimit, float64(limit))
	}
	if t, ok := m.node.clock.agreed(); ok {
		gauge(descClock, (m.node.clock.own() + m.node.clock.elapsed() - t).Seconds())
	}
	gauge(descTerm, float64(r.CurrentTerm()))
	gauge(descCommit, float64(r.CommitIndex()))
	gauge(descApplied, float64(r.AppliedIndex()))
}
