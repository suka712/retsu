package fsm

import pb "github.com/suka712/retsu/api/retsuv1"

// Version is the newest cluster version this build can run. A cluster runs at
// the highest version that every member supports, so that during a rolling
// upgrade nothing is logged that an older member would not understand.
//
//	0  before nodes told each other their version
//	1  set_version, delete_queue, QueueConfig.max_jobs; the leader writes the
//	   time that a majority agrees on
//	2  snapshots give the order of ready jobs, and payloads may be left on disk
//	3  QueueConfig.rate_jobs and weights
//	4  NewJob.after and after_index, QueueConfig.done_retention_ms
const Version = 4

// Needs returns the cluster version that op needs.
func Needs(op *pb.Op) uint32 {
	switch o := op.Op.(type) {
	case *pb.Op_SetVersion, *pb.Op_DeleteQueue:
		return 1
	case *pb.Op_Enqueue:
		for _, j := range o.Enqueue.Jobs {
			if len(j.GetAfter())+len(j.GetAfterIndex()) > 0 {
				return 4
			}
		}
	case *pb.Op_PutQueue:
		switch c := o.PutQueue.Config; {
		case c.GetDoneRetentionMs() > 0:
			return 4
		case c.GetRateJobs() > 0 || len(c.GetWeights()) > 0:
			return 3
		case c.GetMaxJobs() > 0:
			return 1
		}
	}
	return 0
}

// Version is the version the cluster runs at.
func (f *FSM) Version() uint32 {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.version
}
