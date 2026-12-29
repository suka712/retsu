package fsm

import (
	"testing"

	pb "github.com/suka712/retsu/api/retsuv1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// Job records are encoded by hand. This compares them with the real encoder, for a
// job with every field that there is.
func TestHandEncodedJob(t *testing.T) {
	q := &queue{name: "q"}
	j := &job{
		timer: timer{id: 1, at: -2, pos: 3}, q: q, kind: "kind", payload: []byte("payload"),
		uniq: &unique{q: q, key: "key"}, lastError: "error", worker: "worker", schedule: "schedule",
		enqueuedAt: 1 << 40, token: 1<<64 - 1, attempt: 5, maxAttempts: 6, priority: 7, state: pb.JobState_JOB_STATE_LEASED,
		links: &links{after: []uint64{300, 2, 1}, pending: []uint64{2, 300}, whenDead: pb.WhenDead_WHEN_DEAD_RUN},
	}
	waiting := &job{timer: timer{id: 9}, q: q, state: pb.JobState_JOB_STATE_WAITING, links: &links{after: []uint64{4}, pending: []uint64{4}, notBefore: 77}}
	want := j.proto()
	fields := want.ProtoReflect().Descriptor().Fields()
	for i := range fields.Len() {
		if f := fields.Get(i); f.Name() != "result" && !want.ProtoReflect().Has(f) {
			t.Errorf("give the job in this test a %s, and check that appendJob writes it", f.Name())
		}
	}
	for _, j := range []*job{j, waiting, {timer: timer{id: 9}, q: q}} {
		var got pb.Job
		if err := proto.Unmarshal(appendJob(nil, j), &got); err != nil || !proto.Equal(&got, j.proto()) {
			t.Errorf("encoded %v as %v, %v", j.proto(), &got, err)
		}
	}
	record := (&pb.SnapshotRecord{}).ProtoReflect().Descriptor().Fields()
	for name, number := range map[protoreflect.Name]protoreflect.FieldNumber{"job": recordJob, "order": recordOrder, "stored": recordStored} {
		if got := record.ByName(name).Number(); got != number {
			t.Errorf("%s is field %d, not %d", name, got, number)
		}
	}
}
