package fsm

import (
	pb "github.com/suka712/retsu/api/retsuv1"
	"google.golang.org/protobuf/proto"
)

// session remembers replies so that a request retried after a timeout or
// failover, which may already have been committed, is applied only once.
type session struct {
	timer
	ackBelow uint64
	replies  map[uint64]proto.Message
}

// once applies a request unless it was applied before. One that failed changed
// nothing, so it is not remembered and may be tried again.
func (f *FSM) once(s *pb.Session, do func() Result) Result {
	if s.GetClientId() == 0 {
		return do()
	}
	ss := f.sessions[s.ClientId]
	if ss == nil {
		ss = &session{timer: timer{id: s.ClientId}, replies: map[uint64]proto.Message{}}
		f.sessions[s.ClientId] = ss
	}
	f.sessionTimers.set(ss, f.now+SessionTTLMs)
	if s.Seq < ss.ackBelow {
		return Result{Err: ErrStaleSession}
	}
	if s.AckBelow > ss.ackBelow {
		ss.forgetBelow(s.AckBelow)
	}
	if m, ok := ss.replies[s.Seq]; ok {
		return Result{Msg: m}
	}
	r := do()
	if r.Err == nil {
		ss.replies[s.Seq] = r.Msg
	}
	return r
}

func (s *session) forgetBelow(n uint64) {
	if n-s.ackBelow <= uint64(len(s.replies)) {
		for seq := s.ackBelow; seq < n; seq++ {
			delete(s.replies, seq)
		}
	} else {
		for seq := range s.replies {
			if seq < n {
				delete(s.replies, seq)
			}
		}
	}
	s.ackBelow = n
}
