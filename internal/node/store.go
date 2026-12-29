package node

import (
	"sync"
	"time"

	"github.com/hashicorp/raft"
	wal "github.com/hashicorp/raft-wal"
)

// failStop reports the first failed write to the log. raft-wal cannot continue
// after one: if a truncation runs out of disk space, every later truncation
// and append fails too, even once space is free. Such a node would keep voting
// while never able to hold another entry, and a few of them cost the cluster
// its majority. Reopening the log recovers it with nothing lost, so the node
// must be restarted.
type failStop struct {
	*wal.WAL
	once   sync.Once
	fail   func(error)
	stored func(time.Duration) // told how long each append took
}

func (s *failStop) check(err error) error {
	if err != nil {
		s.once.Do(func() { s.fail(err) })
	}
	return err
}

func (s *failStop) StoreLog(l *raft.Log) error { return s.check(s.WAL.StoreLog(l)) }
func (s *failStop) StoreLogs(ls []*raft.Log) error {
	start := time.Now()
	err := s.check(s.WAL.StoreLogs(ls))
	s.stored(time.Since(start))
	return err
}
func (s *failStop) DeleteRange(min, max uint64) error { return s.check(s.WAL.DeleteRange(min, max)) }
func (s *failStop) Set(k, v []byte) error             { return s.check(s.WAL.Set(k, v)) }
func (s *failStop) SetUint64(k []byte, v uint64) error {
	return s.check(s.WAL.SetUint64(k, v))
}
