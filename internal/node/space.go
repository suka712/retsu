package node

import (
	"sync"
	"time"
)

// maxReserve is the free disk below which a node wants no more jobs, or a twentieth
// of the disk if that is less. What is left lets the jobs that are there finish, as
// that too has to be logged.
const maxReserve = 1 << 30

// space knows how much disk is left, as of the last second.
type space struct {
	measure func() (free, total int64)

	mu            sync.Mutex
	at            time.Time
	free, reserve int64
}

func newSpace(cfg *Config) *space {
	if cfg.DiskSpace != nil {
		return &space{measure: cfg.DiskSpace}
	}
	dir := cfg.DataDir
	return &space{measure: func() (int64, int64) { return diskSpace(dir) }}
}

// get returns a reserve of 0 if the space is not known.
func (s *space) get() (free, reserve int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if time.Since(s.at) >= time.Second {
		var total int64
		s.free, total = s.measure()
		s.reserve, s.at = min(total/20, maxReserve), time.Now()
	}
	return s.free, s.reserve
}

func (s *space) low() bool {
	free, reserve := s.get()
	return free < reserve
}
