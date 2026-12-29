package node

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"path/filepath"
	"sync/atomic"

	"github.com/hashicorp/raft"
	pb "github.com/suka712/retsu/api/retsuv1"
	"github.com/suka712/retsu/internal/fsm"
)

// snapshots stores snapshots as Raft does. Those that this node takes refer to its
// payload files, and get their payloads back on the way to another node.
type snapshots struct {
	*raft.FileSnapshotStore
	dir  string
	disk *fsm.Disk // nil if payloads are always in the snapshot
	fail func(error)
	bad  atomic.Pointer[damagedError]
}

func (s *snapshots) damaged() error {
	if e := s.bad.Load(); e != nil {
		return *e
	}
	return nil
}

// Create also makes the names of the snapshot's files last, which Raft leaves out.
func (s *snapshots) Create(version raft.SnapshotVersion, index, term uint64, members raft.Configuration, membersIndex uint64, trans raft.Transport) (raft.SnapshotSink, error) {
	sink, err := s.FileSnapshotStore.Create(version, index, term, members, membersIndex, trans)
	if err != nil {
		return nil, err
	}
	if err := syncDir(filepath.Join(s.dir, "snapshots", sink.ID()+".tmp")); err != nil {
		sink.Cancel()
		return nil, err
	}
	return sink, nil
}

func (s *snapshots) footer(id string) (*pb.SnapshotFooter, error) {
	return fsm.ReadFooter(filepath.Join(s.dir, "snapshots", id, "state.bin"))
}

func (s *snapshots) Open(id string) (*raft.SnapshotMeta, io.ReadCloser, error) {
	// Raft would fall back on an older snapshot, but the log no longer goes back
	// that far.
	if err := s.damaged(); err != nil {
		return nil, nil, err
	}
	meta, rc, err := s.FileSnapshotStore.Open(id)
	// It may also be gone, replaced by a newer one.
	if err != nil && !errors.As(err, new(*fs.PathError)) {
		s.bad.Store(&damagedError{fmt.Sprintf("snapshot %s cannot be read: %v", id, err)})
		s.fail(s.damaged())
	}
	if err != nil || s.disk == nil {
		return meta, rc, err
	}
	foot, err := s.footer(id)
	if err != nil {
		rc.Close()
		return nil, nil, err
	}
	if foot != nil {
		meta.Size = foot.FullSize
		rc = fsm.StoredSnapshot(rc, s.disk.Files())
	}
	return meta, rc, nil
}

// kept returns the payload files that the snapshots refer to.
func (s *snapshots) kept() (map[uint32]bool, error) {
	metas, err := s.List()
	if err != nil {
		return nil, err
	}
	keep := map[uint32]bool{}
	for _, m := range metas {
		foot, err := s.footer(m.ID)
		if err != nil {
			return nil, err
		}
		for _, id := range foot.GetFiles() {
			keep[id] = true
		}
	}
	return keep, nil
}

// Snapshots is how many snapshots this node has on disk.
func (n *Node) Snapshots() int {
	metas, _ := n.snaps.List()
	return len(metas)
}
