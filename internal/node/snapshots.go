package node

import (
	"io"
	"path/filepath"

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
}

func (s *snapshots) footer(id string) (*pb.SnapshotFooter, error) {
	return fsm.ReadFooter(filepath.Join(s.dir, "snapshots", id, "state.bin"))
}

func (s *snapshots) Open(id string) (*raft.SnapshotMeta, io.ReadCloser, error) {
	meta, rc, err := s.FileSnapshotStore.Open(id)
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
