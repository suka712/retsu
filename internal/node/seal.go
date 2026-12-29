package node

import (
	"encoding/binary"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"time"

	walfs "github.com/hashicorp/raft-wal/fs"
	"github.com/hashicorp/raft-wal/metadb"
	"github.com/hashicorp/raft-wal/segment"
	"github.com/hashicorp/raft-wal/types"
)

// finishSealing finishes what raft-wal does when a file of the log is full, if the node
// was stopped halfway. raft-wal ends the file with an index and only then notes in its
// metadata that there is a next one. In between, it would open the log again but refuse
// every write to it, each time.
func finishSealing(dir string) error {
	if _, err := os.Stat(filepath.Join(dir, metadb.FileName)); errors.Is(err, fs.ErrNotExist) {
		return nil // a new log
	}
	var db metadb.BoltMetaDB
	state, err := db.Load(dir)
	if err != nil {
		return err
	}
	defer db.Close()
	if len(state.Segments) == 0 {
		return nil
	}
	tail := &state.Segments[len(state.Segments)-1]
	if !tail.SealTime.IsZero() {
		return nil
	}
	w, err := segment.NewFiler(dir, walfs.New()).RecoverTail(*tail)
	if errors.Is(err, fs.ErrNotExist) {
		return nil // which raft-wal knows how to handle
	} else if err != nil {
		return err
	}
	defer w.Close()
	sealed, index, err := w.Sealed()
	if err != nil || !sealed {
		return err
	}

	// The index has 4 bytes for each entry, after a header with its length.
	const headerSize = 8
	f, err := os.OpenFile(filepath.Join(dir, segment.FileName(*tail)), os.O_RDWR, 0)
	if err != nil {
		return err
	}
	defer f.Close()
	header := make([]byte, headerSize)
	if _, err := f.ReadAt(header, int64(index)-headerSize); err != nil {
		return err
	}
	last := w.LastIndex()
	if last-tail.BaseIndex+1 != uint64(binary.LittleEndian.Uint32(header[4:])/4) {
		// The write that this was part of never finished, so the file is not full.
		// Without the index raft-wal sees that too.
		if _, err := f.WriteAt(make([]byte, headerSize), int64(index)-headerSize); err != nil {
			return err
		}
		return f.Sync()
	}
	now := time.Now()
	tail.SealTime, tail.MaxIndex, tail.IndexStart = now, last, index
	state.Segments = append(state.Segments, types.SegmentInfo{
		ID: state.NextSegmentID, BaseIndex: last + 1, MinIndex: last + 1, Codec: tail.Codec, SizeLimit: tail.SizeLimit, CreateTime: now,
	})
	state.NextSegmentID++
	return db.CommitState(state)
}
