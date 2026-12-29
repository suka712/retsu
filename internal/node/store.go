package node

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/hashicorp/raft"
	wal "github.com/hashicorp/raft-wal"
)

// logStore is raft-wal, except that it stops the node when the log fails or turns out
// to be damaged. Going on could cost the cluster entries that this node has confirmed.
//
// A failed write is final for raft-wal: if a truncation runs out of disk space, every
// later truncation and append fails too, even once space is free. Such a node would
// keep voting while never able to hold another entry. Reopening the log recovers it
// with nothing lost, so the node must be restarted.
//
// Damage is what raft-wal leaves to the file system to notice. It does not check an
// entry that it reads, and one that makes no sense while it looks for the end of the
// log is taken to be the end. A changed bit where it keeps Raft's term and vote can
// make those seem never to have been set. So here entries carry a checksum, and a
// witness in a file of its own knows how far the log went and what the vote was.
type logStore struct {
	*wal.WAL
	once   sync.Once
	fail   func(error)
	stored func(time.Duration) // told how long each append took

	mu      sync.Mutex
	file    *os.File
	witness witness
}

// witness is what is known to have been written. After a power failure it may be out
// of date, but only by being behind.
type witness struct {
	last      uint64 // entry of the log
	term      uint64
	voteTerm  uint64
	candidate string // empty if not known
}

// Raft's names for what it stores.
const (
	keyTerm      = "CurrentTerm"
	keyVoteTerm  = "LastVoteTerm"
	keyCandidate = "LastVoteCand"
)

// damagedError means that files are not as this node wrote them.
type damagedError struct{ what string }

func (e damagedError) Error() string {
	return e.what + ". The disk may be failing. The other nodes have everything, " +
		"so remove this one from the cluster, delete its data and add it again"
}

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

func syncDir(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	return errors.Join(f.Sync(), f.Close())
}

// prepare creates what goes into the data directory and returns the witness. It makes
// sure that all of it stays there. Were a node to lose its log in a power failure, it
// would take itself for new and could vote a second time.
func prepare(dataDir string) (*os.File, error) {
	_, err := os.Stat(dataDir)
	created := errors.Is(err, fs.ErrNotExist)
	for _, name := range []string{"wal", "snapshots", "payloads"} {
		if err := os.MkdirAll(filepath.Join(dataDir, name), 0o700); err != nil {
			return nil, err
		}
	}
	f, err := os.OpenFile(filepath.Join(dataDir, "witness"), os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, err
	}
	err = syncDir(dataDir)
	if err == nil && created {
		err = syncDir(filepath.Dir(filepath.Clean(dataDir)))
	}
	if err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}

func openLog(dataDir string, segmentSize int, logger hclog.Logger) (*logStore, error) {
	file, err := prepare(dataDir)
	if err != nil {
		return nil, err
	}
	dir := filepath.Join(dataDir, "wal")
	if err := finishSealing(dir); err != nil {
		file.Close()
		return nil, err
	}
	w, err := wal.Open(dir, wal.WithLogger(logger), wal.WithSegmentSize(segmentSize))
	if err != nil {
		file.Close()
		return nil, err
	}
	s := &logStore{WAL: w, file: file}
	s.witness.read(file)
	return s, nil
}

func (s *logStore) Close() error { return errors.Join(s.WAL.Close(), s.file.Close()) }

// witnessSize is within one sector, which a disk writes in full or not at all.
const witnessSize = 512

// read leaves w empty if the file is new or cannot be trusted.
func (w *witness) read(f *os.File) {
	b := make([]byte, witnessSize)
	if _, err := f.ReadAt(b, 0); err != nil || crc32.Checksum(b[4:], castagnoli) != binary.LittleEndian.Uint32(b) {
		return
	}
	w.last = binary.LittleEndian.Uint64(b[4:])
	w.term = binary.LittleEndian.Uint64(b[12:])
	w.voteTerm = binary.LittleEndian.Uint64(b[20:])
	w.candidate = string(b[29 : 29+int(b[28])])
}

func (w *witness) write(f *os.File) error {
	b := make([]byte, witnessSize)
	binary.LittleEndian.PutUint64(b[4:], w.last)
	binary.LittleEndian.PutUint64(b[12:], w.term)
	binary.LittleEndian.PutUint64(b[20:], w.voteTerm)
	if len(w.candidate) < 256 {
		b[28] = byte(len(w.candidate))
		copy(b[29:], w.candidate)
	}
	binary.LittleEndian.PutUint32(b, crc32.Checksum(b[4:], castagnoli))
	_, err := f.WriteAt(b, 0)
	return err
}

// verify reads the log from the entry after a snapshot, which is what Raft is about
// to do too, but without giving a reason when it cannot.
func (s *logStore) verify(snapshot uint64) error {
	first, err := s.FirstIndex()
	if err != nil {
		return err
	}
	last, err := s.LastIndex()
	if err != nil {
		return err
	}
	if first > snapshot+1 {
		return damagedError{fmt.Sprintf("the log starts at entry %d but the last good snapshot ends at %d", first, snapshot)}
	}
	w := &s.witness
	if last < w.last {
		return damagedError{fmt.Sprintf("the log can be read up to entry %d but went on to %d", last, w.last)}
	}
	term, err1 := s.GetUint64([]byte(keyTerm))
	voteTerm, err2 := s.GetUint64([]byte(keyVoteTerm))
	candidate, err3 := s.Get([]byte(keyCandidate))
	if err := errors.Join(err1, err2, err3); err != nil {
		return err
	}
	if term < w.term || voteTerm < w.voteTerm || voteTerm == w.voteTerm && w.candidate != "" && w.candidate != string(candidate) {
		return damagedError{fmt.Sprintf("this node was in term %d and voted for %q in %d, but its files say %d, %q and %d",
			w.term, w.candidate, w.voteTerm, term, candidate, voteTerm)}
	}
	for i := max(first, snapshot+1); i <= last; i++ {
		if err := s.read(i, &raft.Log{}); err != nil {
			return err
		}
	}
	return nil
}

func sum(l *raft.Log) []byte {
	b := binary.LittleEndian.AppendUint64(make([]byte, 0, 17), l.Index)
	b = append(binary.LittleEndian.AppendUint64(b, l.Term), byte(l.Type))
	return binary.LittleEndian.AppendUint32(nil, crc32.Update(crc32.Checksum(b, castagnoli), castagnoli, l.Data))
}

func (s *logStore) read(index uint64, l *raft.Log) error {
	err := s.WAL.GetLog(index, l)
	switch {
	case errors.Is(err, wal.ErrNotFound):
		return err
	case err != nil:
		return damagedError{fmt.Sprintf("entry %d of the log cannot be read: %v", index, err)}
	// Those from before there were checksums have none.
	case l.Index != index || len(l.Extensions) > 0 && string(l.Extensions) != string(sum(l)):
		return damagedError{fmt.Sprintf("entry %d of the log is damaged", index)}
	}
	return nil
}

func (s *logStore) GetLog(index uint64, l *raft.Log) error {
	err := s.read(index, l)
	if errors.As(err, new(damagedError)) {
		return s.check(err)
	}
	return err
}

func (s *logStore) check(err error) error {
	if err != nil {
		s.once.Do(func() { s.fail(err) })
	}
	return err
}

func (s *logStore) StoreLog(l *raft.Log) error { return s.StoreLogs([]*raft.Log{l}) }

func (s *logStore) StoreLogs(ls []*raft.Log) error {
	if len(ls) == 0 {
		return nil
	}
	start := time.Now()
	with := make([]*raft.Log, len(ls))
	for i, l := range ls {
		if with[i] = l; len(l.Extensions) == 0 { // a leader's are there already
			c := *l
			c.Extensions = sum(l)
			with[i] = &c
		}
	}
	err := s.check(s.WAL.StoreLogs(with))
	s.stored(time.Since(start))
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.witness.last = ls[len(ls)-1].Index
	return s.check(s.witness.write(s.file))
}

func (s *logStore) DeleteRange(min, max uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if last, err := s.LastIndex(); err != nil {
		return s.check(err)
	} else if max >= last {
		// Raft takes back entries at the end. The witness has to know of it first, or
		// after a power failure they would seem to be missing.
		first, err := s.FirstIndex()
		if err != nil {
			return s.check(err)
		}
		s.witness.last = min - 1
		if min <= first {
			s.witness.last = 0
		}
		if err := errors.Join(s.witness.write(s.file), s.file.Sync()); err != nil {
			return s.check(err)
		}
	}
	return s.check(s.WAL.DeleteRange(min, max))
}

func (s *logStore) Set(k, v []byte) error {
	if err := s.WAL.Set(k, v); err != nil {
		return s.check(err)
	}
	return s.attest(func(w *witness) {
		if string(k) == keyCandidate {
			w.candidate = string(v)
		}
	})
}

func (s *logStore) SetUint64(k []byte, v uint64) error {
	if err := s.WAL.SetUint64(k, v); err != nil {
		return s.check(err)
	}
	return s.attest(func(w *witness) {
		switch string(k) {
		case keyTerm:
			w.term = v
		case keyVoteTerm:
			w.voteTerm, w.candidate = v, "" // which comes next
		}
	})
}

func (s *logStore) attest(change func(*witness)) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	change(&s.witness)
	return s.check(errors.Join(s.witness.write(s.file), s.file.Sync()))
}
