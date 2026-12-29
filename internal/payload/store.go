// Package payload keeps job payloads in files, so that a node need not hold them
// all in memory.
//
// The files belong to one node and are not a log. Until a snapshot refers to a
// payload, the Raft log still has it, so nothing here is flushed before then, and
// whatever no snapshot refers to when a node starts is thrown away.
package payload

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
)

const (
	// DefaultFileSize is how large a file may grow before the next is started.
	DefaultFileSize = 64 << 20

	suffix = ".payloads"
	// Each payload follows a checksum of the rest and its length.
	headerSize = 8
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// Store writes payloads to numbered files. They are only ever added to, and a
// file is deleted once nothing in it is needed.
type Store struct {
	dir string
	max int64

	mu    sync.Mutex
	files map[uint32]*File
	cur   *File // being written; nil if the next write starts a new one
	last  uint32
	dirty map[*File]struct{} // written since the last Sync
	added bool               // files were created since then
	buf   []byte
}

// File stays readable for as long as anyone has it, even once it is deleted.
type File struct {
	id   uint32
	f    *os.File
	size int64        // guarded by Store.mu
	live atomic.Int64 // bytes in use by the current state
}

// Ref is where a payload is. The zero Ref is nowhere.
type Ref struct {
	file   *File
	offset uint32
	length uint32
}

// Open uses the files in dir that keep has, and deletes the others.
func Open(dir string, fileSize int64, keep map[uint32]bool) (*Store, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	s := &Store{dir: dir, max: fileSize, files: map[uint32]*File{}, dirty: map[*File]struct{}{}}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	for _, e := range entries {
		name, ok := strings.CutSuffix(e.Name(), suffix)
		n, err := strconv.ParseUint(name, 10, 32)
		if !ok || err != nil {
			continue // not ours
		}
		id := uint32(n)
		s.last = max(s.last, id)
		if !keep[id] {
			if err := os.Remove(s.path(id)); err != nil {
				return nil, err
			}
			continue
		}
		f, err := os.Open(s.path(id))
		if err != nil {
			return nil, err
		}
		info, err := f.Stat()
		if err != nil {
			return nil, err
		}
		s.files[id] = &File{id: id, f: f, size: info.Size()}
	}
	return s, nil
}

func (s *Store) path(id uint32) string {
	return filepath.Join(s.dir, fmt.Sprintf("%010d%s", id, suffix))
}

// Append writes payloads and returns where each one is. They count as in use
// until released.
func (s *Store) Append(payloads [][]byte) ([]Ref, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	refs := make([]Ref, 0, len(payloads))
	for len(payloads) > 0 {
		if s.cur == nil || s.cur.size >= s.max {
			if err := s.start(); err != nil {
				return refs, err
			}
		}
		f := s.cur
		b, at := s.buf[:0], len(refs)
		for len(payloads) > 0 && f.size+int64(len(b)) < s.max {
			p := payloads[0]
			payloads = payloads[1:]
			refs = append(refs, Ref{file: f, offset: uint32(f.size) + uint32(len(b)), length: uint32(len(p))})
			head := len(b)
			b = binary.LittleEndian.AppendUint32(b, 0)
			b = binary.LittleEndian.AppendUint32(b, uint32(len(p)))
			b = append(b, p...)
			binary.LittleEndian.PutUint32(b[head:], crc32.Checksum(b[head+4:], castagnoli))
		}
		if cap(b) <= 4<<20 {
			s.buf = b
		}
		if _, err := f.f.WriteAt(b, f.size); err != nil {
			// What is in the file now is anyone's guess, so leave it be.
			s.cur = nil
			return refs[:at], err
		}
		f.size += int64(len(b))
		s.dirty[f] = struct{}{}
		for _, r := range refs[at:] {
			f.live.Add(int64(r.length))
		}
	}
	return refs, nil
}

func (s *Store) start() error {
	f, err := os.OpenFile(s.path(s.last+1), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	s.last++
	s.cur = &File{id: s.last, f: f}
	s.files[s.last] = s.cur
	s.added = true
	return nil
}

// Sync flushes what was written. After an error the payloads written since the
// last Sync may be lost, even if a later one succeeds.
func (s *Store) Sync() error {
	s.mu.Lock()
	dirty, added := s.dirty, s.added
	s.dirty, s.added = map[*File]struct{}{}, false
	s.mu.Unlock()
	for f := range dirty {
		if err := f.f.Sync(); err != nil {
			return err
		}
	}
	if !added {
		return nil
	}
	d, err := os.Open(s.dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// Sparse returns files that are mostly no longer in use, up to budget bytes that
// still are. Once those are written elsewhere, the files can go.
func (s *Store) Sparse(budget int64) map[*File]bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := map[*File]bool{}
	for _, f := range s.files {
		if live := f.live.Load(); f != s.cur && live < f.size/2 && live <= budget {
			budget -= live
			out[f] = true
		}
	}
	return out
}

// Sweep deletes the files that are neither in use nor in keep.
func (s *Store) Sweep(keep map[uint32]bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	var errs []error
	for id, f := range s.files {
		if f == s.cur || keep[id] || f.live.Load() > 0 {
			continue
		}
		if err := os.Remove(s.path(id)); err != nil && !errors.Is(err, fs.ErrNotExist) {
			errs = append(errs, err)
			continue
		}
		delete(s.files, id) // closed once the last reader lets go of it
		delete(s.dirty, f)
	}
	return errors.Join(errs...)
}

// Size is how much disk the files take up.
func (s *Store) Size() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := int64(0)
	for _, f := range s.files {
		n += f.size
	}
	return n
}

// Files returns every file by number, for use with At.
func (s *Store) Files() map[uint32]*File {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[uint32]*File, len(s.files))
	for id, f := range s.files {
		out[id] = f
	}
	return out
}

// Live is how many bytes of payloads are in use.
func (f *File) Live() int64 { return f.live.Load() }

// At refers to a payload written earlier. It does not count as in use until
// retained.
func (f *File) At(offset, length uint32) Ref { return Ref{f, offset, length} }

// Location is what At needs to find the payload again.
func (r Ref) Location() (file, offset, length uint32) { return r.file.id, r.offset, r.length }

func (r Ref) IsZero() bool { return r.file == nil }
func (r Ref) File() *File  { return r.file }
func (r Ref) Len() int     { return int(r.length) }

func (r Ref) Retain() { r.file.live.Add(int64(r.length)) }

// Release says that the current state no longer needs the payload.
func (r Ref) Release() { r.file.live.Add(-int64(r.length)) }

// ErrDamaged means that a payload is not what was written.
var ErrDamaged = errors.New("the payload is damaged")

// Read returns the payload, or an error if it is not what was written.
func (r Ref) Read() ([]byte, error) {
	b := make([]byte, headerSize+int(r.length))
	if _, err := r.file.f.ReadAt(b, int64(r.offset)); err != nil {
		return nil, fmt.Errorf("payload file %d at %d: %w", r.file.id, r.offset, err)
	}
	if binary.LittleEndian.Uint32(b) != crc32.Checksum(b[4:], castagnoli) || binary.LittleEndian.Uint32(b[4:]) != r.length {
		return nil, fmt.Errorf("payload file %d at %d: %w", r.file.id, r.offset, ErrDamaged)
	}
	return b[headerSize:], nil
}

// Close closes the files. Nothing may be read from them afterwards.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	var errs []error
	for _, f := range s.files {
		errs = append(errs, f.f.Close())
	}
	s.files, s.cur = map[uint32]*File{}, nil
	return errors.Join(errs...)
}
