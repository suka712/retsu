package fsm

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"slices"

	"github.com/hashicorp/raft"
	pb "github.com/suka712/retsu/api/retsuv1"
	"github.com/suka712/retsu/internal/payload"
	"google.golang.org/protobuf/encoding/protodelim"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// A snapshot is a stream of records. One that a node keeps for itself may say where
// a payload is instead of repeating it, and then ends with a footer.

// footerMark ends a snapshot that has a footer. Before it is the footer's length.
const footerMark = "retsu\x00\xf2\x01"

type recordWriter struct {
	w     *bufio.Writer
	buf   []byte // the record being written
	one   []byte // a part of it
	count uint64
	full  int64 // length with all payloads in place
	files map[uint32]bool
}

func newRecordWriter(w io.Writer) *recordWriter {
	return &recordWriter{w: bufio.NewWriterSize(w, 1<<20), files: map[uint32]bool{}}
}

func (w *recordWriter) put(r *pb.SnapshotRecord) (err error) {
	if w.buf, err = (proto.MarshalOptions{}).MarshalAppend(w.buf[:0], r); err != nil {
		return err
	}
	w.full += int64(protowire.SizeBytes(len(w.buf)))
	return w.flush()
}

// flush writes the record in buf.
func (w *recordWriter) flush() error {
	w.count++
	w.one = protowire.AppendVarint(w.one[:0], uint64(len(w.buf)))
	if _, err := w.w.Write(w.one); err != nil {
		return err
	}
	_, err := w.w.Write(w.buf)
	return err
}

func (w *recordWriter) key(u *unique) error { return w.put(u.record()) }

// job writes a job, after the unique key that it holds. Jobs are nearly all of a
// snapshot, so unlike other records they are encoded by hand, which is several
// times faster.
func (w *recordWriter) job(j *job) error {
	if j.uniq != nil {
		if err := w.key(j.uniq); err != nil {
			return err
		}
	}
	w.one = appendJob(w.one[:0], j)
	bare := len(w.one)
	b := protowire.AppendTag(w.buf[:0], recordJob, protowire.BytesType)
	b = protowire.AppendBytes(b, w.one)
	if j.state == pb.JobState_JOB_STATE_READY {
		b = appendUint(b, recordOrder, j.order)
	}
	size := len(b) // as other nodes will get it, once the payload is back in
	if !j.ref.IsZero() {
		file, offset, length := j.ref.Location()
		w.files[file] = true
		whole := bare + protowire.SizeTag(jobPayload) + protowire.SizeBytes(int(length))
		size += protowire.SizeBytes(whole) - protowire.SizeBytes(bare)

		w.one = appendUint(w.one[:0], 1, uint64(file))
		w.one = appendUint(w.one, 2, uint64(offset))
		w.one = appendUint(w.one, 3, uint64(length))
		b = protowire.AppendTag(b, recordStored, protowire.BytesType)
		b = protowire.AppendBytes(b, w.one)
	}
	w.buf = b
	w.full += int64(protowire.SizeBytes(size))
	return w.flush()
}

// Field numbers in raft.proto and retsu.proto.
const (
	recordJob    = 3
	recordOrder  = 9
	recordStored = 10
	jobPayload   = 4
)

// appendJob encodes what j.proto returns, less a payload that is on disk.
func appendJob(b []byte, j *job) []byte {
	b = appendUint(b, 1, j.id)
	b = appendString(b, 2, j.q.name)
	b = appendString(b, 3, j.kind)
	if j.ref.IsZero() {
		b = appendString(b, jobPayload, j.payload)
	}
	b = appendUint(b, 5, uint64(j.priority))
	b = appendUint(b, 6, uint64(j.state))
	b = appendUint(b, 7, uint64(j.attempt))
	b = appendUint(b, 8, uint64(j.maxAttempts))
	b = appendUint(b, 9, uint64(j.enqueuedAt))
	switch {
	case j.pos != 0:
		b = appendUint(b, 10, uint64(j.at))
	case j.state == pb.JobState_JOB_STATE_WAITING:
		b = appendUint(b, 10, uint64(j.links.notBefore))
	}
	b = appendString(b, 11, j.lastError)
	b = appendString(b, 12, j.worker)
	b = appendUint(b, 13, j.token)
	if j.uniq != nil {
		b = appendString(b, 14, j.uniq.key)
	}
	b = appendString(b, 15, j.schedule)
	if l := j.links; l != nil {
		b = appendIDs(b, 16, l.after)
		b = appendIDs(b, 17, l.pending)
		b = appendUint(b, 18, uint64(l.whenDead))
	}
	return b
}

func appendIDs(b []byte, field protowire.Number, ids []uint64) []byte {
	var all []byte
	for _, id := range ids {
		all = protowire.AppendVarint(all, id)
	}
	return appendString(b, field, all)
}

func appendUint(b []byte, field protowire.Number, v uint64) []byte {
	if v == 0 {
		return b
	}
	return protowire.AppendVarint(protowire.AppendTag(b, field, protowire.VarintType), v)
}

func appendString[T string | []byte](b []byte, field protowire.Number, v T) []byte {
	if len(v) == 0 {
		return b
	}
	b = protowire.AppendVarint(protowire.AppendTag(b, field, protowire.BytesType), uint64(len(v)))
	return append(b, v...)
}

// finish ends the snapshot. With payloads on d, it flushes those first.
func (w *recordWriter) finish(d *Disk) error {
	if err := w.put(&pb.SnapshotRecord{Record: &pb.SnapshotRecord_EndCount{EndCount: w.count}}); err != nil {
		return err
	}
	if d != nil {
		if err := d.Sync(); err != nil {
			d.Fail(err)
			return err
		}
		b, err := proto.Marshal(&pb.SnapshotFooter{FullSize: w.full, Files: slices.Sorted(maps.Keys(w.files))})
		if err != nil {
			return err
		}
		b = binary.LittleEndian.AppendUint32(b, uint32(len(b)))
		if _, err := w.w.Write(append(b, footerMark...)); err != nil {
			return err
		}
	}
	return w.w.Flush()
}

func readRecord(r *bufio.Reader, rec *pb.SnapshotRecord) error {
	err := protodelim.UnmarshalOptions{MaxSize: -1}.UnmarshalFrom(r, rec)
	if errors.Is(err, io.EOF) {
		err = io.ErrUnexpectedEOF
	}
	return err
}

// ReadFooter returns the footer of a snapshot file, or nil if it has none and so
// holds all of its payloads.
func ReadFooter(path string) (*pb.SnapshotFooter, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	end := make([]byte, 4+len(footerMark))
	at := info.Size() - int64(len(end))
	if at < 0 {
		return nil, nil
	}
	if _, err := f.ReadAt(end, at); err != nil {
		return nil, err
	}
	if string(end[4:]) != footerMark {
		return nil, nil
	}
	b := make([]byte, min(int64(binary.LittleEndian.Uint32(end)), at))
	if _, err := f.ReadAt(b, at-int64(len(b))); err != nil {
		return nil, err
	}
	foot := &pb.SnapshotFooter{}
	if err := proto.Unmarshal(b, foot); err != nil {
		return nil, fmt.Errorf("snapshot footer: %w", err)
	}
	return foot, nil
}

// StoredSnapshot opens a snapshot with a footer. Read as a stream, it has its
// payloads in place, for sending to another node. Restore instead sees that they
// are already on this one's disk.
func StoredSnapshot(rc io.ReadCloser, files map[uint32]*payload.File) io.ReadCloser {
	return &stored{src: rc, r: bufio.NewReaderSize(rc, 1<<20), files: files}
}

type stored struct {
	src   io.Closer
	r     *bufio.Reader
	files map[uint32]*payload.File
	buf   []byte
	next  []byte // the part of buf yet to be read
	ended bool
}

func (s *stored) Close() error { return s.src.Close() }

func (s *stored) Read(p []byte) (int, error) {
	for len(s.next) == 0 {
		if s.ended {
			return 0, io.EOF
		}
		if err := s.fill(); err != nil {
			return 0, err
		}
	}
	n := copy(p, s.next)
	s.next = s.next[n:]
	return n, nil
}

func (s *stored) fill() error {
	var rec pb.SnapshotRecord
	if err := readRecord(s.r, &rec); err != nil {
		return err
	}
	if at := rec.Stored; at != nil {
		file := s.files[at.File]
		if file == nil {
			return fmt.Errorf("payload file %d is missing", at.File)
		}
		p, err := file.At(at.Offset, at.Length).Read()
		if err != nil {
			return err
		}
		rec.GetJob().Payload, rec.Stored = p, nil
	}
	_, s.ended = rec.Record.(*pb.SnapshotRecord_EndCount)
	s.buf = protowire.AppendVarint(s.buf[:0], uint64(proto.Size(&rec)))
	var err error
	s.buf, err = proto.MarshalOptions{}.MarshalAppend(s.buf, &rec)
	s.next = s.buf
	return err
}

// storedSnapshot finds the stored snapshot inside what Raft hands to Restore.
func storedSnapshot(rc io.ReadCloser) *stored {
	for {
		switch x := rc.(type) {
		case *stored:
			return x
		case raft.ReadCloserWrapper:
			rc = x.WrappedReadCloser()
		default:
			return nil
		}
	}
}
