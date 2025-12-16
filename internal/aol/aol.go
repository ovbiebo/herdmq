// Package aol implements a durable append-only log with segment rotation.
// Records are framed as: [4 bytes length][4 bytes crc32][N bytes payload].
// Segments are files named "<baseOffset>.seg" where baseOffset is the
// byte offset of the first record in that segment.
package aol

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
)

const (
	segmentSuffix   = ".seg"
	lenHeaderSize   = 4
	crcSize         = 4
	frameHeaderSize = lenHeaderSize + crcSize
)

var (
	ErrNotFound    = errors.New("record not found")
	ErrCorrupted   = errors.New("record corrupted (crc mismatch)")
	ErrClosed      = errors.New("log closed")
	ErrInvalidRead = errors.New("invalid read position")
	ErrEmptyLog    = errors.New("log empty")
	ErrBadArgument = errors.New("bad argument")
)

type Options struct {
	MaxSegBytes int64
}

// Log is the append-only log.
type Log struct {
	dir     string
	options Options
	mu      sync.RWMutex // guards below fields
	// segments are sorted by baseOffset ascending
	segments []*segment
	cur      *segment // shortcut to last segment
	closed   bool
}

// segment is a file representing a range of bytes; baseOffset is the absolute
// byte offset of the first record in the file.
type segment struct {
	baseOffset uint64
	file       *os.File
	size       int64 // cached size
	path       string
}

// New creates or loads a log at directory path.
// It will create the directory if missing.
func New(dir string, opts Options) (*Log, error) {
	if dir == "" {
		return nil, ErrBadArgument
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	aol := &Log{
		dir:     dir,
		options: opts,
	}
	if err := aol.loadSegments(); err != nil {
		return nil, err
	}
	// if no segment found, create the first one at offset 0
	if len(aol.segments) == 0 {
		seg, err := aol.createSegment(0)
		if err != nil {
			return nil, err
		}
		aol.segments = []*segment{seg}
		aol.cur = seg
	} else {
		for _, seg := range aol.segments {
			if err := aol.recoverSegment(seg); err != nil {
				return nil, err
			}
			// update cached size
			info, _ := seg.file.Stat()
			seg.size = info.Size()
		}
		aol.cur = aol.segments[len(aol.segments)-1]
	}
	return aol, nil
}

// Append adds payload to the log, returning the absolute byte position where
// the frame header starts (so a caller can read it back). Append is durable:
// it writes and fsyncs the segment file (and directory sync).
func (l *Log) Append(payload []byte) (pos uint64, err error) {
	if payload == nil {
		return 0, ErrBadArgument
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return 0, ErrClosed
	}
	// rotate if needed
	if l.cur.size+int64(frameHeaderSize+len(payload)) > l.options.MaxSegBytes {
		if err := l.unsafeRotate(); err != nil {
			return 0, err
		}
	}
	// compute position: baseOffset + current size
	pos = l.cur.baseOffset + uint64(l.cur.size)
	// write length (uint32 big-endian), crc32, then payload
	var header [frameHeaderSize]byte
	binary.BigEndian.PutUint32(header[:lenHeaderSize], uint32(len(payload)))
	crc := crc32.ChecksumIEEE(payload)
	binary.BigEndian.PutUint32(header[lenHeaderSize:], crc)

	// write header
	_, err = l.cur.file.Write(header[:])
	if err != nil {
		return 0, err
	}
	// write payload
	_, err = l.cur.file.Write(payload)
	if err != nil {
		return 0, err
	}
	// sync the segment file
	if err := l.cur.file.Sync(); err != nil {
		return 0, err
	}
	// update cached size
	l.cur.size += int64(frameHeaderSize + len(payload))
	// also ensure dir entry is synced so file appears on crash (POSIX)
	if err := syncDir(l.dir); err != nil {
		// not fatal, but return error because durability promised
		return pos, err
	}
	return pos, nil
}

// Read reads a record whose frame header starts at absolute byte offset pos.
func (l *Log) Read(pos uint64) ([]byte, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if l.closed {
		return nil, ErrClosed
	}
	seg := l.segmentForPos(pos)
	if seg == nil {
		return nil, ErrNotFound
	}
	offInFile := int64(pos - seg.baseOffset)

	return l.unsafeReadRecord(seg, offInFile)
}

// unsafeReadRecord reads a record from a segment starting at byte offset pos.
func (l *Log) unsafeReadRecord(seg *segment, offset int64) ([]byte, error) {
	// read length
	var lenBuf [lenHeaderSize]byte
	if _, err := seg.file.ReadAt(lenBuf[:], offset); err != nil {
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			return nil, ErrNotFound
		}
		return nil, err
	}
	length := binary.BigEndian.Uint32(lenBuf[:])
	if length == 0 && length > uint32(seg.size) { // sanity
		return nil, ErrInvalidRead
	}
	// read crc
	var crcBuf [crcSize]byte
	if _, err := seg.file.ReadAt(crcBuf[:], offset+lenHeaderSize); err != nil {
		return nil, err
	}
	expectedCrc := binary.BigEndian.Uint32(crcBuf[:])
	// read payload
	payload := make([]byte, length)
	if _, err := seg.file.ReadAt(payload, offset+frameHeaderSize); err != nil {
		return nil, err
	}
	// verify crc
	actual := crc32.ChecksumIEEE(payload)
	if actual != expectedCrc {
		return nil, ErrCorrupted
	}
	return payload, nil
}

// Close closes all segment files.
func (l *Log) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return nil
	}
	var firstErr error
	for _, s := range l.segments {
		if err := s.file.Sync(); err != nil && firstErr == nil {
			firstErr = err
		}
		if err := s.file.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	l.closed = true
	return firstErr
}

// TruncateBefore removes segments with baseOffset < pos.
// This is useful for log compaction/retention.
func (l *Log) TruncateBefore(pos uint64) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return ErrClosed
	}
	newSegs := make([]*segment, 0, len(l.segments))
	for _, s := range l.segments {
		if s.baseOffset+uint64(s.size) <= pos {
			// remove this segment
			_ = s.file.Close()
			_ = os.Remove(s.path)
			continue
		}
		newSegs = append(newSegs, s)
	}
	l.segments = newSegs
	if len(l.segments) == 0 {
		// create new segment starting at pos (round to pos)
		s, err := l.createSegment(pos)
		if err != nil {
			return err
		}
		l.segments = []*segment{s}
		l.cur = s
	} else {
		l.cur = l.segments[len(l.segments)-1]
	}
	return nil
}

// segmentForPos finds the segment containing pos.
// Assumes l.mu is held.
func (l *Log) segmentForPos(pos uint64) *segment {
	// segments sorted ascending by baseOffset
	i := sort.Search(len(l.segments), func(i int) bool {
		return l.segments[i].baseOffset+uint64(l.segments[i].size) > pos
	})
	if i < len(l.segments) && l.segments[i].baseOffset <= pos {
		return l.segments[i]
	}
	// maybe pos is exactly at the end of the last segment (no record there)
	return nil
}

// Iter creates an iterator starting from the first record
func (l *Log) Iter() *Iterator {
	return &Iterator{log: l, segIndex: 0, segOffset: 0}
}

func (l *Log) unsafeRotate() error {
	// create a new segment whose baseOffset is current base + size
	newBase := l.cur.baseOffset + uint64(l.cur.size)
	s, err := l.createSegment(newBase)
	if err != nil {
		return err
	}
	l.segments = append(l.segments, s)
	l.cur = s
	return nil
}

func (l *Log) createSegment(base uint64) (*segment, error) {
	name := filepath.Join(l.dir, strconv.FormatUint(base, 10)+segmentSuffix)
	f, err := os.OpenFile(name, os.O_APPEND|os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	// seek to end to compute size
	info, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	return &segment{
		baseOffset: base,
		file:       f,
		size:       info.Size(),
		path:       name,
	}, nil
}

func (l *Log) loadSegments() error {
	files, err := os.ReadDir(l.dir)
	if err != nil {
		return err
	}
	var segs []*segment
	for _, fi := range files {
		name := fi.Name()
		if !strings.HasSuffix(name, segmentSuffix) {
			continue
		}
		baseStr := strings.TrimSuffix(name, segmentSuffix)
		base, err := strconv.ParseUint(baseStr, 10, 64)
		if err != nil {
			// ignore unexpected file
			continue
		}
		path := filepath.Join(l.dir, name)
		f, err := os.OpenFile(path, os.O_APPEND|os.O_RDWR, 0)
		if err != nil {
			return err
		}
		info, err := fi.Info()
		if err != nil {
			return err
		}
		size := info.Size()
		segs = append(segs, &segment{
			baseOffset: base,
			file:       f,
			size:       size,
			path:       path,
		})
	}
	// sort by baseOffset
	sort.Slice(segs, func(i, j int) bool {
		return segs[i].baseOffset < segs[j].baseOffset
	})
	l.segments = segs
	return nil
}

func (l *Log) recoverSegment(s *segment) error {
	offset := int64(0)

	for {
		// 1) Read header
		var header [8]byte
		n, err := s.file.ReadAt(header[:], offset)
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			// header is incomplete → truncate
			fmt.Println("head")
			return s.file.Truncate(offset)
		}
		if err != nil {
			return err
		}
		if n < 8 {
			fmt.Println("8")
			return s.file.Truncate(offset)
		}

		length := binary.BigEndian.Uint32(header[:4])
		crcExpected := binary.BigEndian.Uint32(header[4:8])

		// 2) Check if payload fits in file
		recordEnd := offset + 8 + int64(length)
		if recordEnd > s.size {
			// incomplete payload
			fmt.Println("fit")
			return s.file.Truncate(offset)
		}

		// 3) Read payload
		payload := make([]byte, length)
		_, err = s.file.ReadAt(payload, offset+8)
		if err != nil {
			// bad tail
			fmt.Println("tail")
			return s.file.Truncate(offset)
		}

		// 4) Validate CRC
		if crc32.ChecksumIEEE(payload) != crcExpected {
			// corrupted record tail
			fmt.Println("crc")
			return s.file.Truncate(offset)
		}

		// 5) Valid record → continue
		offset = recordEnd
	}
}

// syncDir fsyncs the directory containing path. Best-effort on errors.
func syncDir(dir string) error {
	df, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer df.Close()
	return df.Sync()
}
