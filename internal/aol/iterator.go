package aol

import (
	"io"
)

// Iterator allows looping through the log sequentially
type Iterator struct {
	log       *Log
	segIndex  int
	segOffset int64
}

// Next returns next record or io.EOF
func (it *Iterator) Next() ([]byte, error) {
	l := it.log
	l.mu.RLock()
	defer l.mu.RUnlock()
	if l.closed {
		return nil, ErrClosed
	}
	for it.segIndex < len(l.segments) {
		seg := l.segments[it.segIndex]
		if it.segOffset >= seg.size {
			it.segIndex++
			it.segOffset = 0
			continue
		}

		payload, err := it.log.unsafeReadRecord(seg, it.segOffset)
		if err != nil {
			return nil, err
		}

		it.segOffset += frameHeaderSize + int64(len(payload))
		return payload, nil
	}
	return nil, io.EOF
}
