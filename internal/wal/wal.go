// Package wal implements the write-ahead log.
//
// Each record is framed as
//
//	| crc32c (4 bytes) | length (4 bytes) | payload (length bytes) |
//
// with the checksum covering the length and the payload. A crash can leave a
// partially written record at the end of the file (a torn tail); Replay stops
// at the first record that is short or fails its checksum, and the caller
// truncates the file there before appending again.
package wal

import (
	"encoding/binary"
	"hash/crc32"
	"io"

	"github.com/PrakashLalwani/lsm-kv/vfs"
)

const (
	headerSize = 8
	// MaxRecord bounds a single record; a larger length field is corruption.
	MaxRecord = 64 << 20
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// Writer appends records to a log file.
type Writer struct {
	f    vfs.File
	size int64
	buf  []byte
}

// NewWriter appends to f, whose current length is size.
func NewWriter(f vfs.File, size int64) *Writer { return &Writer{f: f, size: size} }

// AppendRecord frames payload and appends it to dst.
func AppendRecord(dst, payload []byte) []byte {
	var hdr [headerSize]byte
	binary.LittleEndian.PutUint32(hdr[4:], uint32(len(payload)))
	crc := crc32.Update(crc32.Checksum(hdr[4:], castagnoli), castagnoli, payload)
	binary.LittleEndian.PutUint32(hdr[:4], crc)
	return append(append(dst, hdr[:]...), payload...)
}

// Append writes the records with a single write call. They are handed to the
// OS but are not durable until Sync returns.
func (w *Writer) Append(payloads ...[]byte) error {
	w.buf = w.buf[:0]
	for _, p := range payloads {
		w.buf = AppendRecord(w.buf, p)
	}
	n, err := w.f.Write(w.buf)
	w.size += int64(n)
	return err
}

// Sync makes every appended record durable.
func (w *Writer) Sync() error { return w.f.Sync() }

// Size is the length of the log in bytes.
func (w *Writer) Size() int64 { return w.size }

// Close closes the file without syncing it.
func (w *Writer) Close() error { return w.f.Close() }

// Replay calls fn for every intact record in f, in order. It returns the
// offset just past the last intact record and whether bytes remain after it
// (a torn or corrupt tail). I/O errors and errors from fn are returned as is.
func Replay(f vfs.File, fn func(payload []byte) error) (valid int64, torn bool, err error) {
	size, err := f.Size()
	if err != nil {
		return 0, false, err
	}
	var hdr [headerSize]byte
	var off int64
	for size-off >= headerSize {
		if _, err := f.ReadAt(hdr[:], off); err != nil && err != io.EOF {
			return off, false, err
		}
		length := int64(binary.LittleEndian.Uint32(hdr[4:]))
		if length > MaxRecord || length > size-off-headerSize {
			break
		}
		payload := make([]byte, length)
		if _, err := f.ReadAt(payload, off+headerSize); err != nil && err != io.EOF {
			return off, false, err
		}
		crc := crc32.Update(crc32.Checksum(hdr[4:], castagnoli), castagnoli, payload)
		if crc != binary.LittleEndian.Uint32(hdr[:4]) {
			break
		}
		if err := fn(payload); err != nil {
			return off, false, err
		}
		off += headerSize + length
	}
	return off, off < size, nil
}
