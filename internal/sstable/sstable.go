// Package sstable implements immutable sorted string tables.
//
// File layout:
//
//	[data block 0][data block 1]...[bloom block][index block][footer]
//
// A data block is a run of entries
//
//	| flags (1) | uvarint keyLen | uvarint valueLen | key | value |
//
// followed by a crc32c of the block. Flags bit 0 marks a tombstone.
//
// The bloom block holds the filter over every key in the table, followed by
// its crc32c.
//
// The index block is sparse: one entry per data block,
//
//	| uvarint keyLen | last key in block | uvarint offset | uvarint length |
//
// followed by its crc32c. A lookup binary-searches it for the first block whose
// last key is >= the target, so at most one data block is read per Get.
//
// The fixed-size footer holds the offsets and lengths of the bloom and index
// blocks, the entry count, a magic number, and a crc32c of the footer itself.
package sstable

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"sort"

	"github.com/PrakashLalwani/lsm-kv/internal/bloom"
	"github.com/PrakashLalwani/lsm-kv/vfs"
)

const (
	footerSize = 48
	magic      = 0x4c534d4b // "LSMK"
	flagDelete = 1
)

// ErrCorrupt is returned when a checksum or structural check fails.
var ErrCorrupt = errors.New("sstable: corrupt")

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

func corruptf(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrCorrupt, fmt.Sprintf(format, args...))
}

// Writer builds a table. Keys must be added in strictly increasing order.
type Writer struct {
	f         vfs.File
	blockSize int
	fpr       float64
	block     []byte
	lastKey   []byte
	index     []byte
	hashes    []uint64
	offset    uint64
	err       error
}

// NewWriter writes a table to f, cutting data blocks at about blockSize bytes
// and sizing the Bloom filter for false-positive rate fpr.
func NewWriter(f vfs.File, blockSize int, fpr float64) *Writer {
	return &Writer{f: f, blockSize: blockSize, fpr: fpr}
}

// Count is the number of entries added so far.
func (w *Writer) Count() int { return len(w.hashes) }

// Add appends an entry; deleted marks a tombstone.
func (w *Writer) Add(key, value []byte, deleted bool) error {
	if w.err != nil {
		return w.err
	}
	if len(w.hashes) > 0 && bytes.Compare(key, w.lastKey) <= 0 {
		return fmt.Errorf("sstable: key %q added out of order", key)
	}
	var flags byte
	if deleted {
		flags = flagDelete
	}
	w.block = append(w.block, flags)
	w.block = binary.AppendUvarint(w.block, uint64(len(key)))
	w.block = binary.AppendUvarint(w.block, uint64(len(value)))
	w.block = append(append(w.block, key...), value...)
	w.lastKey = append(w.lastKey[:0], key...)
	w.hashes = append(w.hashes, bloom.Hash(key))
	if len(w.block) >= w.blockSize {
		w.flushBlock()
	}
	return w.err
}

// writeChecksummed writes b followed by its crc32c and returns its offset.
func (w *Writer) writeChecksummed(b []byte) uint64 {
	off := w.offset
	if w.err != nil {
		return off
	}
	b = binary.LittleEndian.AppendUint32(b, crc32.Checksum(b, castagnoli))
	_, w.err = w.f.Write(b)
	w.offset += uint64(len(b))
	return off
}

func (w *Writer) flushBlock() {
	if len(w.block) == 0 {
		return
	}
	n := len(w.block)
	off := w.writeChecksummed(w.block)
	w.index = binary.AppendUvarint(w.index, uint64(len(w.lastKey)))
	w.index = append(w.index, w.lastKey...)
	w.index = binary.AppendUvarint(w.index, off)
	w.index = binary.AppendUvarint(w.index, uint64(n))
	w.block = w.block[:0]
}

// Finish writes the bloom, index and footer, fsyncs and closes the file, and
// returns the table's size in bytes.
func (w *Writer) Finish() (int64, error) {
	w.flushBlock()
	filter := bloom.New(len(w.hashes), w.fpr)
	for _, h := range w.hashes {
		filter.AddHash(h)
	}
	fb := filter.Encode()
	bloomOff := w.writeChecksummed(fb)
	indexOff := w.writeChecksummed(w.index)

	footer := make([]byte, 0, footerSize)
	for _, v := range []uint64{bloomOff, uint64(len(fb)), indexOff, uint64(len(w.index)), uint64(len(w.hashes))} {
		footer = binary.LittleEndian.AppendUint64(footer, v)
	}
	footer = binary.LittleEndian.AppendUint32(footer, magic)
	if w.err == nil {
		footer = binary.LittleEndian.AppendUint32(footer, crc32.Checksum(footer, castagnoli))
		_, w.err = w.f.Write(footer)
		w.offset += footerSize
	}
	if w.err == nil {
		w.err = w.f.Sync()
	}
	if err := w.f.Close(); w.err == nil {
		w.err = err
	}
	return int64(w.offset), w.err
}

type indexEntry struct {
	lastKey []byte
	off     uint64
	length  uint64
}

// Reader serves lookups from a table. Index and filter are held in memory;
// data blocks are read on demand. A Reader is safe for concurrent use.
type Reader struct {
	f       vfs.File
	index   []indexEntry
	filter  *bloom.Filter
	entries uint64
}

// readChecksummed reads length bytes at off plus the trailing crc32c.
func readChecksummed(f vfs.File, off, length uint64, what string) ([]byte, error) {
	buf := make([]byte, length+4)
	if n, err := f.ReadAt(buf, int64(off)); n < len(buf) {
		if err == nil || err == io.EOF {
			return nil, corruptf("%s truncated", what)
		}
		return nil, err
	}
	data := buf[:length]
	if crc32.Checksum(data, castagnoli) != binary.LittleEndian.Uint32(buf[length:]) {
		return nil, corruptf("%s checksum mismatch", what)
	}
	return data, nil
}

// Open validates the footer, index and filter of the table in f.
func Open(f vfs.File) (*Reader, error) {
	size, err := f.Size()
	if err != nil {
		return nil, err
	}
	if size < footerSize {
		return nil, corruptf("file too short (%d bytes)", size)
	}
	footer := make([]byte, footerSize)
	if n, err := f.ReadAt(footer, size-footerSize); n < footerSize {
		return nil, fmt.Errorf("sstable: reading footer: %w", err)
	}
	if crc32.Checksum(footer[:44], castagnoli) != binary.LittleEndian.Uint32(footer[44:]) {
		return nil, corruptf("footer checksum mismatch")
	}
	if binary.LittleEndian.Uint32(footer[40:]) != magic {
		return nil, corruptf("bad magic")
	}
	u := func(i int) uint64 { return binary.LittleEndian.Uint64(footer[i*8:]) }
	limit := uint64(size - footerSize)
	if u(0)+u(1)+4 > limit || u(2)+u(3)+4 > limit {
		return nil, corruptf("footer offsets out of range")
	}
	fb, err := readChecksummed(f, u(0), u(1), "bloom block")
	if err != nil {
		return nil, err
	}
	filter, err := bloom.Decode(fb)
	if err != nil {
		return nil, corruptf("%v", err)
	}
	ib, err := readChecksummed(f, u(2), u(3), "index block")
	if err != nil {
		return nil, err
	}
	r := &Reader{f: f, filter: filter, entries: u(4)}
	for len(ib) > 0 {
		kl, n := binary.Uvarint(ib)
		if n <= 0 || uint64(len(ib)-n) < kl {
			return nil, corruptf("index entry")
		}
		e := indexEntry{lastKey: ib[n : n+int(kl)]}
		ib = ib[n+int(kl):]
		var m int
		if e.off, n = binary.Uvarint(ib); n <= 0 {
			return nil, corruptf("index entry")
		}
		if e.length, m = binary.Uvarint(ib[n:]); m <= 0 {
			return nil, corruptf("index entry")
		}
		ib = ib[n+m:]
		r.index = append(r.index, e)
	}
	return r, nil
}

// MayContain consults the Bloom filter.
func (r *Reader) MayContain(key []byte) bool { return r.filter.MayContain(key) }

// Len is the number of entries, tombstones included.
func (r *Reader) Len() int { return int(r.entries) }

// Close closes the underlying file.
func (r *Reader) Close() error { return r.f.Close() }

// blockFor returns the index of the only block that can hold key.
func (r *Reader) blockFor(key []byte) int {
	return sort.Search(len(r.index), func(i int) bool {
		return bytes.Compare(r.index[i].lastKey, key) >= 0
	})
}

func (r *Reader) readBlock(i int) ([]byte, error) {
	e := r.index[i]
	return readChecksummed(r.f, e.off, e.length, fmt.Sprintf("data block %d", i))
}

// decodeEntry parses the entry at data[pos:].
func decodeEntry(data []byte, pos int) (key, value []byte, deleted bool, next int, err error) {
	if pos >= len(data) {
		return nil, nil, false, 0, corruptf("entry past block end")
	}
	deleted = data[pos]&flagDelete != 0
	pos++
	kl, n := binary.Uvarint(data[pos:])
	if n <= 0 {
		return nil, nil, false, 0, corruptf("entry key length")
	}
	pos += n
	vl, n := binary.Uvarint(data[pos:])
	if n <= 0 || uint64(len(data)-pos-n) < kl+vl {
		return nil, nil, false, 0, corruptf("entry lengths")
	}
	pos += n
	key = data[pos : pos+int(kl)]
	value = data[pos+int(kl) : pos+int(kl+vl)]
	return key, value, deleted, pos + int(kl+vl), nil
}

// Get looks key up without consulting the filter (callers do that first).
func (r *Reader) Get(key []byte) (value []byte, deleted, found bool, err error) {
	i := r.blockFor(key)
	if i == len(r.index) {
		return nil, false, false, nil
	}
	data, err := r.readBlock(i)
	if err != nil {
		return nil, false, false, err
	}
	for pos := 0; pos < len(data); {
		k, v, del, next, err := decodeEntry(data, pos)
		if err != nil {
			return nil, false, false, err
		}
		switch c := bytes.Compare(k, key); {
		case c == 0:
			return v, del, true, nil
		case c > 0:
			return nil, false, false, nil
		}
		pos = next
	}
	return nil, false, false, nil
}

// Iterator walks a table in key order.
type Iterator struct {
	r       *Reader
	blk     int
	data    []byte
	pos     int
	key     []byte
	value   []byte
	deleted bool
	valid   bool
	err     error
}

// NewIterator returns an unpositioned iterator; call SeekGE first.
func (r *Reader) NewIterator() *Iterator { return &Iterator{r: r} }

func (it *Iterator) loadBlock(i int) bool {
	it.blk, it.data, it.pos = i, nil, 0
	if i >= len(it.r.index) {
		return false
	}
	it.data, it.err = it.r.readBlock(i)
	return it.err == nil
}

// step decodes the next entry, moving to the following block when needed.
func (it *Iterator) step() {
	it.valid = false
	for it.pos >= len(it.data) {
		if it.err != nil || !it.loadBlock(it.blk+1) {
			return
		}
	}
	it.key, it.value, it.deleted, it.pos, it.err = decodeEntry(it.data, it.pos)
	it.valid = it.err == nil
}

// SeekGE positions the iterator at the first key >= key (nil means first).
func (it *Iterator) SeekGE(key []byte) {
	it.err = nil
	it.valid = false
	i := it.r.blockFor(key)
	if !it.loadBlock(i) {
		return
	}
	for it.step(); it.valid && bytes.Compare(it.key, key) < 0; it.step() {
	}
}

func (it *Iterator) Next()         { it.step() }
func (it *Iterator) Valid() bool   { return it.valid }
func (it *Iterator) Key() []byte   { return it.key }
func (it *Iterator) Value() []byte { return it.value }
func (it *Iterator) Deleted() bool { return it.deleted }
func (it *Iterator) Err() error    { return it.err }
