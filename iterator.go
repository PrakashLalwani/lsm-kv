package lsmkv

import (
	"bytes"
	"container/heap"
)

// internalIterator is implemented by memtable and SSTable iterators. It
// exposes tombstones so that a newer delete can hide an older value.
type internalIterator interface {
	SeekGE(key []byte)
	Next()
	Valid() bool
	Key() []byte
	Value() []byte
	Deleted() bool
	Err() error
}

// mergeIter merges sources ordered newest first. For each key it surfaces
// only the newest version (which may be a tombstone) and skips the versions
// it shadows in older sources.
type mergeIter struct {
	iters []internalIterator
	h     mergeHeap
	cur   []byte
	err   error
}

// mergeHeap orders source indices by (key, source age). Ties go to the lower
// index, i.e. the newer source.
type mergeHeap struct {
	idx   []int
	iters []internalIterator
}

func (h *mergeHeap) Len() int { return len(h.idx) }
func (h *mergeHeap) Less(a, b int) bool {
	ia, ib := h.idx[a], h.idx[b]
	if c := bytes.Compare(h.iters[ia].Key(), h.iters[ib].Key()); c != 0 {
		return c < 0
	}
	return ia < ib
}
func (h *mergeHeap) Swap(a, b int) { h.idx[a], h.idx[b] = h.idx[b], h.idx[a] }
func (h *mergeHeap) Push(x any)    { h.idx = append(h.idx, x.(int)) }
func (h *mergeHeap) Pop() any {
	x := h.idx[len(h.idx)-1]
	h.idx = h.idx[:len(h.idx)-1]
	return x
}

func newMergeIter(iters []internalIterator) *mergeIter {
	return &mergeIter{iters: iters, h: mergeHeap{iters: iters}}
}

func (m *mergeIter) SeekGE(key []byte) {
	m.h.idx = m.h.idx[:0]
	m.err = nil
	for i, it := range m.iters {
		it.SeekGE(key)
		if it.Valid() {
			m.h.idx = append(m.h.idx, i)
		} else if err := it.Err(); err != nil {
			m.err = err
		}
	}
	heap.Init(&m.h)
}

func (m *mergeIter) Valid() bool { return m.err == nil && m.h.Len() > 0 }
func (m *mergeIter) top() internalIterator {
	return m.iters[m.h.idx[0]]
}
func (m *mergeIter) Key() []byte   { return m.top().Key() }
func (m *mergeIter) Value() []byte { return m.top().Value() }
func (m *mergeIter) Deleted() bool { return m.top().Deleted() }
func (m *mergeIter) Err() error    { return m.err }

// Next advances every source positioned at the current key, so the shadowed
// older versions are never surfaced.
func (m *mergeIter) Next() {
	m.cur = append(m.cur[:0], m.Key()...)
	for m.h.Len() > 0 && bytes.Equal(m.top().Key(), m.cur) {
		it := m.top()
		it.Next()
		if it.Valid() {
			heap.Fix(&m.h, 0)
			continue
		}
		if err := it.Err(); err != nil {
			m.err = err
		}
		heap.Pop(&m.h)
	}
}

// Iterator is a range scan over the live keys in [start, end). Tombstoned and
// shadowed versions are hidden. It is not a point-in-time snapshot: writes
// made while it runs may or may not be observed. Close it when done.
type Iterator struct {
	m          *mergeIter
	start, end []byte
	started    bool
	done       bool
	release    func()
	err        error
}

// Next advances to the next live key and reports whether there is one.
func (it *Iterator) Next() bool {
	if it.m == nil || it.done {
		return false
	}
	if !it.started {
		it.started = true
		it.m.SeekGE(it.start)
	} else {
		it.m.Next()
	}
	for it.m.Valid() && it.m.Deleted() {
		it.m.Next()
	}
	if !it.m.Valid() || (it.end != nil && bytes.Compare(it.m.Key(), it.end) >= 0) {
		it.err = it.m.Err()
		it.done = true
		return false
	}
	return true
}

// Key returns the current key. It is only valid until the next call to Next.
func (it *Iterator) Key() []byte { return it.m.Key() }

// Value returns the current value. It is only valid until the next call to Next.
func (it *Iterator) Value() []byte { return it.m.Value() }

// Err returns the error, if any, that ended the iteration.
func (it *Iterator) Err() error { return it.err }

// Close releases the SSTables the iterator pinned.
func (it *Iterator) Close() error {
	if it.release != nil {
		it.release()
		it.release = nil
	}
	return it.err
}
