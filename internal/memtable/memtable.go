// Package memtable is the in-memory write buffer: a skiplist ordered by key
// in which a delete is stored as a tombstone rather than removing the entry,
// so it can shadow older values that already live in SSTables.
package memtable

import (
	"bytes"
	"math/rand"
	"sync"
)

const (
	maxHeight = 12
	branching = 4 // each level holds ~1/4 of the nodes of the level below
	// nodeOverhead approximates the per-entry memory beyond key and value.
	nodeOverhead = 48
)

type node struct {
	key     []byte
	value   []byte
	deleted bool
	next    []*node
}

// Memtable is safe for concurrent use. Writers take an exclusive lock;
// readers and iterators take a shared lock per step.
type Memtable struct {
	mu     sync.RWMutex
	head   *node
	height int
	rnd    *rand.Rand
	size   int
	count  int
}

// New returns an empty memtable.
func New() *Memtable {
	return &Memtable{
		head:   &node{next: make([]*node, maxHeight)},
		height: 1,
		rnd:    rand.New(rand.NewSource(1)),
	}
}

// findGE returns the first node with key >= key, filling prev (if non-nil)
// with the rightmost node before it on every level.
func (m *Memtable) findGE(key []byte, prev []*node) *node {
	x := m.head
	for level := m.height - 1; level >= 0; level-- {
		for next := x.next[level]; next != nil && bytes.Compare(next.key, key) < 0; next = x.next[level] {
			x = next
		}
		if prev != nil {
			prev[level] = x
		}
	}
	return x.next[0]
}

func (m *Memtable) randomHeight() int {
	h := 1
	for h < maxHeight && m.rnd.Intn(branching) == 0 {
		h++
	}
	return h
}

// Put records key=value, or a tombstone for key when deleted is true. The
// memtable keeps its own copies of key and value.
func (m *Memtable) Put(key, value []byte, deleted bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var prev [maxHeight]*node
	x := m.findGE(key, prev[:])
	value = append([]byte(nil), value...)
	if x != nil && bytes.Equal(x.key, key) {
		m.size += len(value) - len(x.value)
		x.value, x.deleted = value, deleted
		return
	}
	h := m.randomHeight()
	for level := m.height; level < h; level++ {
		prev[level] = m.head
	}
	m.height = max(m.height, h)
	n := &node{key: append([]byte(nil), key...), value: value, deleted: deleted, next: make([]*node, h)}
	for level := 0; level < h; level++ {
		n.next[level] = prev[level].next[level]
		prev[level].next[level] = n
	}
	m.size += len(key) + len(value) + nodeOverhead
	m.count++
}

// Get returns the entry for key. found is false if the memtable has no entry;
// deleted is true if the entry is a tombstone.
func (m *Memtable) Get(key []byte) (value []byte, deleted, found bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	x := m.findGE(key, nil)
	if x == nil || !bytes.Equal(x.key, key) {
		return nil, false, false
	}
	return x.value, x.deleted, true
}

// Size is the approximate memory footprint in bytes.
func (m *Memtable) Size() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.size
}

// Len is the number of distinct keys (including tombstones).
func (m *Memtable) Len() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.count
}

// Iterator walks the memtable in key order. It is not a snapshot: entries
// inserted ahead of its position while it runs may or may not be seen.
type Iterator struct {
	m       *Memtable
	n       *node
	key     []byte
	value   []byte
	deleted bool
}

// NewIterator returns an unpositioned iterator; call SeekGE first.
func (m *Memtable) NewIterator() *Iterator { return &Iterator{m: m} }

func (it *Iterator) load() {
	if it.n != nil {
		it.key, it.value, it.deleted = it.n.key, it.n.value, it.n.deleted
	}
}

// SeekGE positions the iterator at the first key >= key (nil means first).
func (it *Iterator) SeekGE(key []byte) {
	it.m.mu.RLock()
	defer it.m.mu.RUnlock()
	it.n = it.m.findGE(key, nil)
	it.load()
}

// Next advances to the following key.
func (it *Iterator) Next() {
	it.m.mu.RLock()
	defer it.m.mu.RUnlock()
	it.n = it.n.next[0]
	it.load()
}

func (it *Iterator) Valid() bool   { return it.n != nil }
func (it *Iterator) Key() []byte   { return it.key }
func (it *Iterator) Value() []byte { return it.value }
func (it *Iterator) Deleted() bool { return it.deleted }
func (it *Iterator) Err() error    { return nil }
