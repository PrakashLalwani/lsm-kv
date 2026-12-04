package vfs

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math/rand"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

// ErrCrashed is returned by every operation on a MemFS after it has crashed.
var ErrCrashed = errors.New("vfs: simulated crash")

// MemFS is an in-memory filesystem with an explicit durability model:
//
//   - a file's bytes become durable only when the file is Synced;
//   - a create, rename or remove becomes durable only when its directory is
//     Synced.
//
// Crash discards everything that is not durable, which is exactly what a
// power failure may do to a real disk. CrashAfter turns the n-th durability
// point (Sync, SyncDir or Rename) into a crash, so a test can enumerate every
// point at which the process could die.
type MemFS struct {
	mu      sync.Mutex
	live    map[string]*inode // namespace as the running process sees it
	durable map[string]*inode // namespace as of the last SyncDir
	crashed bool
	points  int
	crashAt int

	// SyncLatency, if set, is slept inside every file Sync to mimic a disk.
	SyncLatency time.Duration
}

type inode struct {
	data   []byte // page cache: what readers see
	synced []byte // stable storage: what survives a crash
}

// NewMem returns an empty MemFS.
func NewMem() *MemFS {
	return &MemFS{live: map[string]*inode{}, durable: map[string]*inode{}}
}

// CrashAfter arranges for the n-th durability point from now to crash the
// filesystem instead of taking effect. n <= 0 disables injection.
func (m *MemFS) CrashAfter(n int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if n <= 0 {
		m.crashAt = 0
		return
	}
	m.crashAt = m.points + n
}

// DurabilityPoints reports how many Sync/SyncDir/Rename calls were made.
func (m *MemFS) DurabilityPoints() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.points
}

// Crash freezes this filesystem (every later call fails with ErrCrashed) and
// returns a new filesystem holding only what was durable. When rng is non-nil
// a random prefix of each file's unsynced appended bytes also survives,
// producing the torn writes a real disk can leave behind.
func (m *MemFS) Crash(rng *rand.Rand) *MemFS {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.crashed = true
	after := NewMem()
	for name, ino := range m.durable {
		content := append([]byte(nil), ino.synced...)
		if rng != nil && len(ino.data) > len(ino.synced) && bytes.HasPrefix(ino.data, ino.synced) {
			extra := rng.Intn(len(ino.data) - len(ino.synced) + 1)
			content = append(content, ino.data[len(ino.synced):len(ino.synced)+extra]...)
		}
		n := &inode{data: content, synced: append([]byte(nil), content...)}
		after.live[name] = n
		after.durable[name] = n
	}
	return after
}

// point records a durability point and fires an injected crash. m.mu held.
func (m *MemFS) point() error {
	if m.crashed {
		return ErrCrashed
	}
	m.points++
	if m.crashAt > 0 && m.points >= m.crashAt {
		m.crashed = true
		return ErrCrashed
	}
	return nil
}

func (m *MemFS) lookup(op, name string) (*inode, error) {
	if m.crashed {
		return nil, ErrCrashed
	}
	ino, ok := m.live[name]
	if !ok {
		return nil, &fs.PathError{Op: op, Path: name, Err: fs.ErrNotExist}
	}
	return ino, nil
}

func (m *MemFS) Create(name string) (File, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.crashed {
		return nil, ErrCrashed
	}
	ino := &inode{}
	m.live[name] = ino
	return &memFile{fs: m, ino: ino}, nil
}

func (m *MemFS) Open(name string) (File, error)       { return m.open(name, true) }
func (m *MemFS) OpenAppend(name string) (File, error) { return m.open(name, false) }

func (m *MemFS) open(name string, readOnly bool) (File, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	ino, err := m.lookup("open", name)
	if err != nil {
		return nil, err
	}
	return &memFile{fs: m, ino: ino, readOnly: readOnly}, nil
}

func (m *MemFS) Remove(name string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, err := m.lookup("remove", name); err != nil {
		return err
	}
	delete(m.live, name)
	return nil
}

func (m *MemFS) Rename(oldname, newname string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.point(); err != nil {
		return err
	}
	ino, err := m.lookup("rename", oldname)
	if err != nil {
		return err
	}
	m.live[newname] = ino
	delete(m.live, oldname)
	return nil
}

func (m *MemFS) List(dir string) ([]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.crashed {
		return nil, ErrCrashed
	}
	dir = filepath.Clean(dir)
	var names []string
	for name := range m.live {
		if filepath.Dir(name) == dir {
			names = append(names, filepath.Base(name))
		}
	}
	sort.Strings(names)
	return names, nil
}

func (m *MemFS) MkdirAll(string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.crashed {
		return ErrCrashed
	}
	return nil
}

func (m *MemFS) SyncDir(dir string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.point(); err != nil {
		return err
	}
	dir = filepath.Clean(dir)
	for name := range m.durable {
		if filepath.Dir(name) == dir {
			delete(m.durable, name)
		}
	}
	for name, ino := range m.live {
		if filepath.Dir(name) == dir {
			m.durable[name] = ino
		}
	}
	return nil
}

type memFile struct {
	fs       *MemFS
	ino      *inode
	readOnly bool
}

func (f *memFile) Write(p []byte) (int, error) {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	if f.fs.crashed {
		return 0, ErrCrashed
	}
	if f.readOnly {
		return 0, fmt.Errorf("vfs: write to read-only file")
	}
	f.ino.data = append(f.ino.data, p...)
	return len(p), nil
}

func (f *memFile) ReadAt(p []byte, off int64) (int, error) {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	if f.fs.crashed {
		return 0, ErrCrashed
	}
	if off >= int64(len(f.ino.data)) {
		return 0, io.EOF
	}
	n := copy(p, f.ino.data[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (f *memFile) Sync() error {
	if d := f.fs.SyncLatency; d > 0 {
		time.Sleep(d)
	}
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	if err := f.fs.point(); err != nil {
		return err
	}
	f.ino.synced = append([]byte(nil), f.ino.data...)
	return nil
}

func (f *memFile) Truncate(size int64) error {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	if f.fs.crashed {
		return ErrCrashed
	}
	if size <= int64(len(f.ino.data)) {
		f.ino.data = f.ino.data[:size:size]
	} else {
		f.ino.data = append(f.ino.data, make([]byte, size-int64(len(f.ino.data)))...)
	}
	return nil
}

func (f *memFile) Size() (int64, error) {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	if f.fs.crashed {
		return 0, ErrCrashed
	}
	return int64(len(f.ino.data)), nil
}

func (f *memFile) Close() error { return nil }
