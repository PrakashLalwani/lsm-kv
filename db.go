// Package lsmkv is a small log-structured merge-tree key-value store.
//
// Writes go to a checksummed write-ahead log and then to an in-memory
// skiplist (the memtable). A full memtable is frozen and flushed by a
// background goroutine to an immutable, sorted SSTable; SSTables are merged
// by size-tiered compaction. The set of live tables is recorded in a MANIFEST
// that is replaced atomically. Reads consult the memtable, the frozen
// memtable, and then SSTables from newest to oldest, skipping any table whose
// Bloom filter rules the key out.
package lsmkv

import (
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/PrakashLalwani/lsm-kv/internal/memtable"
	"github.com/PrakashLalwani/lsm-kv/internal/wal"
	"github.com/PrakashLalwani/lsm-kv/vfs"
)

var (
	// ErrNotFound is returned by Get for a key that is absent or deleted.
	ErrNotFound = errors.New("lsmkv: not found")
	// ErrClosed is returned by operations on a closed DB.
	ErrClosed = errors.New("lsmkv: closed")
)

// DB is a key-value store. All methods are safe for concurrent use, except
// that Close must not race with other calls.
type DB struct {
	dir  string
	opts Options
	fs   vfs.FS

	mu        sync.Mutex
	writeCond sync.Cond // a queued writer became leader or was completed
	bgCond    sync.Cond // background work requested or finished

	mem, imm   *memtable.Memtable
	tables     []*table // newest first; the slice holds one ref per table
	wal        *wal.Writer
	walNum     uint64
	logNumber  uint64 // oldest WAL not yet captured in an SSTable
	nextFile   uint64
	writers    []*writer
	err        error // sticky: once a write or background job fails, the DB is read-only
	closed     bool
	manual     *compactReq
	compactGen uint64
	bgDone     chan struct{}

	stats struct {
		walSyncs, flushes, compactions         atomic.Int64
		bloomNegatives, bloomFalsePositives    atomic.Int64
		tornTailsTruncated, replayedWALRecords atomic.Int64
	}
}

type writer struct {
	batch *Batch
	flush bool // rotate the memtable rather than write
	done  bool
	err   error
}

type compactReq struct{ lo, hi int }

// Open opens or creates the database in dir, recovering from any crash.
func Open(dir string, opts *Options) (*DB, error) {
	var o Options
	if opts != nil {
		o = *opts
	}
	o = o.withDefaults()
	db := &DB{dir: filepath.Clean(dir), opts: o, fs: o.FS, mem: memtable.New(), bgDone: make(chan struct{})}
	db.writeCond.L = &db.mu
	db.bgCond.L = &db.mu
	if err := db.recover(); err != nil {
		db.closeFiles()
		return nil, err
	}
	go db.backgroundLoop()
	return db, nil
}

func (db *DB) path(name string) string { return filepath.Join(db.dir, name) }

// recover rebuilds state from the MANIFEST and the live WALs:
//  1. open every table the MANIFEST lists (a missing or corrupt one is fatal);
//  2. replay WALs numbered >= the MANIFEST's log number, oldest first,
//     truncating a torn tail;
//  3. write a fresh MANIFEST, then delete files it does not reference.
func (db *DB) recover() error {
	if err := db.fs.MkdirAll(db.dir); err != nil {
		return err
	}
	m, err := readManifest(db.fs, db.dir)
	if err != nil {
		return err
	}
	// No MANIFEST means no Open ever completed, so no write was ever
	// acknowledged: anything else in the directory is debris.
	fresh := m == nil
	if fresh {
		m = &manifest{NextFile: 1}
	}
	names, err := db.fs.List(db.dir)
	if err != nil {
		return err
	}
	live := map[uint64]bool{}
	for _, t := range m.Tables {
		live[t.Num] = true
	}
	db.nextFile = m.NextFile
	var wals []uint64
	var obsolete []string
	for _, name := range names {
		num, ext, ok := parseName(name)
		if !ok {
			if name == manifestTmp {
				obsolete = append(obsolete, name)
			}
			continue
		}
		db.nextFile = max(db.nextFile, num+1)
		switch {
		case ext == "wal" && !fresh && num >= m.LogNumber:
			wals = append(wals, num)
		case ext == "sst" && live[num]:
		default:
			obsolete = append(obsolete, name)
		}
	}
	slices.Sort(wals)

	for _, mt := range m.Tables {
		t, err := db.openTable(mt.Num)
		if err != nil {
			return fmt.Errorf("lsmkv: table %s listed in MANIFEST: %w", tableName(mt.Num), err)
		}
		db.tables = append(db.tables, t)
	}
	for _, num := range wals {
		valid, err := db.replayWAL(num)
		if err != nil {
			return err
		}
		if num == wals[len(wals)-1] { // keep appending to the newest log
			f, err := db.fs.OpenAppend(db.path(walName(num)))
			if err != nil {
				return err
			}
			db.wal, db.walNum = wal.NewWriter(f, valid), num
		}
	}
	if db.wal == nil {
		if err := db.newWAL(); err != nil {
			return err
		}
	}
	db.logNumber = db.walNum
	if len(wals) > 0 {
		db.logNumber = wals[0]
	}
	if err := writeManifest(db.fs, db.dir, db.buildManifest(db.tables, db.logNumber)); err != nil {
		return err
	}
	for _, name := range obsolete {
		db.fs.Remove(db.path(name)) // best effort; retried on the next Open
	}
	return nil
}

func (db *DB) replayWAL(num uint64) (int64, error) {
	path := db.path(walName(num))
	f, err := db.fs.Open(path)
	if err != nil {
		return 0, err
	}
	valid, torn, err := wal.Replay(f, func(p []byte) error {
		b, err := decodeBatch(p)
		if err != nil {
			return fmt.Errorf("%w: %s: %v", ErrCorrupt, walName(num), err)
		}
		db.apply(b)
		db.stats.replayedWALRecords.Add(1)
		return nil
	})
	f.Close()
	if err != nil || !torn {
		return valid, err
	}
	// Bytes after the last intact record belong to a write that was never
	// acknowledged. Cut them off durably before appending anything new.
	af, err := db.fs.OpenAppend(path)
	if err != nil {
		return 0, err
	}
	defer af.Close()
	if err := af.Truncate(valid); err != nil {
		return 0, err
	}
	if err := af.Sync(); err != nil {
		return 0, err
	}
	db.stats.tornTailsTruncated.Add(1)
	return valid, nil
}

func (db *DB) apply(b *Batch) {
	for _, op := range b.ops {
		db.mem.Put(op.key, op.value, op.deleted)
	}
}

// newWAL starts a new log file. The directory is fsynced so the file itself
// survives a crash before any write is acknowledged from it.
func (db *DB) newWAL() error {
	num := db.nextFile
	db.nextFile++
	f, err := db.fs.Create(db.path(walName(num)))
	if err != nil {
		return err
	}
	if err := db.fs.SyncDir(db.dir); err != nil {
		f.Close()
		return err
	}
	if db.wal != nil {
		db.wal.Close()
	}
	db.wal, db.walNum = wal.NewWriter(f, 0), num
	return nil
}

// Put sets key to value.
func (db *DB) Put(key, value []byte) error {
	var b Batch
	b.Put(key, value)
	return db.Write(&b)
}

// Delete removes key by writing a tombstone.
func (db *DB) Delete(key []byte) error {
	var b Batch
	b.Delete(key)
	return db.Write(&b)
}

// Write applies a batch atomically. When it returns nil the batch is durable
// according to the configured SyncPolicy.
func (db *DB) Write(b *Batch) error {
	if b.Len() == 0 {
		return nil
	}
	return db.write(&writer{batch: b})
}

// maxGroupBytes caps how much a group-commit leader writes for its followers.
const maxGroupBytes = 1 << 20

// write queues w. The writer at the head of the queue is the leader: it logs
// its own batch plus (under group commit) every batch queued behind it, issues
// one fsync for all of them, applies them to the memtable, and only then wakes
// the followers. A write is therefore never visible before it is durable.
func (db *DB) write(w *writer) error {
	db.mu.Lock()
	defer db.mu.Unlock()
	db.writers = append(db.writers, w)
	for !w.done && db.writers[0] != w {
		db.writeCond.Wait()
	}
	if w.done {
		return w.err
	}

	group := []*writer{w}
	err := db.makeRoomForWrite(w.flush)
	if err == nil && !w.flush {
		recs := [][]byte{w.batch.encode()}
		size := len(recs[0])
		if db.opts.Sync != SyncEveryWrite {
			for _, o := range db.writers[1:] {
				if o.flush || size >= maxGroupBytes {
					break
				}
				recs = append(recs, o.batch.encode())
				size += len(recs[len(recs)-1])
				group = append(group, o)
			}
		}
		log := db.wal
		db.mu.Unlock() // other writers may queue up while we do I/O
		err = log.Append(recs...)
		if err == nil && db.opts.Sync != SyncNever {
			err = log.Sync()
			db.stats.walSyncs.Add(1)
		}
		db.mu.Lock()
		if err != nil {
			// The log tail is now unknown. Refuse further writes; reopening
			// replays the log and truncates whatever is torn.
			db.setErr(err)
		} else {
			for _, g := range group {
				db.apply(g.batch)
			}
		}
	}
	for _, g := range group {
		g.done, g.err = true, err
	}
	db.writers = db.writers[len(group):]
	db.writeCond.Broadcast()
	return err
}

// makeRoomForWrite freezes the memtable once it is full (or when forced) and
// starts a new WAL for its successor. If the previous frozen memtable is still
// being flushed, the writer stalls: this is the engine's backpressure.
func (db *DB) makeRoomForWrite(force bool) error {
	for {
		switch {
		case db.err != nil:
			return db.err
		case db.closed:
			return ErrClosed
		case !force && db.mem.Size() < db.opts.MemtableSize:
			return nil
		case force && db.mem.Len() == 0:
			return nil
		case db.imm != nil:
			db.bgCond.Wait()
		default:
			if err := db.newWAL(); err != nil {
				db.setErr(err)
				return err
			}
			db.imm, db.mem = db.mem, memtable.New()
			db.bgCond.Broadcast()
			return nil
		}
	}
}

func (db *DB) setErr(err error) {
	if db.err == nil {
		db.err = err
	}
	db.bgCond.Broadcast()
}

func (db *DB) errLocked() error {
	if db.err != nil {
		return db.err
	}
	if db.closed {
		return ErrClosed
	}
	return nil
}

// Get returns the value for key, or ErrNotFound.
func (db *DB) Get(key []byte) ([]byte, error) {
	db.mu.Lock()
	if db.closed {
		db.mu.Unlock()
		return nil, ErrClosed
	}
	mems := []*memtable.Memtable{db.mem}
	if db.imm != nil {
		mems = append(mems, db.imm)
	}
	tables := db.refTables()
	db.mu.Unlock()
	defer unrefAll(tables)

	for _, m := range mems {
		if v, deleted, ok := m.Get(key); ok {
			if deleted {
				return nil, ErrNotFound
			}
			return clone(v), nil
		}
	}
	for _, t := range tables {
		if !t.r.MayContain(key) {
			db.stats.bloomNegatives.Add(1)
			continue
		}
		v, deleted, ok, err := t.r.Get(key)
		if err != nil {
			return nil, err
		}
		if !ok {
			db.stats.bloomFalsePositives.Add(1)
			continue
		}
		if deleted {
			return nil, ErrNotFound
		}
		return v, nil
	}
	return nil, ErrNotFound
}

// Scan returns an iterator over live keys in [start, end). A nil bound is
// unbounded.
func (db *DB) Scan(start, end []byte) *Iterator {
	db.mu.Lock()
	if db.closed {
		db.mu.Unlock()
		return &Iterator{err: ErrClosed}
	}
	iters := []internalIterator{db.mem.NewIterator()}
	if db.imm != nil {
		iters = append(iters, db.imm.NewIterator())
	}
	tables := db.refTables()
	db.mu.Unlock()
	for _, t := range tables {
		iters = append(iters, t.r.NewIterator())
	}
	if end != nil {
		end = append([]byte{}, end...)
	}
	return &Iterator{
		m:       newMergeIter(iters),
		start:   clone(start),
		end:     end,
		release: func() { unrefAll(tables) },
	}
}

// Flush writes the memtable to an SSTable and waits for it to finish.
func (db *DB) Flush() error {
	if err := db.write(&writer{flush: true}); err != nil {
		return err
	}
	db.mu.Lock()
	defer db.mu.Unlock()
	for db.imm != nil && db.err == nil && !db.closed {
		db.bgCond.Wait()
	}
	return db.errLocked()
}

// Compact flushes the memtable and merges every SSTable into one, dropping
// shadowed versions and tombstones.
func (db *DB) Compact() error {
	if err := db.Flush(); err != nil {
		return err
	}
	return db.compactRange(0, -1)
}

// compactRange asks the background goroutine to merge tables[lo:hi]
// (hi < 0 means through the oldest) and waits for it.
func (db *DB) compactRange(lo, hi int) error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if err := db.errLocked(); err != nil {
		return err
	}
	gen := db.compactGen
	db.manual = &compactReq{lo, hi}
	db.bgCond.Broadcast()
	for db.compactGen == gen && db.err == nil && !db.closed {
		db.bgCond.Wait()
	}
	return db.errLocked()
}

// Close stops background work and closes all files. Unflushed memtable
// contents stay in the WAL and are replayed by the next Open.
func (db *DB) Close() error {
	db.mu.Lock()
	if db.closed {
		db.mu.Unlock()
		return ErrClosed
	}
	db.closed = true
	db.bgCond.Broadcast()
	db.mu.Unlock()
	<-db.bgDone

	db.mu.Lock()
	defer db.mu.Unlock()
	if err := db.closeFiles(); err != nil {
		return err
	}
	return db.err
}

func (db *DB) closeFiles() error {
	var err error
	if db.wal != nil {
		if db.opts.Sync == SyncNever && db.err == nil {
			err = db.wal.Sync()
		}
		if cerr := db.wal.Close(); err == nil {
			err = cerr
		}
		db.wal = nil
	}
	unrefAll(db.tables)
	db.tables = nil
	return err
}

// Stats is a snapshot of engine counters.
type Stats struct {
	Tables              int
	TableBytes          int64
	MemtableBytes       int
	WALSyncs            int64
	Flushes             int64
	Compactions         int64
	BloomNegatives      int64 // table lookups skipped by the Bloom filter
	BloomFalsePositives int64 // table lookups the filter allowed that found nothing
	TornTailsTruncated  int64
	ReplayedWALRecords  int64
}

// Stats returns current counters.
func (db *DB) Stats() Stats {
	db.mu.Lock()
	defer db.mu.Unlock()
	s := Stats{
		Tables:              len(db.tables),
		MemtableBytes:       db.mem.Size(),
		WALSyncs:            db.stats.walSyncs.Load(),
		Flushes:             db.stats.flushes.Load(),
		Compactions:         db.stats.compactions.Load(),
		BloomNegatives:      db.stats.bloomNegatives.Load(),
		BloomFalsePositives: db.stats.bloomFalsePositives.Load(),
		TornTailsTruncated:  db.stats.tornTailsTruncated.Load(),
		ReplayedWALRecords:  db.stats.replayedWALRecords.Load(),
	}
	for _, t := range db.tables {
		s.TableBytes += t.size
	}
	return s
}
