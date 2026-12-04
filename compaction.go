package lsmkv

import (
	"slices"
	"sync/atomic"

	"github.com/PrakashLalwani/lsm-kv/internal/sstable"
	"github.com/PrakashLalwani/lsm-kv/vfs"
)

// table is a live SSTable. It is reference counted so that a compaction can
// retire it while a Get or Scan is still reading it: the file is deleted when
// the last reference goes away.
type table struct {
	num      uint64
	size     int64
	r        *sstable.Reader
	fs       vfs.FS
	path     string
	refs     atomic.Int32
	obsolete atomic.Bool
}

func (t *table) ref() { t.refs.Add(1) }

func (t *table) unref() {
	if t.refs.Add(-1) == 0 {
		t.r.Close()
		if t.obsolete.Load() {
			t.fs.Remove(t.path)
		}
	}
}

// refTables returns the current tables with a reference taken on each.
// db.mu must be held.
func (db *DB) refTables() []*table {
	tables := slices.Clone(db.tables)
	for _, t := range tables {
		t.ref()
	}
	return tables
}

func unrefAll(tables []*table) {
	for _, t := range tables {
		t.unref()
	}
}

func (db *DB) openTable(num uint64) (*table, error) {
	path := db.path(tableName(num))
	f, err := db.fs.Open(path)
	if err != nil {
		return nil, err
	}
	r, err := sstable.Open(f)
	if err != nil {
		f.Close()
		return nil, err
	}
	size, err := f.Size()
	if err != nil {
		r.Close()
		return nil, err
	}
	t := &table{num: num, size: size, r: r, fs: db.fs, path: path}
	t.refs.Store(1)
	return t, nil
}

// writeTable writes it to a new SSTable, fsyncs it, and opens it. It returns
// a nil table if nothing survived (every entry was a dropped tombstone).
func (db *DB) writeTable(num uint64, it internalIterator, dropTombstones bool) (*table, error) {
	path := db.path(tableName(num))
	f, err := db.fs.Create(path)
	if err != nil {
		return nil, err
	}
	w := sstable.NewWriter(f, db.opts.BlockSize, db.opts.BloomFPR)
	for it.SeekGE(nil); it.Valid(); it.Next() {
		if dropTombstones && it.Deleted() {
			continue
		}
		if err := w.Add(it.Key(), it.Value(), it.Deleted()); err != nil {
			f.Close()
			return nil, err
		}
	}
	if err := it.Err(); err != nil {
		f.Close()
		return nil, err
	}
	if w.Count() == 0 {
		f.Close()
		db.fs.Remove(path)
		return nil, nil
	}
	if _, err := w.Finish(); err != nil {
		return nil, err
	}
	return db.openTable(num)
}

func (db *DB) buildManifest(tables []*table, logNum uint64) *manifest {
	m := &manifest{NextFile: db.nextFile, LogNumber: logNum, Tables: []manifestTable{}}
	for _, t := range tables {
		m.Tables = append(m.Tables, manifestTable{Num: t.num, Size: t.size})
	}
	return m
}

// installTables durably records a new table list and only then makes it
// current. db.mu is held on entry and exit but released for the I/O; this is
// safe because only the background goroutine changes the table list.
func (db *DB) installTables(tables []*table, logNum uint64) error {
	m := db.buildManifest(tables, logNum)
	db.mu.Unlock()
	err := writeManifest(db.fs, db.dir, m)
	db.mu.Lock()
	if err != nil {
		return err
	}
	db.tables, db.logNumber = tables, logNum
	return nil
}

// backgroundLoop runs flushes and compactions one at a time.
func (db *DB) backgroundLoop() {
	defer close(db.bgDone)
	db.mu.Lock()
	defer db.mu.Unlock()
	for !db.closed && db.err == nil {
		var err error
		if db.imm != nil {
			err = db.flushMemtable()
		} else if req := db.manual; req != nil {
			db.manual = nil
			hi := req.hi
			if hi < 0 || hi > len(db.tables) {
				hi = len(db.tables)
			}
			err = db.compact(req.lo, hi)
			db.compactGen++
		} else if lo, hi, ok := db.pickCompaction(); ok {
			err = db.compact(lo, hi)
		} else {
			db.bgCond.Wait()
			continue
		}
		if err != nil {
			db.setErr(err)
		}
		db.bgCond.Broadcast()
	}
}

// flushMemtable writes the frozen memtable to a new, newest SSTable. Once the
// MANIFEST naming it is durable, the WALs that covered it are deleted.
func (db *DB) flushMemtable() error {
	imm, logNum := db.imm, db.walNum
	num := db.nextFile
	db.nextFile++
	db.mu.Unlock()
	t, err := db.writeTable(num, imm.NewIterator(), false)
	db.mu.Lock()
	if err != nil {
		return err
	}
	tables := slices.Clone(db.tables)
	if t != nil {
		tables = append([]*table{t}, tables...)
	}
	if err := db.installTables(tables, logNum); err != nil {
		// Leave the file: whether the MANIFEST rename reached disk is unknown,
		// and the next Open deletes it if it is unreferenced.
		if t != nil {
			t.unref()
		}
		return err
	}
	db.imm = nil
	db.stats.flushes.Add(1)
	if names, err := db.fs.List(db.dir); err == nil {
		for _, name := range names {
			if num, ext, ok := parseName(name); ok && ext == "wal" && num < logNum {
				db.fs.Remove(db.path(name))
			}
		}
	}
	return nil
}

// pickCompaction implements size-tiered compaction: find a run of at least
// CompactionMinTables adjacent tables whose sizes are within
// CompactionSizeRatio of each other. Only adjacent tables may be merged,
// because the merged output takes a single position in the newest-to-oldest
// order; merging around a table would reorder versions.
func (db *DB) pickCompaction() (lo, hi int, ok bool) {
	if db.opts.DisableAutoCompaction {
		return 0, 0, false
	}
	ts := db.tables
	for lo = 0; lo < len(ts); lo++ {
		small, large := ts[lo].size, ts[lo].size
		for hi = lo + 1; hi < len(ts); hi++ {
			s := ts[hi].size
			if float64(max(large, s)) > float64(min(small, s))*db.opts.CompactionSizeRatio {
				break
			}
			small, large = min(small, s), max(large, s)
		}
		if hi-lo >= db.opts.CompactionMinTables {
			return lo, hi, true
		}
	}
	return 0, 0, false
}

// compact merges tables[lo:hi] into one table, keeping only the newest
// version of each key. Tombstones are dropped only when the run includes the
// oldest table: otherwise an older table may still hold a value the
// tombstone is hiding, and dropping it would resurrect that value.
func (db *DB) compact(lo, hi int) error {
	if lo < 0 || hi-lo < 1 {
		return nil
	}
	inputs := slices.Clone(db.tables[lo:hi])
	dropTombstones := hi == len(db.tables)
	num := db.nextFile
	db.nextFile++
	db.mu.Unlock()
	iters := make([]internalIterator, len(inputs))
	for i, t := range inputs {
		iters[i] = t.r.NewIterator()
	}
	out, err := db.writeTable(num, newMergeIter(iters), dropTombstones)
	db.mu.Lock()
	if err != nil {
		return err
	}
	tables := slices.Clone(db.tables[:lo])
	if out != nil {
		tables = append(tables, out)
	}
	tables = append(tables, db.tables[hi:]...)
	if err := db.installTables(tables, db.logNumber); err != nil {
		if out != nil {
			out.unref()
		}
		return err
	}
	for _, t := range inputs {
		t.obsolete.Store(true)
		t.unref()
	}
	db.stats.compactions.Add(1)
	return nil
}
