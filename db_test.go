package lsmkv

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/PrakashLalwani/lsm-kv/vfs"
)

func mustOpen(t testing.TB, dir string, o Options) *DB {
	t.Helper()
	db, err := Open(dir, &o)
	if err != nil {
		t.Fatal(err)
	}
	return db
}

func mustGet(t testing.TB, db *DB, key, want string) {
	t.Helper()
	v, err := db.Get([]byte(key))
	if want == "" {
		if !errors.Is(err, ErrNotFound) {
			t.Fatalf("Get(%q) = %q, %v; want ErrNotFound", key, v, err)
		}
		return
	}
	if err != nil || string(v) != want {
		t.Fatalf("Get(%q) = %q, %v; want %q", key, v, err, want)
	}
}

func scanAll(t testing.TB, db *DB, start, end string) string {
	t.Helper()
	var s, e []byte
	if start != "" {
		s = []byte(start)
	}
	if end != "" {
		e = []byte(end)
	}
	it := db.Scan(s, e)
	var parts []string
	for it.Next() {
		parts = append(parts, string(it.Key())+"="+string(it.Value()))
	}
	if err := it.Close(); err != nil {
		t.Fatal(err)
	}
	return strings.Join(parts, " ")
}

func TestReadsAcrossMemtableTablesAndCompaction(t *testing.T) {
	db := mustOpen(t, "db", Options{FS: vfs.NewMem(), DisableAutoCompaction: true})
	defer db.Close()

	db.Put([]byte("a"), []byte("1"))
	db.Put([]byte("b"), []byte("1"))
	db.Put([]byte("c"), []byte("1"))
	db.Flush() // table 1: a b c
	db.Put([]byte("b"), []byte("2"))
	db.Delete([]byte("c"))
	db.Flush() // table 2 shadows b and deletes c
	db.Put([]byte("d"), []byte("3"))
	db.Delete([]byte("a")) // memtable

	want := "b=2 d=3"
	for _, stage := range []string{"before compaction", "after compaction", "after reopen"} {
		if got := scanAll(t, db, "", ""); got != want {
			t.Fatalf("%s: scan = %q, want %q", stage, got, want)
		}
		mustGet(t, db, "a", "")
		mustGet(t, db, "b", "2")
		mustGet(t, db, "c", "")
		mustGet(t, db, "d", "3")
		if got := scanAll(t, db, "b", "d"); got != "b=2" {
			t.Fatalf("%s: bounded scan = %q", stage, got)
		}
		switch stage {
		case "before compaction":
			if err := db.Compact(); err != nil {
				t.Fatal(err)
			}
			if s := db.Stats(); s.Tables != 1 || s.Compactions != 1 {
				t.Fatalf("after compaction: %+v", s)
			}
		case "after compaction":
			// Full compaction includes the oldest table, so tombstones are gone.
			if n := db.tables[0].r.Len(); n != 2 {
				t.Fatalf("compacted table has %d entries, want 2 live keys", n)
			}
			fs := db.opts.FS
			db.Close()
			db = mustOpen(t, "db", Options{FS: fs, DisableAutoCompaction: true})
		}
	}
}

// A tombstone must outlive a compaction that does not include the oldest
// table, or the value it hides comes back from the dead.
func TestTombstoneKeptByPartialCompaction(t *testing.T) {
	db := mustOpen(t, "db", Options{FS: vfs.NewMem(), DisableAutoCompaction: true})
	defer db.Close()
	db.Put([]byte("k"), []byte("old"))
	db.Flush() // oldest table holds k=old
	db.Delete([]byte("k"))
	db.Flush()
	db.Put([]byte("x"), []byte("y"))
	db.Flush()

	if err := db.compactRange(0, 2); err != nil { // the two newest tables only
		t.Fatal(err)
	}
	if n := len(db.tables); n != 2 {
		t.Fatalf("%d tables after partial compaction, want 2", n)
	}
	if db.tables[0].r.Len() != 2 {
		t.Fatalf("merged table should hold x and the tombstone for k, has %d entries", db.tables[0].r.Len())
	}
	mustGet(t, db, "k", "")
	if got := scanAll(t, db, "", ""); got != "x=y" {
		t.Fatalf("scan = %q", got)
	}
}

func TestAutoFlushAndSizeTieredCompaction(t *testing.T) {
	db := mustOpen(t, "db", Options{FS: vfs.NewMem(), MemtableSize: 2 << 10, CompactionMinTables: 3})
	defer db.Close()
	for i := 0; i < 3000; i++ {
		k := fmt.Sprintf("key%04d", i%700)
		if err := db.Put([]byte(k), []byte(fmt.Sprintf("v%d", i))); err != nil {
			t.Fatal(err)
		}
	}
	db.Flush()
	s := db.Stats()
	if s.Flushes < 10 || s.Compactions == 0 {
		t.Fatalf("expected many flushes and some compactions: %+v", s)
	}
	for i := 2300; i < 3000; i++ {
		mustGet(t, db, fmt.Sprintf("key%04d", i%700), fmt.Sprintf("v%d", i))
	}
}

func TestBloomFilterSkipsTables(t *testing.T) {
	db := mustOpen(t, "db", Options{FS: vfs.NewMem(), DisableAutoCompaction: true})
	defer db.Close()
	for tbl := 0; tbl < 5; tbl++ {
		for i := 0; i < 200; i++ {
			db.Put([]byte(fmt.Sprintf("t%d-%d", tbl, i)), []byte("v"))
		}
		db.Flush()
	}
	for i := 0; i < 1000; i++ {
		mustGet(t, db, fmt.Sprintf("missing-%d", i), "")
	}
	s := db.Stats()
	if total := s.BloomNegatives + s.BloomFalsePositives; total != 5000 || s.BloomFalsePositives > 150 {
		t.Fatalf("5000 table probes expected, nearly all filtered: %+v", s)
	}
}

func TestGroupCommitSharesFsyncs(t *testing.T) {
	for _, policy := range []SyncPolicy{SyncEveryWrite, SyncGroupCommit} {
		fs := vfs.NewMem()
		fs.SyncLatency = time.Millisecond
		db := mustOpen(t, "db", Options{FS: fs, Sync: policy})
		const writers, each = 8, 25
		var wg sync.WaitGroup
		for w := 0; w < writers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; i < each; i++ {
					if err := db.Put([]byte(fmt.Sprintf("w%d-%d", w, i)), []byte("v")); err != nil {
						t.Error(err)
					}
				}
			}()
		}
		wg.Wait()
		syncs := db.Stats().WALSyncs
		t.Logf("policy %d: %d writes, %d WAL fsyncs", policy, writers*each, syncs)
		if policy == SyncEveryWrite && syncs != writers*each {
			t.Fatalf("SyncEveryWrite: %d fsyncs for %d writes", syncs, writers*each)
		}
		if policy == SyncGroupCommit && syncs > writers*each/2 {
			t.Fatalf("group commit did not batch: %d fsyncs for %d writes", syncs, writers*each)
		}
		db.Close()
	}
}

// An open iterator pins the tables it reads; compaction must not delete them
// underneath it.
func TestScanPinsTablesDuringCompaction(t *testing.T) {
	fs := vfs.NewMem()
	db := mustOpen(t, "db", Options{FS: fs, DisableAutoCompaction: true})
	defer db.Close()
	for i := 0; i < 4; i++ {
		db.Put([]byte(fmt.Sprintf("k%d", i)), []byte("v"))
		db.Flush()
	}
	it := db.Scan(nil, nil)
	it.Next()
	if err := db.Compact(); err != nil {
		t.Fatal(err)
	}
	n := 1
	for it.Next() {
		n++
	}
	if err := it.Close(); err != nil || n != 4 {
		t.Fatalf("scan over retired tables saw %d keys, err %v", n, err)
	}
	names, _ := fs.List("db")
	if ssts := strings.Count(strings.Join(names, " "), ".sst"); ssts != 1 {
		t.Fatalf("retired tables not deleted after iterator closed: %v", names)
	}
}

func TestReopenOnOperatingSystemFS(t *testing.T) {
	dir := t.TempDir()
	db := mustOpen(t, dir, Options{MemtableSize: 4 << 10})
	for i := 0; i < 500; i++ {
		db.Put([]byte(fmt.Sprintf("k%03d", i)), []byte(fmt.Sprintf("v%d", i)))
	}
	db.Delete([]byte("k007"))
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db = mustOpen(t, dir, Options{})
	defer db.Close()
	mustGet(t, db, "k007", "")
	mustGet(t, db, "k499", "v499")
	if s := db.Stats(); s.Tables == 0 || s.ReplayedWALRecords == 0 {
		t.Fatalf("expected data in both tables and the WAL: %+v", s)
	}
}
