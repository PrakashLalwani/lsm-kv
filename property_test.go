package lsmkv

import (
	"bytes"
	"fmt"
	"math/rand"
	"sort"
	"testing"

	"github.com/PrakashLalwani/lsm-kv/vfs"
)

// TestPropertyAgainstMap runs random sequences of put, delete, batch, get,
// scan, flush, compact and crash-and-reopen against both the engine and a
// plain map, and requires them to agree after every read. Small memtables and
// blocks make background flushes and size-tiered compactions frequent, so
// crashes land in the middle of them.
func TestPropertyAgainstMap(t *testing.T) {
	seeds := 150
	if testing.Short() {
		seeds = 20
	}
	for seed := int64(0); seed < int64(seeds); seed++ {
		runProperty(t, seed)
	}
}

func runProperty(t *testing.T, seed int64) {
	rng := rand.New(rand.NewSource(seed))
	fs := vfs.NewMem()
	opts := Options{
		FS:                  fs,
		Sync:                SyncPolicy(seed % 2),
		MemtableSize:        256 + rng.Intn(1024),
		BlockSize:           64 + rng.Intn(256),
		CompactionMinTables: 2 + rng.Intn(3),
	}
	db := mustOpen(t, "db", opts)
	m := model{}
	key := func() string { return fmt.Sprintf("k%03d", rng.Intn(80)) }

	for op := 0; op < 400; op++ {
		fail := func(format string, args ...any) {
			t.Helper()
			t.Fatalf("seed %d op %d: %s", seed, op, fmt.Sprintf(format, args...))
		}
		switch r := rng.Intn(100); {
		case r < 40:
			k, v := key(), fmt.Sprintf("v%d-%d", op, rng.Intn(1000))
			if err := db.Put([]byte(k), []byte(v)); err != nil {
				fail("put: %v", err)
			}
			m[k] = v
		case r < 55:
			k := key()
			if err := db.Delete([]byte(k)); err != nil {
				fail("delete: %v", err)
			}
			delete(m, k)
		case r < 62:
			b := &Batch{}
			for n := 2 + rng.Intn(3); n > 0; n-- {
				if rng.Intn(3) == 0 {
					b.Delete([]byte(key()))
				} else {
					b.Put([]byte(key()), []byte(fmt.Sprintf("b%d", op)))
				}
			}
			if err := db.Write(b); err != nil {
				fail("batch: %v", err)
			}
			m = m.apply(b)
		case r < 75:
			k := key()
			v, err := db.Get([]byte(k))
			want, ok := m[k]
			if ok != (err == nil) || string(v) != want {
				fail("Get(%s) = %q, %v; model has %q, %v", k, v, err, want, ok)
			}
		case r < 85:
			lo, hi := key(), key()
			if lo > hi {
				lo, hi = hi, lo
			}
			if got, want := scanAll(t, db, lo, hi), modelScan(m, lo, hi); got != want {
				fail("Scan[%s,%s):\n got  %s\n want %s", lo, hi, got, want)
			}
		case r < 89:
			if err := db.Flush(); err != nil {
				fail("flush: %v", err)
			}
		case r < 92:
			if err := db.Compact(); err != nil {
				fail("compact: %v", err)
			}
		default:
			// Power loss: every acknowledged write was fsynced, so the model is
			// unchanged. A background flush or compaction may be mid-way.
			after := fs.Crash(rng)
			db.Close()
			fs, opts.FS = after, after
			var err error
			if db, err = Open("db", &opts); err != nil {
				fail("reopen after crash: %v", err)
			}
		}
	}
	if got, want := scanAll(t, db, "", ""), modelScan(m, "", ""); got != want {
		t.Fatalf("seed %d: final scan:\n got  %s\n want %s", seed, got, want)
	}
	db.Close()
}

func modelScan(m model, lo, hi string) string {
	var keys []string
	for k := range m {
		if k >= lo && (hi == "" || k < hi) {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	var b bytes.Buffer
	for i, k := range keys {
		if i > 0 {
			b.WriteByte(' ')
		}
		b.WriteString(k + "=" + m[k])
	}
	return b.String()
}
