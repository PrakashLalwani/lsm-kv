package lsmkv

import (
	"fmt"
	"math/rand"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/PrakashLalwani/lsm-kv/vfs"
)

// model is the expected contents of the store.
type model map[string]string

func (m model) apply(b *Batch) model {
	out := model{}
	for k, v := range m {
		out[k] = v
	}
	for _, op := range b.ops {
		if op.deleted {
			delete(out, string(op.key))
		} else {
			out[string(op.key)] = string(op.value)
		}
	}
	return out
}

func (m model) String() string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for i, k := range keys {
		keys[i] = k + "=" + m[k]
	}
	return strings.Join(keys, " ")
}

// crashWorkload drives a deterministic mix of multi-key batches, flushes and
// a compaction. It stops at the first error and returns the acknowledged
// state plus the batch that was in flight when the error hit, if any.
func crashWorkload(fs *vfs.MemFS, policy SyncPolicy) (acked model, pending *Batch) {
	acked = model{}
	db, err := Open("db", &Options{FS: fs, Sync: policy, BlockSize: 64, DisableAutoCompaction: true})
	if err != nil {
		return acked, nil
	}
	defer db.Close()
	rng := rand.New(rand.NewSource(1))
	for step := 0; step < 60; step++ {
		switch step {
		case 20, 40, 55:
			if db.Flush() != nil {
				return acked, nil
			}
		case 45:
			if db.Compact() != nil {
				return acked, nil
			}
		default:
			b := &Batch{}
			for n := 1 + rng.Intn(3); n > 0; n-- {
				k := fmt.Sprintf("k%02d", rng.Intn(12))
				if rng.Intn(4) == 0 {
					b.Delete([]byte(k))
				} else {
					b.Put([]byte(k), []byte(fmt.Sprintf("v%d", step)))
				}
			}
			if db.Write(b) != nil {
				return acked, b
			}
			acked = acked.apply(b)
		}
	}
	return acked, nil
}

// contents reads the whole store via Scan and cross-checks every key with Get.
func contents(t *testing.T, db *DB) model {
	t.Helper()
	got := model{}
	it := db.Scan(nil, nil)
	for it.Next() {
		got[string(it.Key())] = string(it.Value())
	}
	if err := it.Close(); err != nil {
		t.Fatalf("scan: %v", err)
	}
	for k, v := range got {
		if g, err := db.Get([]byte(k)); err != nil || string(g) != v {
			t.Fatalf("Get(%q) = %q, %v; scan saw %q", k, g, err, v)
		}
	}
	return got
}

// TestCrashAtEveryDurabilityPoint crashes the workload at each fsync, directory
// fsync and rename it performs, with torn unsynced tails, then crashes once more
// part-way through recovery. After the final recovery:
//   - every acknowledged write is present;
//   - the in-flight batch is either entirely present or entirely absent;
//   - every table and WAL passes its checksums (Open and a full scan succeed);
//   - the store accepts new writes and survives a clean restart.
func TestCrashAtEveryDurabilityPoint(t *testing.T) {
	for _, policy := range []SyncPolicy{SyncEveryWrite, SyncGroupCommit} {
		dry := vfs.NewMem()
		crashWorkload(dry, policy)
		total := dry.DurabilityPoints()
		for k := 1; k <= total; k++ {
			fs := vfs.NewMem()
			fs.CrashAfter(k)
			acked, pending := crashWorkload(fs, policy)
			rng := rand.New(rand.NewSource(int64(k)))
			after := fs.Crash(rng)

			after.CrashAfter(1 + k%4)
			if db, err := Open("db", &Options{FS: after}); err == nil {
				db.Close()
			}
			after = after.Crash(rng)

			where := fmt.Sprintf("policy %d, crash at point %d of %d", policy, k, total)
			db, err := Open("db", &Options{FS: after, Sync: policy})
			if err != nil {
				t.Fatalf("%s: reopen failed: %v", where, err)
			}
			got := contents(t, db)
			if got.String() != acked.String() && (pending == nil || got.String() != acked.apply(pending).String()) {
				t.Fatalf("%s:\n got     %v\n acked   %v\n pending %v", where, got, acked, pending)
			}
			if err := db.Put([]byte("after-crash"), []byte("ok")); err != nil {
				t.Fatalf("%s: write after recovery: %v", where, err)
			}
			db.Close()
			db = mustOpen(t, "db", Options{FS: after})
			got["after-crash"] = "ok"
			if again := contents(t, db); again.String() != got.String() {
				t.Fatalf("%s: clean restart changed state:\n %v\n %v", where, again, got)
			}
			db.Close()
		}
		t.Logf("policy %d: verified %d crash points", policy, total)
	}
}

// Concurrent writers under group commit share fsyncs. Crash at random points
// and check that no writer's acknowledged write was lost.
func TestCrashDuringConcurrentGroupCommit(t *testing.T) {
	for seed := int64(0); seed < 20; seed++ {
		rng := rand.New(rand.NewSource(seed))
		fs := vfs.NewMem()
		db := mustOpen(t, "db", Options{FS: fs, Sync: SyncGroupCommit, MemtableSize: 2 << 10})
		fs.CrashAfter(5 + rng.Intn(60))

		const writers = 6
		acked := make([][]string, writers)
		var wg sync.WaitGroup
		for w := 0; w < writers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; ; i++ {
					k := fmt.Sprintf("w%d-%04d", w, i)
					if db.Put([]byte(k), []byte(k)) != nil {
						return
					}
					acked[w] = append(acked[w], k)
				}
			}()
		}
		wg.Wait()
		after := fs.Crash(rng)
		db.Close()

		db = mustOpen(t, "db", Options{FS: after})
		got := contents(t, db)
		for w := range acked {
			for _, k := range acked[w] {
				if got[k] != k {
					t.Fatalf("seed %d: acknowledged %s lost", seed, k)
				}
			}
			// At most the one write that failed may additionally have survived.
			extra := 0
			for k := range got {
				if strings.HasPrefix(k, fmt.Sprintf("w%d-", w)) {
					extra++
				}
			}
			if extra-len(acked[w]) > 1 {
				t.Fatalf("seed %d: writer %d has %d keys, acknowledged %d", seed, w, extra, len(acked[w]))
			}
		}
		db.Close()
	}
}
