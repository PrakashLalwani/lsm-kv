package lsmkv

import (
	"fmt"
	"sync/atomic"
	"testing"
)

// Benchmarks run against the real filesystem in a temporary directory, so
// their numbers depend heavily on the machine, the filesystem and, for the
// synced variants, on how long the disk takes to honour an fsync.

func benchKey(i int) []byte { return []byte(fmt.Sprintf("key%09d", i)) }

var benchValue = make([]byte, 100)

func BenchmarkPut(b *testing.B) {
	for _, tc := range []struct {
		name   string
		policy SyncPolicy
	}{{"NoSync", SyncNever}, {"SyncEveryWrite", SyncEveryWrite}} {
		b.Run(tc.name, func(b *testing.B) {
			db := mustOpen(b, b.TempDir(), Options{Sync: tc.policy})
			defer db.Close()
			b.SetBytes(int64(len(benchValue) + 12))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := db.Put(benchKey(i), benchValue); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// Many goroutines writing with group commit share each fsync.
func BenchmarkPutParallelGroupCommit(b *testing.B) {
	db := mustOpen(b, b.TempDir(), Options{Sync: SyncGroupCommit})
	defer db.Close()
	var n atomic.Int64
	b.SetParallelism(16)
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if err := db.Put(benchKey(int(n.Add(1))), benchValue); err != nil {
				b.Error(err)
				return
			}
		}
	})
	b.StopTimer()
	b.ReportMetric(float64(b.N)/float64(db.Stats().WALSyncs), "writes/fsync")
}

const benchKeys = 100000

// loaded returns a DB holding benchKeys keys spread over several SSTables.
func loaded(b *testing.B) *DB {
	db := mustOpen(b, b.TempDir(), Options{Sync: SyncNever, MemtableSize: 1 << 20})
	for i := 0; i < benchKeys; i++ {
		if err := db.Put(benchKey(i*2), benchValue); err != nil {
			b.Fatal(err)
		}
	}
	if err := db.Flush(); err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	return db
}

func BenchmarkGetHit(b *testing.B) {
	db := loaded(b)
	defer db.Close()
	for i := 0; i < b.N; i++ {
		if _, err := db.Get(benchKey((i % benchKeys) * 2)); err != nil {
			b.Fatal(err)
		}
	}
}

// Odd keys were never written: almost every table is ruled out by its filter.
func BenchmarkGetMiss(b *testing.B) {
	db := loaded(b)
	defer db.Close()
	for i := 0; i < b.N; i++ {
		if _, err := db.Get(benchKey((i%benchKeys)*2 + 1)); err != ErrNotFound {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	s := db.Stats()
	b.ReportMetric(float64(s.BloomNegatives)/float64(b.N), "tables-skipped/op")
}

func BenchmarkScan100(b *testing.B) {
	db := loaded(b)
	defer db.Close()
	for i := 0; i < b.N; i++ {
		it := db.Scan(benchKey((i*997)%benchKeys*2), nil)
		for n := 0; n < 100 && it.Next(); n++ {
		}
		if err := it.Close(); err != nil {
			b.Fatal(err)
		}
	}
}
