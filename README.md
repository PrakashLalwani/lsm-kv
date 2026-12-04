# lsm-kv

[![ci](https://github.com/PrakashLalwani/lsm-kv/actions/workflows/ci.yml/badge.svg)](https://github.com/PrakashLalwani/lsm-kv/actions/workflows/ci.yml)

A small log-structured merge-tree (LSM) key-value storage engine in Go, built to
show how a storage engine works inside and, above all, how it stays correct
when the machine loses power at the worst possible moment.

It has a checksummed write-ahead log with group commit, a skiplist memtable,
SSTables with a sparse index and a Bloom filter, a merging read path, size-tiered
compaction, and an atomically swapped MANIFEST. A fault-injecting filesystem
crashes the engine at every fsync and rename it performs, and a property test
checks it against a plain Go map over thousands of random operations.

Standard library only. Go 1.23+.

```go
db, err := lsmkv.Open("/var/lib/demo", &lsmkv.Options{Sync: lsmkv.SyncGroupCommit})
if err != nil {
	log.Fatal(err)
}
defer db.Close()

db.Put([]byte("apple"), []byte("red"))       // durable once it returns
v, err := db.Get([]byte("apple"))              // "red"
db.Delete([]byte("apple"))                     // writes a tombstone

var b lsmkv.Batch                              // all-or-nothing across a crash
b.Put([]byte("a"), []byte("1"))
b.Delete([]byte("b"))
db.Write(&b)

it := db.Scan([]byte("a"), []byte("m"))        // live keys in [a, m)
for it.Next() {
	fmt.Printf("%s=%s\n", it.Key(), it.Value())
}
it.Close()
```

## Contents

- [Architecture](#architecture)
- [On-disk formats](#on-disk-formats)
- [LSM-trees versus B-trees: the RUM trade-off](#lsm-trees-versus-b-trees-the-rum-trade-off)
- [Why the WAL and the order of fsyncs matter](#why-the-wal-and-the-order-of-fsyncs-matter)
- [Bloom filter maths](#bloom-filter-maths)
- [Compaction: size-tiered versus leveled](#compaction-size-tiered-versus-leveled)
- [Tombstones and deleted-data resurrection](#tombstones-and-deleted-data-resurrection)
- [How this maps to LevelDB, RocksDB and Cassandra](#how-this-maps-to-leveldb-rocksdb-and-cassandra)
- [Testing crash safety](#testing-crash-safety)
- [Benchmarks](#benchmarks)
- [Limitations](#limitations)
- [Running it](#running-it)
- [How this was built](#how-this-was-built)

## Architecture

```
                 Put / Delete / Write(batch)
                            |
                 writer queue (leader + followers)
                            |
           1. append record(s) to WAL  ---->  000007.wal
           2. fsync (one per group)
           3. insert into memtable
                            |
   +------------------------v-------------------------+
   | memtable (skiplist, mutable)                     |   newest
   | immutable memtable (frozen, being flushed)       |
   | 000012.sst                                       |
   | 000009.sst                                       |
   | 000004.sst                                       |   oldest
   +--------------------------------------------------+
        ^ Get: first hit wins, Bloom filter checked before each table
        ^ Scan: k-way merge, newest version of each key, tombstones hidden

   background goroutine: flush immutable memtable -> new SSTable
                         size-tiered compaction of adjacent tables
                         each change committed by rewriting MANIFEST
```

| Path | What it does |
|---|---|
| `db.go` | `Open` and recovery, the write path with group commit, `Get`, `Scan`, `Flush`, `Close` |
| `compaction.go` | Reference-counted tables, memtable flush, size-tiered picking and merging |
| `iterator.go` | Heap-based merging iterator that hides shadowed versions and tombstones |
| `manifest.go` | MANIFEST encoding and the write-temp / fsync / rename / fsync-dir swap |
| `batch.go` | Atomic write batches and their WAL encoding |
| `internal/wal` | Length-prefixed, CRC32C-checksummed log records and torn-tail-aware replay |
| `internal/memtable` | Skiplist with tombstones and an approximate size for the flush trigger |
| `internal/sstable` | Table writer and reader: data blocks, sparse index, Bloom block, footer |
| `internal/bloom` | Bloom filter sized from a target false-positive rate |
| `vfs` | Filesystem interface, OS implementation, and `MemFS` with crash injection |

There are no sequence numbers. Within one memtable or one table a key appears
at most once, so the version of a key that wins is simply the one in the newest
source, and the table list is kept in strict newest-to-oldest order. That has a
consequence for compaction discussed below.

## On-disk formats

A database directory holds `MANIFEST`, one or two `NNNNNN.wal` files, and the
live `NNNNNN.sst` files. All checksums are CRC32C (Castagnoli).

**WAL record:** `crc32c(4) | length(4) | payload`. The checksum covers the
length and the payload. The payload is one encoded `Batch`, which is what makes
a batch atomic: its operations share one checksum.

**SSTable:**

```
[data block]...[data block][bloom block][index block][footer 48 bytes]

data block   entries: flags(1) uvarint(keyLen) uvarint(valueLen) key value
             + crc32c                 (flags bit 0 = tombstone)
bloom block  filter bits + k          + crc32c
index block  one entry per data block: uvarint(len) lastKey uvarint(offset) uvarint(length)
             + crc32c
footer       bloomOff bloomLen indexOff indexLen entryCount (5 x u64)
             magic(u32) crc32c-of-footer(u32)
```

The index is sparse: it has one entry per data block, not per key. A lookup
binary-searches it for the first block whose last key is at least the target,
reads that one block and scans it. Index and filter are loaded into memory when
the table is opened; data blocks are read on demand.

**MANIFEST:** `crc32c(4) | length(4) | JSON {next_file, log_number, tables[]}`.
`log_number` is the oldest WAL whose contents are not yet in an SSTable.

## LSM-trees versus B-trees: the RUM trade-off

The RUM conjecture (Athanassoulis et al., EDBT 2016) says an access method can
optimise at most two of **R**ead overhead, **U**pdate overhead and **M**emory
(space) overhead; improving two costs you the third. Storage engines are
compared on the corresponding amplification factors:

- **Write amplification:** bytes written to the device per byte of user data.
- **Read amplification:** I/Os (or tables probed) per point read.
- **Space amplification:** bytes on disk per byte of live data.

| | B-tree (in place) | LSM, leveled | LSM, size-tiered |
|---|---|---|---|
| Write amp | High for small records: a 100-byte update rewrites a whole page (4-16 KiB), plus the WAL. Random I/O. | Each byte is rewritten about `fanout` times per level, roughly 10-30x overall. Sequential I/O. | Each byte is rewritten about once per tier, `O(log N)`; the lowest of the three. |
| Read amp | About one path from root to leaf; upper levels are cached. | One table per level (plus every L0 table). | Many overlapping tables per key; Bloom filters remove most of the cost for point reads, not for scans. |
| Space amp | Pages are partly empty after splits (often ~1.3-1.5x). | Low, about `1 + 1/fanout` (~1.1x). | High: duplicates live until tiers merge, and merging the largest tier needs free space equal to its size (up to ~2x). |

LSM-trees buy write throughput by turning random writes into sequential ones
and deferring the sorting work to compaction. The price is paid on reads and in
background I/O, which is why Bloom filters and compaction policy dominate LSM
tuning. B-trees remain the better fit for read-heavy workloads with in-place
updates and predictable read latency.

## Why the WAL and the order of fsyncs matter

A memtable lives in RAM. Without a log, everything since the last flush is lost
in a crash. The log makes a write durable cheaply, with one sequential append
and one fsync, and the sorted structure is built later.

`write()` returning only means the bytes are in the OS page cache. Only `fsync`
puts them on stable storage, and a new file or a rename is durable only once
the **directory** has been fsynced. The steps below have to happen in this
order. Most of them are checked by deliberately breaking them and watching the
crash tests fail (see [Testing](#testing-crash-safety)):

1. **Acknowledge after fsync.** A write returns only after its WAL record is
   fsynced, and it is inserted into the memtable only after that, so no reader
   ever sees data that could vanish in a crash.
2. **Group commit.** Writers queue up. The writer at the head (the leader) appends its
   own record plus every record queued behind it, issues one fsync, applies all
   of them, then wakes the others. Durability is the same as one fsync per write.
   In one run of the test suite, 8 concurrent writers with a 1 ms fsync needed
   46 fsyncs for 200 writes.
3. **A new WAL file is created and its directory fsynced** before any write is
   acknowledged from it, otherwise the file itself can vanish after a crash.
4. **Flush:** write the SSTable, fsync it, then commit a new MANIFEST that names it
   (write `MANIFEST.tmp`, fsync, rename over `MANIFEST`, fsync the directory).
   **Only then** delete the WALs it replaces. Delete them earlier and a crash
   loses data; reference the table before it is fsynced and a crash leaves the
   MANIFEST pointing at garbage.
5. **Compaction:** the same commit protocol; the input tables are deleted only
   after the new MANIFEST is durable, and only when no running `Get` or `Scan`
   still holds a reference to them.
6. **Torn tails:** a crash during an append can leave half a record. Replay
   stops at the first record that is short or fails its CRC, **truncates the file
   there and fsyncs** before appending again. Without the truncation, new records
   are written after garbage and the next replay stops at the garbage, silently
   dropping writes that were acknowledged.
7. **Errors are sticky.** If a WAL write or fsync fails, the DB refuses further
   writes. After a failed fsync the kernel may already have dropped the dirty
   pages and marked them clean, so retrying can "succeed" without the data
   reaching disk (PostgreSQL's 2018 "fsyncgate"). The only safe recovery is to
   reopen and replay.

If a MANIFEST commit fails part-way, the engine does not delete the new table:
whether the rename reached disk is unknown, and `Open` removes unreferenced
files once it knows which MANIFEST won.

## Bloom filter maths

A Bloom filter is an `m`-bit array with `k` hash functions. Insert sets `k` bits;
lookup reports "maybe present" only if all `k` are set. False negatives are
impossible; false positives happen when other keys have set all `k` bits.

After inserting `n` keys, the probability that a given bit is still 0 is

```
(1 - 1/m)^(k*n)  ≈  e^(-k*n/m)
```

so the false-positive rate is

```
p ≈ (1 - e^(-k*n/m))^k
```

For fixed `m/n` this is smallest at `k = (m/n) · ln 2`, where each bit is set
with probability 1/2, giving `p = 2^-k`. Solving for the size:

```
m/n = -ln(p) / (ln 2)^2  ≈  1.44 · log2(1/p)      k = -log2(p)
```

| target `p` | bits per key | `k` | measured in `bloom_test.go` (20,000 keys, 200,000 probes) |
|---|---|---|---|
| 10% | 4.8 | 3 | 10.07% |
| 1% | 9.6 | 7 | 1.00% |
| 0.1% | 14.4 | 10 | 0.10% |

Each 10x cut in false positives costs about 4.8 more bits per key. Rather than
`k` independent hashes, the filter uses double hashing, `g_i(x) = h1(x) + i·h2(x)`,
from one 64-bit hash (Kirsch and Mitzenmacher, 2006), which keeps the same
asymptotic false-positive rate.

What it buys: a lookup for a missing key in a store with `T` tables reads about
`p · T` data blocks instead of `T`. `BenchmarkGetMiss` reports how many tables
the filter skipped per lookup, and `Stats()` counts filter negatives and false
positives. Filters help point reads only. A range scan cannot use them.

The target rate is `Options.BloomFPR` (default 1%).

## Compaction: size-tiered versus leveled

Flushes produce many small tables, and every one of them is a place a read may
have to look. Compaction merges tables to bound read and space amplification,
paying for it in write amplification.

**Size-tiered (implemented here).** Tables of similar size form a tier; when a
tier has enough members they are merged into one larger table, which joins a
higher tier. In this engine, `pickCompaction` looks for at least
`CompactionMinTables` (default 4) **adjacent** tables whose sizes are within
`CompactionSizeRatio` (default 2x) of each other. The merge keeps only the
newest version of each key. `Compact()` merges everything into one table.

The adjacency requirement comes from having no sequence numbers. A merged
table takes one position in the newest-to-oldest order. If it merged tables 1
and 3 but not 2, a key in 1 and 2 would be resolved in the wrong order.
Cassandra can merge any set of tables because every cell has a write timestamp
and conflicts are resolved by timestamp, not by file position.

**Leveled.** Level 0 holds flushed tables, which may overlap. Each level below
holds non-overlapping tables and is about 10x larger than the one above. A
compaction picks one table at level `i` and rewrites it together with the
overlapping tables at level `i+1`.

| | Size-tiered | Leveled |
|---|---|---|
| Write amp | Low (each byte rewritten about once per tier) | High (about `fanout` per level) |
| Read amp | Higher: a key may be in one table per tier | Low: at most one table per level below L0 |
| Space amp | High: stale versions persist; a big merge needs about 2x temporary space | Low (~1.1x) |
| Suits | Write-heavy and insert-mostly workloads, time series | Read-heavy and update-heavy workloads, space-constrained disks |

Compactions run on the single background goroutine that also flushes. A long
compaction therefore delays the next flush, and once the next memtable fills,
writers stall in `makeRoomForWrite` until the flush runs. That stall is
deliberate backpressure; real engines soften it with parallel flush and
compaction threads and gradual write slowdowns.

## Tombstones and deleted-data resurrection

An LSM-tree cannot delete a key in place, because older values for it sit in
immutable tables. A delete writes a **tombstone**, a marker that shadows every
older version. Reads that meet a tombstone stop and report "not found", and
scans skip it.

The tombstone itself can only be discarded when nothing older can still hold
the key. If compaction drops a tombstone while an older table outside the
compaction still has the value, **the deleted value comes back**:

```
oldest  T1: k=old
        T2: k=<tombstone>
newest  T3: x=y

compact T3+T2 and drop the tombstone  ->  T1': x=y   and k=old is visible again
```

This engine drops tombstones only when the compaction includes the oldest
table (`dropTombstones := hi == len(db.tables)`), and
`TestTombstoneKeptByPartialCompaction` pins that behaviour down. LevelDB and
RocksDB apply the same rule per key range: a tombstone may be dropped when no
deeper level overlaps the key and no snapshot still needs the older version.

In a replicated store the same problem appears across machines. Cassandra keeps
tombstones for `gc_grace_seconds` (10 days by default). If a replica was down
when the delete happened and is not repaired within that window, the other
replicas may already have purged the tombstone, and repair copies the old value
back from the stale replica ("zombie" data). Tombstones also cost read
performance until they are purged, which is why delete-heavy and queue-like
workloads are a well-known LSM anti-pattern.

## How this maps to LevelDB, RocksDB and Cassandra

| Concept | lsm-kv | LevelDB | RocksDB | Cassandra |
|---|---|---|---|---|
| Write buffer | Skiplist memtable | Skiplist memtable | Pluggable memtable (skiplist by default) | Memtable per table |
| Log | WAL, one CRC32C record per batch | Log in 32 KiB blocks, records fragmented across blocks, CRC32C | Same format as LevelDB, plus recyclable logs | Commit log, segmented and shared by all tables |
| Durability default | fsync per write, or group commit | `WriteOptions.sync = false` | `WriteOptions.sync = false`; leader-based group commit | `commitlog_sync: periodic` (fsync every 10 s, acknowledged before fsync); `batch` and `group` modes available |
| Version ordering | Position of the source (newest first) | Sequence number in every internal key | Sequence numbers | Per-cell write timestamps (last write wins) |
| Snapshots | None | Yes, via sequence numbers | Yes, plus transactions | No; consistency is tunable per request |
| SSTable | Blocks, sparse index, whole-table Bloom, footer | Prefix-compressed blocks with restart points, index, optional filter block, metaindex, footer | Block-based table (also plain and cuckoo tables), full or partitioned filters, Bloom or Ribbon | Data, partition index, summary, Bloom filter, compression info, statistics (BIG format) |
| Bloom FPR knob | `BloomFPR` | Bits per key via `FilterPolicy` | Bits per key | `bloom_filter_fp_chance` per table |
| Compaction | Size-tiered over adjacent tables | Leveled | Leveled by default; universal (tiered) and FIFO | Size-tiered, leveled, time-window, and unified (5.0) |
| Table set | MANIFEST rewritten whole, swapped by rename | MANIFEST is a log of version edits; `CURRENT` names it | Same as LevelDB | Each SSTable is self-describing; no central manifest |
| Torn or corrupt log | Stop at first bad record, truncate | Reports and skips corrupt records unless `paranoid_checks` is set | `WALRecoveryMode`: point-in-time (default), tolerate corrupted tail, absolute consistency, skip any corrupted | Tolerates a truncated tail; other corruption fails startup unless replay errors are explicitly ignored |
| Compression | None | Snappy per block | Per block, per level (LZ4, ZSTD and others) | Per SSTable chunk (LZ4 by default) |

The closest RocksDB equivalent of this engine's WAL replay is
`kPointInTimeRecovery`, which replays up to the first corrupt record and
discards everything after it. Treating any bad record as the end of the log is
right for a torn tail but would also hide mid-log corruption. A stricter mode
would refuse to open when valid records follow a bad one.

## Testing crash safety

The tests run against `vfs.MemFS`, an in-memory filesystem that models what a
power cut can destroy:

- a file's bytes are durable only up to its last `Sync`;
- a create, rename or remove is durable only after its directory is synced;
- `Crash(rng)` freezes the running filesystem and returns a new one holding only
  durable state, and with `rng` it also keeps a random prefix of each file's
  unsynced appended bytes, producing torn records;
- `CrashAfter(n)` makes the `n`-th durability point (`Sync`, `SyncDir` or
  `Rename`) crash instead of taking effect.

**`TestCrashAtEveryDurabilityPoint`** runs a deterministic workload (multi-key
batches, flushes, a full compaction) once to count its durability points (84),
then for every point `k` and both safe sync policies it:

1. crashes at point `k`, with torn tails;
2. reopens and crashes again part-way through recovery;
3. recovers for real and checks that every acknowledged batch is present, that
   the batch in flight is either fully present or fully absent, and that `Scan`
   and `Get` agree and every checksum passes;
4. writes again, closes cleanly, reopens, and checks nothing changed.

**`TestCrashDuringConcurrentGroupCommit`** crashes six concurrent writers at
random points under group commit and checks that no acknowledged write was lost.

**`TestPropertyAgainstMap`** runs 150 seeds of 400 random operations (put,
delete, batch, get, scan, flush, compact, power-loss-and-reopen) with tiny
memtables and blocks, so background flushes and compactions are constantly in
progress when the crash hits. After every read the engine must match a Go map.

To check that these tests can actually fail, each of the following bugs was
introduced on purpose, and the suite caught every one:

| Injected bug | Caught by |
|---|---|
| Drop tombstones in every compaction | `TestTombstoneKeptByPartialCompaction` |
| Skip truncating the torn WAL tail | `TestCrashAtEveryDurabilityPoint` |
| No directory fsync after creating a WAL | `TestCrashDuringConcurrentGroupCommit`, `TestPropertyAgainstMap` |
| No fsync of a new SSTable | `TestCrashAtEveryDurabilityPoint` |
| No fsync of `MANIFEST.tmp` before rename | `TestCrashAtEveryDurabilityPoint` |
| No directory fsync after the MANIFEST rename | `TestCrashAtEveryDurabilityPoint` |
| Merge iterator prefers the older version on ties | `TestCrashAtEveryDurabilityPoint` |
| Delete the active WAL after a flush | `TestCrashAtEveryDurabilityPoint` |
| Skip replaying the oldest live WAL | `TestCrashAtEveryDurabilityPoint` |

The crash model covers lost and torn writes, not every failure a real disk can
produce. Misdirected writes, latent sector errors and fsync failures on a live
system are only partly addressed: checksums detect the corruption, and the
sticky error stops writes after a failed fsync.

## Benchmarks

```
go test -run '^$' -bench . -benchtime=1s .
```

One run on an Apple-silicon laptop, inside a Docker container (linux/arm64,
12 CPUs), with the database on a bind-mounted host directory:

```
BenchmarkPut/NoSync                 1625 ns/op    68.90 MB/s
BenchmarkPut/SyncEveryWrite       441409 ns/op     0.25 MB/s
BenchmarkPutParallelGroupCommit     8786 ns/op    111.8 writes/fsync
BenchmarkGetHit                     1983 ns/op
BenchmarkGetMiss                     465 ns/op    6.93 tables-skipped/op
BenchmarkScan100                   20250 ns/op
```

Treat these as illustrative only. They depend heavily on the machine, the
filesystem, and above all on how long the device takes to honour an fsync;
container bind mounts add their own overhead. Numbers from another machine are
not comparable. What does carry over is the relative picture:

- an fsync per write costs about 270x a buffered append here;
- group commit recovers most of that under concurrency, at more than 100 writes per fsync;
- a miss is about 4x cheaper than a hit because the Bloom filter skips nearly
  every table without reading a block;
- there is no block cache, so a hit reads and checksums a block through the OS
  page cache on every call.

## Limitations

This is a teaching engine. Deliberately missing:

- **Single process.** There is no lock file; two processes opening the same
  directory will corrupt it.
- **No MVCC snapshots.** There are no sequence numbers. A `Scan` is not a
  point-in-time view, and concurrent writes may or may not appear in it.
- **No compression**, no prefix compression inside blocks, and no block cache.
- **Coarse compaction.** Each compaction writes one output table and requires
  the input tables to be adjacent. A full `Compact()` temporarily needs twice
  the space. Flush and compaction share one goroutine.
- **Whole-table index and filter in memory** for every open table, and every
  table stays open.
- **WAL recovery is point-in-time:** any bad record ends the log, including
  mid-log corruption (see the mapping table).
- No range deletes, TTLs, column families, or checksum scrubbing. Keys and values
  must fit in memory.

## Running it

Go is the only dependency. Without a local Go toolchain, Docker works:

```
docker run --rm -v "$PWD":/src -w /src golang:1.23 go test -race ./...
```

CI (`.github/workflows/ci.yml`) checks `gofmt`, runs `go vet`, and runs the full
suite with the race detector. `go test -short ./...` runs a reduced property test.

## How this was built

I wrote this while learning Go, to understand LSM storage engines properly
instead of only at whiteboard level. It is implemented from first principles
and from public descriptions of LSM-trees, Bloom filters and the systems
compared above, without copying code from any of them. I developed it with
AI-assisted tooling. I reviewed every change, and I own the design, the code
and any mistakes in it.

## License

MIT © 2026 Prakash Lalwani. See [LICENSE](LICENSE).
