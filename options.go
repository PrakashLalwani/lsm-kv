package lsmkv

import "github.com/PrakashLalwani/lsm-kv/vfs"

// SyncPolicy controls when a write is acknowledged relative to fsync.
type SyncPolicy int

const (
	// SyncEveryWrite fsyncs the WAL once per Write before acknowledging it.
	SyncEveryWrite SyncPolicy = iota
	// SyncGroupCommit acknowledges a write only after an fsync, but writers
	// that queue up while one fsync is in flight share the next one. Same
	// durability as SyncEveryWrite, far fewer fsyncs under concurrency.
	SyncGroupCommit
	// SyncNever leaves flushing to the OS. A process crash loses nothing, a
	// power failure can lose acknowledged writes. Useful for benchmarks.
	SyncNever
)

// Options configures a DB. The zero value is usable.
type Options struct {
	// FS is the filesystem; defaults to the operating system.
	FS vfs.FS
	// Sync is the WAL fsync policy; defaults to SyncEveryWrite.
	Sync SyncPolicy
	// MemtableSize is the approximate size at which the memtable is frozen
	// and flushed to an SSTable. Default 4 MiB.
	MemtableSize int
	// BlockSize is the target size of an SSTable data block. Default 4 KiB.
	BlockSize int
	// BloomFPR is the target Bloom filter false-positive rate. Default 1%.
	BloomFPR float64
	// CompactionMinTables is how many adjacent, similarly sized tables
	// trigger a size-tiered compaction. Default 4.
	CompactionMinTables int
	// CompactionSizeRatio bounds max/min table size within a tier. Default 2.
	CompactionSizeRatio float64
	// DisableAutoCompaction leaves compaction to explicit Compact calls.
	DisableAutoCompaction bool
}

func (o Options) withDefaults() Options {
	if o.FS == nil {
		o.FS = vfs.Default
	}
	if o.MemtableSize <= 0 {
		o.MemtableSize = 4 << 20
	}
	if o.BlockSize <= 0 {
		o.BlockSize = 4 << 10
	}
	if o.BloomFPR <= 0 || o.BloomFPR >= 1 {
		o.BloomFPR = 0.01
	}
	if o.CompactionMinTables < 2 {
		o.CompactionMinTables = 4
	}
	if o.CompactionSizeRatio < 1 {
		o.CompactionSizeRatio = 2
	}
	return o
}
