package levisdb

import (
	"fmt"
	"log/slog"
	"math"
	"time"
)

// EntryKind identifies the kind of mutation carried by a WALEntry.
type EntryKind uint8

const (
	// EntryPut is a key set to a value.
	EntryPut EntryKind = iota
	// EntryDelete is a key removal (tombstone).
	EntryDelete
	// EntryDeleteRange removes every key in a half-open range. In a WALEntry of
	// this kind, Key is the inclusive range start and Value is the exclusive end.
	EntryDeleteRange
)

// WALEntry is one committed mutation delivered to a WALObserver in commit
// order. Key and Value are valid only for the duration of the Observe call; a
// consumer that retains them must copy.
type WALEntry struct {
	Seq  uint64    // monotonic log sequence number; a stable resume point
	Kind EntryKind // EntryPut, EntryDelete, or EntryDeleteRange
	Key  []byte    // mutation key; the range start for EntryDeleteRange
	// Value is the value for EntryPut, nil for EntryDelete, and the exclusive
	// range end for EntryDeleteRange.
	Value []byte
	// ExpiresAt is the absolute expiration as a Unix-second timestamp, or zero when
	// the entry has no TTL. A replica reproduces the original expiry exactly by
	// applying it as PutOptions.ExpiresAt, with no clock drift.
	ExpiresAt int64
}

// WALObserver taps the committed write stream so callers can build replication
// or change-data-capture without forking the engine.
//
// Observe is called synchronously after each configured WAL commit (after
// fsync unless NoSync is enabled), once per batch, in commit order. It MUST
// return quickly and MUST NOT block on I/O, panic, or call back into the
// database; a slow observer throttles all writes, while a panic terminates the
// live WAL with an error. Consumers that need async delivery do their own
// buffering.
//
// Delivery is at-least-once: after a crash a consumer resumes from its own
// stored Seq and may re-see entries, so consumers must be idempotent. Only the
// live stream is observed; the engine does not retain WAL history for lagging
// consumers.
type WALObserver interface {
	Observe(batch []WALEntry)
}

// Default option values. All are tunable so the engine can be calibrated to the
// workload.
const (
	// DefaultMemtableSize is 8 MiB: double LevelDB's 4 MiB write_buffer_size, which
	// shifts the memtable:FileSizeBase ratio from 2:1 to 4:1 so a flushed L0 table
	// (unsized; one file per flush) compresses to roughly the 2 MiB FileSizeBase,
	// aligning fresh files with the curve's base and producing fewer, larger tables
	// on bulk loads. The cost mirrors LevelDB's note: up to two buffers live in
	// memory and a larger buffer lengthens recovery replay.
	DefaultMemtableSize = 8 << 20
	DefaultTierRatio    = 4
	// DefaultMinCompactionTables is the fewest same-tier tables a non-bottom
	// compaction will merge. Below it the merge is skipped as not worth the read and
	// rewrite: a pair of disjoint tables relocated one tier deeper reclaims nothing.
	// Set to TierRatio so a tier that just reached the count trigger still merges,
	// but overlap scoping and the byte cap never whittle a merge down to a wasteful
	// two-table shuffle. A single disjoint table is relocated by a trivial move
	// (metadata-only depth change) instead, so this floor does not strand data.
	DefaultMinCompactionTables = 4
	// DefaultTombstoneCompactionRatio compacts a tier once half its entries are
	// tombstones, reclaiming delete-heavy data without waiting for the table-count
	// trigger. A negative value in Options disables it.
	DefaultTombstoneCompactionRatio = 0.5
	// DefaultL0SlowdownTables and DefaultL0StopTables set write backpressure a
	// few multiples above TierRatio: writes slow once the fresh tier is several
	// compactions behind, and stop before the backlog grows unbounded.
	DefaultL0SlowdownTables   = 16
	DefaultL0StopTables       = 24
	DefaultMaxLevels          = maxTierDepth + 1 // 8 tiers (depths 0..maxTierDepth)
	DefaultFileSizeBase       = 2 << 20          // 2 MiB
	DefaultFileSizeMultiplier = 2
	DefaultFileSizeMax        = DefaultFileSizeBase << (maxTierDepth - 1) // 128 MiB
	DefaultBloomBits          = 10
	DefaultBlockSize          = 4 << 10   // 4 KiB
	DefaultBlockCacheSize     = 256 << 20 // 256 MiB
	// DefaultValueThreshold is the value size at or above which a value is written to
	// a separate blob file instead of inline in the SSTable, WHEN value separation is
	// enabled. It is only a default for the threshold's magnitude; value separation
	// itself is off unless Options.ValueThreshold is set non-zero. 16 KiB keeps small
	// and medium values inline (one seek on read, and they compress and compact well)
	// while separating genuinely large values so compaction moves a pointer rather
	// than the value bytes.
	DefaultValueThreshold = 16 << 10 // 16 KiB
	// DefaultBlobFileSize is the size at which an append-only blob file rolls to a new
	// one. The blob file is the unit of value-separation garbage collection, so this
	// trades file count against reclaim granularity: smaller means more files but
	// finer reclaim, larger means fewer files but coarser. 256 MiB keeps the file
	// count manageable at hundreds of terabytes while still reclaiming in reasonable
	// chunks.
	DefaultBlobFileSize = 256 << 20 // 256 MiB
	DefaultMaxOpenFiles = 1000      // bounded open table descriptors, matching LevelDB
	DefaultFreshCodec   = CodecS2
	// DefaultBottomCodec is S2 too: zstd's slow encode dominated compaction on
	// large, compressible values (bottom-tier merges stalled). S2 keeps compaction
	// fast; zstd stays selectable and decodable for existing data.
	DefaultBottomCodec = CodecS2

	// DefaultWALSyncInterval bounds the NoSync crash-loss window when the caller
	// does not set one.
	DefaultWALSyncInterval = time.Second

	// DefaultWALSegmentBytes is the live-WAL size that triggers a checkpoint (flush
	// + rotate + retire). Smaller values keep the WAL and crash-recovery replay
	// smaller at the cost of more frequent flush barriers; larger values let a bulk
	// writer run longer between barriers.
	DefaultWALSegmentBytes = 64 << 20 // 64 MiB

	// defaultMaxCompactionFiles sets MaxCompactionBytes to this many FileSizeMax
	// files by default: large enough that ordinary tiers merge in one pass, small
	// enough to bound a runaway tier's single merge.
	defaultMaxCompactionFiles = 10

	// defaultTierByteTriggerFiles sets TierByteTrigger to this many FileSizeMax
	// files by default: a tier holding this many bytes is compacted even below the
	// count threshold, catching the "few large tables never reach the ratio" stall
	// without pre-empting the count trigger on ordinary fresh tiers. It is above
	// DefaultTierRatio * FileSizeMax (4 * 128 = 512 MiB), so the count trigger fires
	// first for a normal full tier; the density trigger only engages for 2-3 large
	// tables that together exceed 1 GiB yet stay below the count of 4.
	defaultTierByteTriggerFiles = 8

	// maxMemtableSize caps the flush threshold. The skiplist arena addresses
	// nodes by uint32 offset and grows slightly faster than the tracked entry
	// size (per-node header + level links), so the arena must never reach 2^32.
	// 2 GiB leaves ample headroom below that boundary.
	maxMemtableSize int64 = 2 << 30 // 2 GiB
)

// maxEntrySize caps a single key+value AND the cumulative bytes one batch may
// add (writeBatch), because a whole batch is applied before any flush check.
// The skiplist arena (uint32 offsets) and the data-block
// restart array (uint32 in-block offsets) both address data with 32-bit offsets,
// so data approaching those limits would wrap and silently corrupt. Together
// with the per-batch bound, mid-replay flushing on recovery, and MemtableSize <=
// maxMemtableSize, a memtable arena stays well below 2^32. 1 GiB leaves generous
// headroom while accommodating any realistic value. It is a var only so tests
// can lower it without allocating a gigabyte; it is otherwise constant.
var maxEntrySize = 1 << 30 // 1 GiB

// Options configures a levisdb database. The zero value is not valid; use
// DefaultOptions and adjust from there, or rely on fillDefaults which is
// applied by Open.
type Options struct {
	// Dir is the data directory. Required.
	Dir string

	// MemtableSize is the memtable flush threshold in bytes.
	MemtableSize int64

	// MemtableFlushInterval flushes the active memtable once it has held un-flushed
	// data for at least this long, even below MemtableSize. Without it a low-traffic
	// database can keep buffered writes in the memtable (and their WAL segments on
	// disk) indefinitely, widening the crash-recovery window and WAL footprint during
	// idle periods. The size trigger still flushes a full memtable sooner. Zero (the
	// default) disables the time trigger, leaving size-only flushing; a negative value
	// is rejected. Read-only opens never flush, so it is ignored there.
	MemtableFlushInterval time.Duration
	// TierRatio is the size-tiered compaction fan-out.
	TierRatio int

	// MinCompactionTables is the fewest tables a non-L0 tier must hold before the
	// compaction picker selects it, so each merge drains a substantial batch instead
	// of shuffling a couple of tables a tier deeper for little gain. A disjoint tier
	// (no key overlap, nothing to reclaim by merging in place) is otherwise left
	// alone, but once it grows past twice the fan-out ratio it is compacted anyway so
	// its tables descend into the next, larger tier and the table count stays bounded.
	// L0 is exempt (fresh flushes must always drain), as is a manual full compaction.
	// Zero uses the default (4); a value below 2 is raised to 2.
	MinCompactionTables int

	// TierByteTrigger compacts a tier once its aggregate on-disk size reaches this
	// many bytes, even if it holds fewer than TierRatio tables. The count trigger
	// alone lets a few large tables accumulate uncompacted (unbounded read
	// amplification); this density trigger bounds that. It fires only with at least
	// two tables in the tier, so a single table is never "compacted" alone. Zero
	// uses the default; a negative value disables the trigger, leaving only the
	// count and tombstone triggers.
	TierByteTrigger int64

	// TombstoneCompactionRatio triggers a tier's compaction once the fraction of
	// its entries that are tombstones (deletes) reaches this value, even if the
	// tier has fewer than TierRatio tables. This reclaims delete-heavy tiers early
	// by compacting them toward the bottom where tombstones and the values they
	// shadow are dropped. Must be in [0,1]. Zero uses the default; a negative
	// value disables the trigger, leaving only the table-count trigger.
	TombstoneCompactionRatio float64

	// L0SlowdownTables and L0StopTables apply write backpressure based on the
	// number of fresh-tier (depth 0) tables, so a write burst cannot outrun the
	// serialized compactor and grow the tier ladder without bound. When the
	// depth-0 table count reaches L0SlowdownTables, writes are briefly delayed; at
	// L0StopTables they block until the scheduler drains below the stop threshold.
	// L0StopTables must be >= L0SlowdownTables and TierRatio so compaction can
	// drain a stopped writer's backlog. Zero uses the defaults; a negative
	// value disables that threshold.
	L0SlowdownTables int
	L0StopTables     int

	// MaxLevels is the number of tiers in the ladder, 1..8. The deepest tier
	// merges in place so the ladder cannot grow without bound; fewer levels bound
	// read and recovery fan-out more tightly at the cost of larger bottom-tier
	// merges. Zero uses the default (8).
	MaxLevels uint8

	// FileSizeBase is the depth-0 base of the per-depth output size curve in bytes:
	// target(d) = min(FileSizeBase * FileSizeMultiplier^d, FileSizeMax). A memtable
	// flush (depth 0) is unsized (one file per flush), so the first target this
	// governs is the depth-1 compaction output at FileSizeBase * FileSizeMultiplier.
	FileSizeBase int64
	// FileSizeMultiplier grows the target size per tier depth.
	FileSizeMultiplier int
	// FileSizeMax caps the per-tier target size in bytes.
	FileSizeMax int64

	// MaxCompactionBytes caps the total input bytes merged in one non-bottom
	// compaction, so a large tier is drained in bounded steps rather than one
	// merge that ties up the serialized compactor. Bottom-tier compactions (which
	// drop tombstones) always merge the whole tier for GC correctness. Zero uses the
	// default; a negative value disables the cap.
	MaxCompactionBytes int64

	// DisableOverlapSelection turns off overlap-scoped compaction. By default a
	// non-bottom compaction merges only the largest group of key-overlapping tables
	// in the tier, so unrelated key ranges are not rewritten and a lookup touches at
	// most one output table per non-overlapping group. Set true to merge the whole
	// tier every time (the pre-overlap behavior).
	DisableOverlapSelection bool

	// ValueThreshold is the feature flag and size cutoff for value separation. When
	// zero (the default) value separation is OFF: every value is stored inline in its
	// SSTable exactly as before, and no blob files exist. When set to a positive byte
	// count, a value whose length is at least ValueThreshold is written to a separate
	// append-only blob file and the SSTable stores only a small pointer to it, so a
	// compaction moves the pointer rather than rewriting the value bytes. This cuts
	// write amplification for large values; small values stay inline so a read of them
	// needs no second seek. Setting it enables the feature; a value below 2 is raised
	// to 2 (a 1-byte value is never worth a blob). A negative value is rejected.
	ValueThreshold int64

	// BlobFileSize is the size at which an append-only blob file rolls to a new one.
	// It is the unit of value-separation GC: a blob file is reclaimed once all the
	// values it holds are dead. It applies only when ValueThreshold enables value
	// separation. Zero uses the default; a negative value is rejected.
	BlobFileSize int64

	// LazyTableMetadata defers parsing each restored table's bloom filter and index
	// to the table's first read instead of reading them all at open. For a store with
	// very many tables this makes open much faster, at the cost of not detecting a
	// corrupt metadata block in a never-read table until that table is first read
	// (the footer is still validated at open). Off by default: open validates every
	// table's metadata eagerly.
	LazyTableMetadata bool

	// BloomBits is the bloom filter bits per key.
	BloomBits int
	// BlockSize is the SSTable block size in bytes.
	BlockSize int
	// BlockCacheSize is the block cache capacity in bytes.
	BlockCacheSize int64
	// DisableBlockCache disables decoded-block caching. It takes precedence over
	// BlockCacheSize and provides an explicit opt-out while zero-valued options
	// continue to receive the default capacity.
	DisableBlockCache bool

	// MaxOpenFiles bounds how many table descriptors are kept open at once;
	// tables reopen on demand when a descriptor is evicted. Zero uses the
	// default; a negative value keeps every table open (unbounded).
	MaxOpenFiles int

	// FDIdleTimeout closes a table descriptor left unused for at least this long,
	// returning the file descriptor to the OS during quiet periods (it reopens on
	// the next read). MaxOpenFiles already caps descriptors by count; this adds
	// time-based release so an idle database below the cap does not hold descriptors
	// open indefinitely. Zero (the default) disables it, leaving count-based
	// eviction as the only reclaimer.
	FDIdleTimeout time.Duration

	// FreshCodec compresses fresh (upper) tiers: CodecS2, CodecFlate, CodecZstd,
	// or CodecNone.
	FreshCodec string
	// BottomCodec compresses the bottom (oldest) tier: CodecS2, CodecFlate,
	// CodecZstd, or CodecNone.
	BottomCodec string
	// LevelCodecs overrides the codec per tier depth: LevelCodecs[d] names the
	// codec (CodecS2, CodecFlate, CodecZstd, or CodecNone) for tables written at
	// depth d.
	// Depths past the end of the slice, and empty entries, fall back to the
	// FreshCodec/BottomCodec split (BottomCodec for the deepest tier, FreshCodec
	// otherwise). Nil leaves that split unchanged. A block records its own codec
	// id, so changing this only affects tables written afterward.
	LevelCodecs []string

	// WALObserver, if non-nil, receives committed entries for replication/CDC.
	WALObserver WALObserver

	// Logger, if non-nil, receives structured storage-engine events (open, flush,
	// compaction, WAL rotation/checkpoint, close) via log/slog, mirroring what
	// LevelDB writes to its LOG file. The engine never logs to a package-global or
	// to stderr; all events go through this logger so the caller controls level,
	// format, and destination with their own slog.Handler. Nil disables logging
	// with no overhead beyond a cheap level check. Events are emitted at Debug for
	// routine per-operation detail and Info for lifecycle milestones; attach a
	// leveled handler to filter. The engine adds a "component"="levisdb" attribute
	// and, per event, an "op" plus context like table numbers.
	Logger *slog.Logger

	// CompactionFilter, if non-nil, is called for each non-deleted, unexpired
	// value rewritten by compaction. It must not call back into this DB. A panic
	// fails compaction.
	// Filtering is deferred while snapshots, iterators, or point reads are live
	// so their stable view cannot change underneath them. The database may force
	// a WAL checkpoint before filtering to make discarded values crash-safe.
	CompactionFilter CompactionFilter

	// ReadOnly opens the database without allowing writes.
	ReadOnly bool

	// Deduplication skips a put whose key already holds an identical value and the
	// same absolute ExpiresAt: no WAL record, memtable version, or later compaction
	// work is produced for an unchanged row. Because ExpiresAt is absolute, a caller
	// rewriting the same key/value/ExpiresAt (even repeatedly) stores one version.
	// It costs one point lookup per put while enabled, so it is off by default;
	// enable it for idempotent or replayed write streams. Deletes and range deletes
	// are never deduplicated.
	Deduplication bool
	// NoSync drops the per-commit fsync: group commit no longer fsyncs each batch,
	// and tables, blob files, manifests, CURRENT and directories are never fsynced.
	// A levisdb-owned background goroutine still blocking-fsyncs the live WAL every
	// WALSyncInterval, which bounds the loss of writes not yet flushed. Data already
	// flushed to tables relies on the OS page cache, so a power loss can lose it or
	// leave the database unopenable; a process crash loses nothing the OS wrote back.
	// The default (false) is durable: group commit fsyncs once per batch and every
	// file is fsynced. Use NoSync for tests and rebuildable or cache-like data.
	NoSync bool

	// WALSyncInterval is the window for the levisdb-owned WAL fsync under NoSync: a
	// background goroutine fsyncs the WAL this often, bounding the crash-loss window
	// to at most one interval. It applies only when NoSync is set (durable mode
	// already fsyncs per group). Zero uses the default; it must not be negative
	// (that would disable the bound and leave durability to OS page-cache eviction,
	// which NoSync explicitly does not do).
	WALSyncInterval time.Duration

	// WALSegmentBytes is the live-WAL size that triggers a checkpoint: a flush that
	// captures the segment's records into tables, a rotation to a fresh segment, and
	// retirement of the old one. It bounds the on-disk WAL and the crash-recovery
	// replay to roughly this size. A flush also triggers the checkpoint check, so the
	// WAL does not retain already-flushed records far past this bound when writes go
	// idle. Smaller trades more frequent flush barriers for a smaller WAL; larger
	// lets a bulk writer run longer between barriers. Zero uses the default; a
	// negative value is rejected.
	WALSegmentBytes int64

	// StrictWALRecovery makes Open fail on any WAL corruption encountered during
	// replay. The default (false, lenient) instead stops replay at the first
	// corrupt record and recovers the intact prefix, so a single bit-rotted
	// record on a large disk does not make the whole database unopenable. A torn
	// tail from a crash is always tolerated regardless of this setting.
	StrictWALRecovery bool

	// WALRetention and WALRetentionBytes keep flushed WAL segments on disk past
	// the point they would normally be retired, so GetUpdatesSince can replay the
	// committed write stream to a lagging consumer (replication / change-data
	// capture catch-up). A flushed segment is deleted only once it is older than
	// WALRetention AND the total retained bytes exceed WALRetentionBytes, so both
	// a time and a size horizon must be crossed. Both default to 0, which disables
	// retention (segments are retired immediately after flush, as before) and
	// makes GetUpdatesSince serve only the live segment. A consumer that asks for a
	// sequence below the retained horizon gets ErrRetentionExpired and must
	// re-bootstrap from a snapshot. A negative value is treated as 0.
	WALRetention      time.Duration
	WALRetentionBytes int64
}

// DefaultOptions returns Options populated with defaults for the given data
// directory.
func DefaultOptions(dir string) Options {
	o := Options{Dir: dir}
	o.fillDefaults()
	return o
}

// fillDefaults sets any unset field to its default. It does not validate.
func (o *Options) fillDefaults() {
	if o.TierRatio == 0 {
		o.TierRatio = DefaultTierRatio
	}
	switch {
	case o.MinCompactionTables == 0:
		o.MinCompactionTables = DefaultMinCompactionTables
	case o.MinCompactionTables < 2:
		o.MinCompactionTables = 2 // a merge needs at least two tables to combine
	}
	switch {
	case o.TombstoneCompactionRatio == 0:
		o.TombstoneCompactionRatio = DefaultTombstoneCompactionRatio
	case o.TombstoneCompactionRatio < 0:
		o.TombstoneCompactionRatio = 0 // caller disabled the trigger
	}
	if o.L0SlowdownTables == 0 {
		o.L0SlowdownTables = DefaultL0SlowdownTables
	}
	if o.L0StopTables == 0 {
		o.L0StopTables = DefaultL0StopTables
	}
	if o.MaxLevels == 0 {
		o.MaxLevels = DefaultMaxLevels
	}
	if o.WALSyncInterval == 0 {
		o.WALSyncInterval = DefaultWALSyncInterval
	}
	if o.WALSegmentBytes == 0 {
		o.WALSegmentBytes = DefaultWALSegmentBytes
	}
	if o.FileSizeBase == 0 {
		o.FileSizeBase = DefaultFileSizeBase
	}
	if o.MemtableSize == 0 {
		o.MemtableSize = DefaultMemtableSize
	}
	if o.FileSizeMultiplier == 0 {
		o.FileSizeMultiplier = DefaultFileSizeMultiplier
	}
	if o.FileSizeMax == 0 {
		o.FileSizeMax = DefaultFileSizeMax
	}
	if o.MaxCompactionBytes == 0 {
		// Default to a few max-size files so normal tiers merge whole while a
		// runaway tier is drained in bounded steps.
		o.MaxCompactionBytes = saturatingByteMultiple(o.FileSizeMax, defaultMaxCompactionFiles)
	}
	switch {
	case o.TierByteTrigger == 0:
		o.TierByteTrigger = saturatingByteMultiple(o.FileSizeMax, defaultTierByteTriggerFiles)
	case o.TierByteTrigger < 0:
		o.TierByteTrigger = 0 // caller disabled the density trigger
	}
	// Value separation: ValueThreshold 0 leaves the feature off, so no default is
	// applied to it. A positive-but-tiny threshold is raised to 2 (a 1-byte value is
	// never worth a blob). BlobFileSize gets its default only when the feature is on.
	if o.ValueThreshold > 0 {
		if o.ValueThreshold < 2 {
			o.ValueThreshold = 2
		}
		if o.BlobFileSize == 0 {
			o.BlobFileSize = DefaultBlobFileSize
		}
	}
	// A negative retention bound disables that horizon (treated as 0); both zero
	// disables WAL retention entirely.
	if o.WALRetention < 0 {
		o.WALRetention = 0
	}
	if o.WALRetentionBytes < 0 {
		o.WALRetentionBytes = 0
	}
	if o.BloomBits == 0 {
		o.BloomBits = DefaultBloomBits
	}
	if o.BlockSize == 0 {
		o.BlockSize = DefaultBlockSize
	}
	if o.BlockCacheSize == 0 {
		o.BlockCacheSize = DefaultBlockCacheSize
	}
	if o.MaxOpenFiles == 0 {
		o.MaxOpenFiles = DefaultMaxOpenFiles
	}
	if o.FreshCodec == "" {
		o.FreshCodec = DefaultFreshCodec
	}
	if o.BottomCodec == "" {
		o.BottomCodec = DefaultBottomCodec
	}
}

// saturatingByteMultiple multiplies a positive byte count by a small positive
// factor without wrapping. Derived defaults use it so a very large FileSizeMax
// remains a large safeguard instead of overflowing negative and silently
// disabling the corresponding compaction limit or trigger.
func saturatingByteMultiple(value int64, factor int64) int64 {
	if value <= 0 || factor <= 0 {
		return 0
	}
	if value > math.MaxInt64/factor {
		return math.MaxInt64
	}
	return value * factor
}

// validCodecs are the codec names accepted for FreshCodec and BottomCodec.
var validCodecs = map[string]bool{CodecNone: true, CodecS2: true, CodecZstd: true, CodecFlate: true}

// validate checks that the options are internally consistent. It assumes
// fillDefaults has already run.
func (o *Options) validate() error {
	if o.Dir == "" {
		return fmt.Errorf("levisdb: Dir is required")
	}
	if o.MemtableSize < 1 {
		return fmt.Errorf("levisdb: MemtableSize must be positive, got %d", o.MemtableSize)
	}
	// The skiplist arena addresses nodes by uint32 offset, and the arena grows
	// slightly faster than the tracked size (per-node header + links). Cap well
	// under 4 GiB so the memtable can never push the arena past 2^32 and
	// wrap an offset. See memtable_skiplist.go.
	if o.MemtableSize > maxMemtableSize {
		return fmt.Errorf("levisdb: MemtableSize must be <= %d (skiplist arena uses uint32 offsets), got %d", maxMemtableSize, o.MemtableSize)
	}
	if o.TierRatio < 2 {
		return fmt.Errorf("levisdb: TierRatio must be >= 2, got %d", o.TierRatio)
	}
	if math.IsNaN(o.TombstoneCompactionRatio) || o.TombstoneCompactionRatio < 0 || o.TombstoneCompactionRatio > 1 {
		return fmt.Errorf("levisdb: TombstoneCompactionRatio must be in [0,1], got %v", o.TombstoneCompactionRatio)
	}
	if o.L0SlowdownTables > 0 && o.L0StopTables > 0 && o.L0StopTables < o.L0SlowdownTables {
		return fmt.Errorf("levisdb: L0StopTables (%d) must be >= L0SlowdownTables (%d)", o.L0StopTables, o.L0SlowdownTables)
	}
	if o.L0StopTables > 0 && o.L0StopTables < o.TierRatio {
		return fmt.Errorf("levisdb: L0StopTables (%d) must be >= TierRatio (%d)", o.L0StopTables, o.TierRatio)
	}
	if o.MaxLevels < 1 || o.MaxLevels > DefaultMaxLevels {
		return fmt.Errorf("levisdb: MaxLevels must be in [1, %d], got %d", DefaultMaxLevels, o.MaxLevels)
	}
	if o.FileSizeBase < 1 {
		return fmt.Errorf("levisdb: FileSizeBase must be positive, got %d", o.FileSizeBase)
	}
	if o.FileSizeMultiplier < 1 {
		return fmt.Errorf("levisdb: FileSizeMultiplier must be >= 1, got %d", o.FileSizeMultiplier)
	}
	if o.FileSizeMax < o.FileSizeBase {
		return fmt.Errorf("levisdb: FileSizeMax (%d) must be >= FileSizeBase (%d)", o.FileSizeMax, o.FileSizeBase)
	}
	if o.BloomBits < 1 {
		return fmt.Errorf("levisdb: BloomBits must be positive, got %d", o.BloomBits)
	}
	if o.BlockSize < 1 {
		return fmt.Errorf("levisdb: BlockSize must be positive, got %d", o.BlockSize)
	}
	if o.BlockCacheSize < 0 {
		return fmt.Errorf("levisdb: BlockCacheSize must be non-negative, got %d", o.BlockCacheSize)
	}
	if err := o.validateNonNegative(); err != nil {
		return err
	}
	if o.WALSegmentBytes < 1 {
		return fmt.Errorf("levisdb: WALSegmentBytes must be positive, got %d", o.WALSegmentBytes)
	}
	if !validCodecs[o.FreshCodec] {
		return fmt.Errorf("levisdb: unknown FreshCodec %q", o.FreshCodec)
	}
	if !validCodecs[o.BottomCodec] {
		return fmt.Errorf("levisdb: unknown BottomCodec %q", o.BottomCodec)
	}
	for d, name := range o.LevelCodecs {
		if name != "" && !validCodecs[name] {
			return fmt.Errorf("levisdb: unknown LevelCodecs[%d] %q", d, name)
		}
	}
	return nil
}

// validateNonNegative rejects the knobs that must not be negative, split out of
// validate to keep its branch count within the complexity limit. For each, zero is a
// valid "off" or "use the default" value (see fillDefaults); only a negative is an
// error.
func (o *Options) validateNonNegative() error {
	// Value separation: zero ValueThreshold means the feature is off; zero
	// BlobFileSize means "use the default".
	if o.ValueThreshold < 0 {
		return fmt.Errorf("levisdb: ValueThreshold must be non-negative, got %d", o.ValueThreshold)
	}
	if o.BlobFileSize < 0 {
		return fmt.Errorf("levisdb: BlobFileSize must be non-negative, got %d", o.BlobFileSize)
	}
	// WALSyncInterval is never negative. Under NoSync it is the levisdb-owned blocking
	// fsync window that bounds durability (never left to OS page-cache eviction), so
	// disabling it would reintroduce unbounded loss. Under durable mode the loop never
	// runs. Zero means "use the default".
	if o.WALSyncInterval < 0 {
		return fmt.Errorf("levisdb: WALSyncInterval must not be negative, got %v", o.WALSyncInterval)
	}
	if o.MemtableFlushInterval < 0 {
		return fmt.Errorf("levisdb: MemtableFlushInterval must not be negative, got %v", o.MemtableFlushInterval)
	}
	return nil
}
