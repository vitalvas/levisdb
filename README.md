# levisdb

levisdb is an embedded LSM key-value store for Go. Writes land in an in-memory
memtable backed by a write-ahead log, flush to sorted on-disk tables, and merge
through size-tiered compaction. A scheduler serializes flush and compaction off
the write path, so a single spinning disk sees mostly sequential I/O.

## Architecture

```mermaid
flowchart TB
    W[Put / Delete / Write batch] --> WAL[(Write-ahead log)]
    WAL -->|group commit| MEM[Active memtable]
    MEM -->|full| IMM[Immutable memtable]
    IMM -->|flush| L0[L0 tables]
    subgraph disk [On-disk SSTable tiers]
        L0 -->|compaction| L1[L1 tables]
        L1 -->|compaction| LN[... deeper tiers]
        LN -->|compaction, in place| CAP[Cap tier]
    end
    SCHED[Scheduler goroutine] -.drives.-> IMM
    SCHED -.drives.-> L0
    R[Get / Has / Iterator] --> MEM
    R --> IMM
    R --> disk
```

The write path appends to the WAL, then applies to the memtable; the read path
consults the memtable, the immutable memtable, then overlapping tables newest-first
(bloom-gated). A single scheduler goroutine performs every flush and compaction, so
writes never block on background I/O.

### Write path

```mermaid
sequenceDiagram
    participant C as Caller
    participant DB
    participant WAL
    participant MEM as Memtable
    participant SCHED as Scheduler
    C->>DB: Write(batch)
    DB->>DB: throttle if L0 backlog high
    DB->>WAL: append, group-commit fsync (unless NoSync)
    WAL->>MEM: apply entries, publish readSeq
    DB-->>C: return (durable, or bounded by WALSyncInterval)
    Note over MEM,SCHED: memtable full, seal immutable, signal
    SCHED->>MEM: flush immutable to an L0 table
    SCHED->>SCHED: compact ready tiers, checkpoint, retire WAL
```

### Read path

```mermaid
flowchart LR
    G[Get key] --> M{Active memtable?}
    M -->|hit| V[Resolve newest visible version]
    M -->|miss| I{Immutable memtable?}
    I -->|hit| V
    I -->|miss| T[Scan overlapping tables]
    T --> KR{Key in table range?}
    KR -->|no| SKIP[skip table]
    KR -->|yes| BL{Bloom may contain?}
    BL -->|no| SKIP
    BL -->|yes| BLK[Read data block]
    BLK --> V
    V --> RD{Range tombstone newer?}
    RD -->|yes| NF[ErrNotFound]
    RD -->|no| OUT[Value + ExpiresAt]
```

## Platform support

levisdb supports Linux and macOS only. It uses advisory `flock` locking and
directory `fsync` semantics behind explicit `linux || darwin` build
constraints. FreeBSD, Windows, and other operating systems are deliberately
not supported.

## Features

- atomic batches and crash recovery through a checksummed, segmented WAL
- lenient WAL recovery that salvages the intact prefix past a bit-rotted record
- durable manifest transactions for flush and compaction
- snapshot reads and ordered range iterators
- prefix scans and S3-style listing that rolls subtrees up into common prefixes without reading them
- size-tiered compaction with count and byte-density triggers and per-depth output targets
- overlap-scoped compaction that merges only key-overlapping tables, bounding read amplification
- tombstone-density compaction that drains delete-heavy tiers early
- write backpressure that slows and then stops writers before the tier ladder runs away
- S2 for fresh data and Zstandard for bottom-tier data, with incompressible blocks stored raw
- Bloom filters, a bounded block cache, and a bounded table descriptor pool
- non-mutating read-only opens, including in-memory replay of a crash WAL
- optional ordered WAL observation for replication or change-data capture
- per-value absolute-expiry TTL persisted across WAL recovery and compaction
- optional value separation that stores large values in blob files so compaction moves a pointer, not the bytes
- optional compaction filtering with key, value, and absolute-expiry context
- optional write deduplication of unchanged key/value/expiry puts
- monitoring through `Stats`, LevelDB-style `GetProperty`, and a process `expvar`

## Basic use

```go
package main

import (
	"log"
	"time"

	"go.vitalvas.com/levisdb"
)

func main() {
	opts := levisdb.DefaultOptions("./data")
	db, err := levisdb.Open(opts)
	if err != nil {
		log.Fatal(err)
	}
	if err := db.Put(levisdb.PutOptions{
		Key:       []byte("key"),
		Value:     []byte("value"),
		ExpiresAt: time.Now().Add(24 * time.Hour).Unix(),
	}); err != nil {
		log.Fatal(err)
	}
	r, err := db.Get([]byte("key"))
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("%s (expires_at=%d)", r.Value, r.ExpiresAt)
	if err := db.Close(); err != nil {
		log.Fatal(err)
	}
}
```

Use `DefaultOptions` and then adjust the workload-specific values. The zero
values accepted by `Open` receive defaults, but `Dir` is required. Notable
safety and performance controls include:

- `NoSync`: skips the per-commit WAL `fsync` and never fsyncs tables, blob
  files, manifests, `CURRENT` or directories. A write is not crash-durable the
  instant `Put`/`Write` returns. A levisdb-owned background goroutine still
  blocking-fsyncs the live WAL every `WALSyncInterval` (default one second), so
  unflushed writes are lost for at most that interval. Flushed data relies on the
  OS page cache: a power loss can lose it or leave the database unopenable. Use it
  for tests and rebuildable data. The interval must not be negative.
- `ReadOnly`: rejects mutations and makes no filesystem changes.
- `DisableBlockCache`: explicitly disables decoded-block caching.
- `TombstoneCompactionRatio`: defaults to `0.5`; set a negative value to disable
  delete-density compaction.
- `FileSizeBase`, `FileSizeMultiplier`, and `FileSizeMax`: define the
  per-depth compaction output size curve.
- `CompactionFilter`: returns true to keep a live value or false to discard it.
  It must not call back into the database, and is deferred while a snapshot,
  iterator, or point read is live. Filtering may force a WAL checkpoint first so
  a crash cannot replay a discarded value.

`Close` flushes committed writes and retires the live WAL. Always check its
error. If an asynchronous flush or compaction fails, subsequent writes fail and
the first error is exposed through `Stats.BackgroundError` and the
`levisdb.background-error` property.

Snapshots and iterators pin the table versions they read. Release snapshots and
close iterators promptly so compaction can reclaim obsolete versions and files.

## Options reference

Every field is optional except `Dir`; a zero value takes the default. Defaults
target a single slow spinning disk. Each default is also an exported constant
(`DefaultMemtableSize`, `DefaultTierRatio`, … `DefaultWALSegmentBytes`), so a
tuning can be expressed relative to it (for example
`opts.MemtableSize = 2 * levisdb.DefaultMemtableSize`).

| Option | Default | Purpose |
| --- | --- | --- |
| `Dir` | (required) | Data directory. |
| `MemtableSize` | `8 MiB` | Memtable flush threshold in bytes. |
| `MemtableFlushInterval` | `0` (off) | Flush the memtable once it has held un-flushed data this long, even below `MemtableSize`; bounds the idle crash-recovery window and WAL footprint. Negative is rejected. |
| `TierRatio` | `4` | Size-tiered compaction fan-out (tables per tier before merge). |
| `MinCompactionTables` | `4` | Fewest tables a non-L0 tier must hold before the picker compacts it. A crowded disjoint tier descends anyway to bound table count. Below 2 is raised to 2. L0 and manual full compaction are exempt. |
| `TierByteTrigger` | `8 x FileSizeMax` | Tier bytes that trigger compaction below the count ratio; negative disables. |
| `TombstoneCompactionRatio` | `0.5` | Delete fraction that triggers early compaction; negative disables. |
| `L0SlowdownTables` | `16` | Fresh-tier table count that slows writers. |
| `L0StopTables` | `24` | Fresh-tier table count that stops writers. A positive value must be at least `TierRatio` and `L0SlowdownTables`. |
| `MaxCompactionBytes` | `10 x FileSizeMax` | Input byte cap per non-bottom compaction; negative disables. |
| `ValueThreshold` | `0` (off) | Feature flag for value separation. Set a positive byte count to write values at least that large to separate blob files (compaction moves a pointer, not the value), cutting write amplification for large values. Below 2 is raised to 2. |
| `BlobFileSize` | `256 MiB` | Blob file roll size when value separation is enabled; the unit of blob garbage collection. |
| `DisableOverlapSelection` | `false` | Merge the whole tier instead of only the largest key-overlapping group. |
| `MaxLevels` | `8` | Tier count, 1..8; the deepest tier merges in place. Fewer levels bound read/recovery fan-out at the cost of larger bottom merges. |
| `FileSizeBase` | `2 MiB` | Depth-0 base of the per-depth output size curve. See [Compaction and backpressure](#compaction-and-backpressure). |
| `FileSizeMultiplier` | `2` | Per-depth growth factor of the size curve. See [Compaction and backpressure](#compaction-and-backpressure). |
| `FileSizeMax` | `128 MiB` | Ceiling on compacted-file size; the roll reserves trailer space so finished files stay at or under it. |
| `FreshCodec` | `CodecS2` | Compression for fresh (upper) tiers (`none`/`s2`/`flate`/`zstd`). See [Compression](#compression). |
| `BottomCodec` | `CodecS2` | Compression for the bottom (oldest) tier. See [Compression](#compression). |
| `LevelCodecs` | nil | Per-depth codec override; falls back to the fresh/bottom split. See [Compression](#compression). |
| `BloomBits` | `10` | Bloom filter bits per key. |
| `BlockSize` | `4 KiB` | SSTable data block size in bytes. |
| `BlockCacheSize` | `256 MiB` | Decoded-block cache capacity in bytes. |
| `DisableBlockCache` | `false` | Turn off decoded-block caching. |
| `MaxOpenFiles` | `1000` | Open table descriptors kept at once; negative keeps all open. |
| `LazyTableMetadata` | `false` | Defer parsing each restored table's bloom and index to its first read, for faster open with very many tables; a corrupt metadata block in a never-read table is then detected on first read, not at open. |
| `FDIdleTimeout` | `0` (off) | Close a table descriptor left unused this long, returning the fd to the OS; reopens on next read. |
| `NoSync` | `false` | Skip every fsync except the background WAL one. See [Write-ahead log](#write-ahead-log). |
| `WALSyncInterval` | `1s` | Background WAL fsync interval bounding the `NoSync` loss of unflushed writes. See [Write-ahead log](#write-ahead-log). |
| `WALSegmentBytes` | `64 MiB` | Live-WAL size that triggers a checkpoint (flush + rotate + retire), bounding on-disk WAL and recovery replay. See [Write-ahead log](#write-ahead-log). |
| `StrictWALRecovery` | `false` | Fail open on any WAL corruption instead of salvaging the prefix. |
| `ReadOnly` | `false` | Reject writes; make no filesystem changes. |
| `WALObserver` | nil | Tap the committed stream for replication/CDC. |
| `Logger` | nil | `*slog.Logger` for structured engine events (open, flush, compaction, WAL rotation/checkpoint, close). See [Monitoring](#monitoring). |
| `WALRetention` | `0` | Keep flushed WAL for this long for `GetUpdatesSince` catch-up; `0` disables. See [Replication](#replication). |
| `WALRetentionBytes` | `0` | Keep up to this many flushed WAL bytes for catch-up; `0` disables. See [Replication](#replication). |
| `CompactionFilter` | nil | Drop values during compaction. See [Compaction filtering](#compaction-filtering). |
| `Deduplication` | `false` | Skip a put identical in key, value, and `ExpiresAt`. See [Deduplication](#deduplication). |

## Examples

Atomic batch. A batch commits atomically: it becomes visible to reads and
snapshots all-or-nothing, and its ops are one WAL record that becomes durable
together or not at all. See [Write-ahead log](#write-ahead-log).

```go
var b levisdb.Batch
b.Put(levisdb.PutOptions{Key: []byte("a"), Value: []byte("1")})
b.Put(levisdb.PutOptions{Key: []byte("b"), Value: []byte("2")})
b.Delete([]byte("stale"))
if err := db.Write(&b); err != nil {
	log.Fatal(err)
}
```

Ordered scan. A range iterator walks `[Start, End)`; a `nil` `End` scans to the
last key. Always `Close` it.

```go
it, err := db.NewRangeIterator(levisdb.IterOptions{Start: []byte("k010"), End: []byte("k020")})
if err != nil {
	log.Fatal(err)
}
defer it.Close()
for it.Next() {
	fmt.Printf("%s = %s\n", it.Key(), it.Value())
}
if err := it.Error(); err != nil {
	log.Fatal(err)
}
```

Consistent read view. A snapshot pins one sequence; writes made after it are
invisible to its reads and iterators until it is released.

```go
snap, err := db.Snapshot()
if err != nil {
	log.Fatal(err)
}
defer snap.Release()

r, err := snap.Get([]byte("a")) // r.Value / r.ExpiresAt as of the snapshot
```

Monitoring. `Stats` for a whole snapshot, `GetProperty` for one value.

```go
st, _ := db.Stats()
fmt.Printf("tables=%d size=%d cache hit/miss=%d/%d stalls=%d\n",
	st.Tables, st.TablesSize, st.CacheHits, st.CacheMisses, st.WriteStalls)

n, _ := db.GetProperty("levisdb.num-tables")
```

Change-data capture. A `WALObserver` sees every committed batch in order, after
fsync. It must return quickly and must not call back into the database.

```go
type printer struct{}

func (printer) Observe(batch []levisdb.WALEntry) {
	for _, e := range batch {
		fmt.Printf("seq=%d kind=%d key=%s\n", e.Seq, e.Kind, e.Key)
	}
}

opts := levisdb.DefaultOptions("./data")
opts.WALObserver = printer{}
```

## API reference

Package-level:

- `Open(Options) (*DB, error)` - open or create a database.
- `DefaultOptions(dir string) Options` - defaults for a data directory.

`*DB`:

| Method | Purpose |
| --- | --- |
| `Put(PutOptions) error` | Set a key, optionally with an absolute `ExpiresAt`. |
| `Delete(key []byte) error` | Remove a key. |
| `DeleteRange(start, end []byte) error` | Remove every key in `[start, end)` in one record. |
| `Get(key []byte) (GetResult, error)` | Read the latest value and its `ExpiresAt`, or `ErrNotFound`. |
| `GetMany(keys [][]byte) (map[string]GetManyResult, error)` | Batch read at one consistent sequence; missing keys omitted. Faster than looping `Get` for large key sets. |
| `Has(key []byte) (bool, error)` | Existence check without copying the value. |
| `Write(*Batch) error` | Commit a batch atomically. |
| `NewIterator() (Iterator, error)` | Ordered scan over all keys. |
| `NewRangeIterator(IterOptions) (Iterator, error)` | Ordered scan over `[Start, End)`, narrowed to `Prefix`, with optional `Delimiter` roll-up. See [Prefix listing](#prefix-listing). |
| `NewReverseIterator() (Iterator, error)` | Descending (newest-key-first) scan over all keys. See [Reverse iteration](#reverse-iteration). |
| `NewReverseRangeIterator(IterOptions) (Iterator, error)` | Descending scan; the same entries as the forward range, reversed. |
| `Snapshot() (*Snapshot, error)` | Pin a consistent read view. |
| `CompactRange(start, end []byte) error` | Force compaction over a key range. |
| `LatestSeq() uint64` | Highest committed sequence; the replication resume point. |
| `GetUpdatesSince(seq uint64) (*WALUpdates, error)` | Replay committed mutations after `seq` for catch-up. |
| `IngestExternalFile(path string) error` | Bulk-load a table built by `SstFileWriter`. |
| `Stats() (Stats, error)` | Point-in-time monitoring snapshot. |
| `GetProperty(name string) (string, error)` | One named property as a string. |
| `Verify() ([]CorruptTable, error)` | Scrub: read every table's blocks and report on-disk corruption. |
| `Close() error` | Flush, retire the WAL, release resources. |

`*Batch`: `Put(PutOptions)`, `Delete(key []byte)`, `DeleteRange(start, end []byte)`,
`Reset()`, `Len() int`.

`*WALUpdates`: `Next() bool`, `Batch() []WALEntry`, `Error() error`, `Close() error`.

`*SstFileWriter`: `NewSstFileWriter(path, SstWriterOptions)`, then `Put`,
`PutWithExpiry` (absolute deadline), `Delete` (keys ascending),
`Finish()`. Defer `Close()` to release an abandoned build; it removes unfinished
output and preserves a successfully finished file.

`*Snapshot`: `Get`, `GetMany`, `Has`, `NewIterator`, `NewRangeIterator`,
`NewReverseIterator`, `NewReverseRangeIterator` (same signatures as the `*DB`
reads, fixed to the snapshot's sequence), `WriteTo(path,
SstWriterOptions) (uint64, error)` (write a single-file base image for follower
bootstrap; returns the resume seq), `WriteToDir(dir, SstWriterOptions,
maxFileBytes int64) ([]string, uint64, error)` (same, rolled into bounded files
for a large database), `Seq() uint64`, `Release()`.

`IterOptions`: `Start` (inclusive), `End` (exclusive), `Prefix`, `Delimiter`,
all `[]byte`. The zero value selects every key; a `nil` bound is unbounded.

`Iterator` (interface): `Next() bool`, `Key() []byte`, `Value() []byte`,
`ExpiresAt() int64`, `IsPrefix() bool`, `Error() error`, `Close() error`. Key
and value slices are valid only until the next `Next`; copy to retain.
`ExpiresAt` is the current entry's absolute deadline (Unix seconds), or 0 when
it has no TTL. `IsPrefix` reports a common prefix rolled up by `Delimiter`.

Codec constants `CodecNone`, `CodecS2`, `CodecZstd`, and `CodecFlate` name the
built-in compression codecs in `Options`. `EntryKind` constants `EntryPut`,
`EntryDelete`, and `EntryDeleteRange` identify the mutation a `WALEntry` carries
(its `Kind` field).

## Concurrency

A `*DB` and a `*Snapshot` are safe for concurrent use by multiple goroutines,
including concurrent reads and writes. A single `*Batch` or `Iterator` holds
mutable state and must not be shared across goroutines; use one per goroutine.

## Reverse iteration

`NewReverseIterator` and `NewReverseRangeIterator` scan in descending key order,
newest key first. They return the same keys the forward iterators would, in
reverse: a reverse scan of `[start, end)` starts at the largest key below `end`
and ends at the smallest key at or above `start`. The `Iterator` surface is
identical, so `Next` advances toward smaller keys. Keys sort ascending on disk;
these methods walk that order backward rather than storing a second copy.

Use a reverse iterator to read the latest entries of a prefix without scanning
the whole prefix. A key like `run/0000000042` is a `run/` prefix followed by a
zero-padded uint32 job id. The padding makes the keys sort lexically in numeric
order, so the newest job sorts last. Open a reverse iterator over the prefix and
read the first N entries to get the newest jobs:

```go
it, err := db.NewReverseRangeIterator(levisdb.IterOptions{Prefix: []byte("run/")})
if err != nil {
	log.Fatal(err)
}
defer it.Close()
for n := 0; it.Next() && n < 20; n++ {
	fmt.Printf("%s = %s\n", it.Key(), it.Value()) // the 20 newest jobs
}
if err := it.Error(); err != nil {
	log.Fatal(err)
}
```

A forward scan would read every job under the prefix to reach the newest ones; a
reverse scan reads only the N it returns. A reverse iterator applies the same
snapshot, TTL, range-tombstone, and value-separation rules as a forward one.

## Prefix listing

`IterOptions.Prefix` limits a scan to the keys that start with it. `Start` and
`End` still apply, so the scan covers the keys with the prefix inside
`[Start, End)`. Bounds that don't overlap the prefix give an empty iterator, not
an error.

`IterOptions.Delimiter` lists a key space like a directory tree, the way S3
`ListObjects` does. The iterator searches each key for the delimiter after
`Prefix`. A key without one is returned as itself. A key with one is rolled up
into a common prefix: the key through the first delimiter after `Prefix`.
Each common prefix is returned once, with `IsPrefix()` true, a `nil` value, and
`ExpiresAt` 0, and the rest of its subtree is skipped without being read. A key
that ends at the delimiter, like `a/b/`, rolls up into the common prefix `a/b/`.

With keys `a/x`, `a/b/1`, `a/b/2`, and `a/c/9`:

```go
it, err := db.NewRangeIterator(levisdb.IterOptions{Prefix: []byte("a/"), Delimiter: []byte("/")})
if err != nil {
	log.Fatal(err)
}
defer it.Close()
for it.Next() {
	if it.IsPrefix() {
		fmt.Printf("dir  %s\n", it.Key()) // a/b/, then a/c/
		continue
	}
	fmt.Printf("file %s\n", it.Key()) // a/x
}
if err := it.Error(); err != nil {
	log.Fatal(err)
}
```

A reverse iterator returns the same entries in descending order. To skip a
subtree, the iterator reopens its scan just past the common prefix, at the same
sequence and TTL view, so writes made after the iterator opened stay invisible.
Each skip costs about one seek per table, however many keys the subtree holds. Only a common prefix whose subtree holds a live key is returned: a
subtree emptied by deletes, range deletes, or expiry doesn't appear.

## Size limits

A single key plus value must be at most 1 GiB, and one batch may add at most
1 GiB to the memtable. The on-disk block format and the memtable arena address
data with 32-bit offsets, so an oversized entry would wrap an offset and
silently corrupt data. levisdb rejects it at the write boundary instead:
`Put`/`Write` return `ErrEntryTooLarge` for an oversized entry and
`ErrBatchTooLarge` for an oversized batch. These are hard format limits, not
tunables. If you chunk large values upstream (for example with content-defined
chunking), keep the maximum chunk well under the cap.

## Compaction and backpressure

```mermaid
flowchart TB
    FL[Memtable flush] --> L0["L0 - unsized, one file per flush"]
    L0 -->|"4 tables / density / tombstones"| L1["L1 - target 4 MiB"]
    L1 -->|trigger| L2["L2 - target 8 MiB"]
    L2 -->|trigger| L3["L3 - 16 MiB ... grows x2 per depth"]
    L3 -->|trigger| CAP["Cap tier - target FileSizeMax, merges in place"]
```

Each tier compacts one step deeper when a trigger fires; output file size grows by
`FileSizeMultiplier` per depth up to `FileSizeMax`, so deep tiers hold fewer,
larger files.

Compaction is size-tiered: a tier compacts into the next once it accumulates
`TierRatio` tables (the count trigger), or once its aggregate on-disk size reaches
`TierByteTrigger` (the density trigger, defaults to `8 x FileSizeMax`). The density
trigger bounds read amplification when a few large tables would otherwise sit below
the count threshold uncompacted; it needs at least two tables in the tier, so a
lone table is never merged alone. A negative `TierByteTrigger` disables it.

Below L0 both triggers additionally require real key overlap in the tier (unless
`DisableOverlapSelection` is set). Merging disjoint tables, each already the sole
table for its key range, reclaims nothing and only rewrites the data one tier
deeper, so a tier of disjoint tables is left alone. This matters for append-only
monotonic keys (such as block or index data), where every flush lands a disjoint
range: without the overlap gate they would cascade through every tier for no
benefit. L0 always drains regardless of overlap, to bound read amplification.

A compaction merges only the largest group of key-overlapping tables in the tier
(overlap-scoped selection), not the whole tier, so unrelated key ranges are not
rewritten and a lookup touches at most one output table per non-overlapping group.
`MaxCompactionBytes` then caps the input merged in one pass so a large group drains
in bounded steps rather than one merge that pins the disk. Both the overlap scope
and the byte cap apply even when a compaction relocates into a new, deeper,
still-empty tier (a growth hop): such a hop still reclaims a tombstone whose key no
left-behind table holds, but it is bounded, so a fast-growing store never merges its
entire accumulated tier in one pass. Only the in-place merge at the deepest
populated tier merges the complete tier and every overlapping shallower table at
once, which bottom tombstone GC requires so removing a tombstone cannot reveal an
older value elsewhere. Set `DisableOverlapSelection` to always merge the whole tier
instead.

The picker selects a non-L0 tier only once it holds at least `MinCompactionTables`
tables, so each merge drains a substantial batch rather than shuffling a couple of
tables a tier deeper. A disjoint tier (no key overlap, so merging in place reclaims
nothing) is otherwise left alone — but once it grows past twice the fan-out ratio it
is compacted anyway, moving its tables into the next, larger tier; that halves their
count and keeps read amplification bounded for workloads of disjoint keys (such as
random content hashes). L0 always drains regardless of the floor, and a manual full
compaction bypasses it to fully collapse the ladder. Placing this decision in the
picker (not the merge step) keeps the two in agreement, so the compactor never
declines a tier the picker keeps selecting.

Target `.sst` size grows with tier depth, so deep (cold) tiers hold fewer, larger
files and shallow (hot) tiers hold small ones that flush and merge cheaply. As
compaction rolls output at depth `d`, the target is:

```
target(d) = min(FileSizeBase * FileSizeMultiplier^d, FileSizeMax)
```

With the defaults (`FileSizeBase` 2 MiB, `FileSizeMultiplier` 2, `FileSizeMax`
128 MiB):

| Depth | Target size |
| --- | --- |
| 0 (fresh, from a memtable flush) | none (one file per memtable flush) |
| 1 | 4 MiB |
| 2 | 8 MiB |
| 3 | 16 MiB |
| 4 | 32 MiB |
| 5 | 64 MiB |
| 6 | 128 MiB |
| 7 (deepest) | 128 MiB (capped) |

A memtable flush writes exactly one depth-0 file, whatever that memtable
compresses to; only compaction (depth 1 and below) rolls output at a size target.
The roll projects the finished file size - the compressed data bytes written so
far plus the bloom filter, index, and footer that close the file - and rolls
before that projection exceeds the target, so a compacted file lands at or under
it (unlike LevelDB, whose `max_file_size` bounds data bytes only and is exceeded
on disk by the trailer, several MiB on a large table of small keys). `MemtableSize`
defaults to 8 MiB (double LevelDB's `write_buffer_size`), so a full memtable
flushes into a depth-0 file of roughly `8 MiB / compression ratio`, and
`FileSizeBase` (2 MiB) is the depth-0 base of the curve, so the depth-1 target
those L0 files merge up into is `FileSizeBase * FileSizeMultiplier` = 4 MiB.
`FileSizeMax` defaults to 128 MiB (`FileSizeBase << (maxTierDepth - 1)`), so the
cap scales with the base and holds the deepest tier at the same size as the one
above it. Raise `FileSizeMax` (or the multiplier) for larger bottom-tier files and
fewer of them. The ceiling binds compacted output; a single key larger than the
target still produces a one-key file above it, and an L0 flush is sized by the
memtable, not this target.

`TombstoneCompactionRatio` (default `0.5`) compacts a tier early once that
fraction of its entries are deletes, reclaiming delete-heavy data toward the
bottom tier where tombstones and the values they shadow are dropped. A negative
value disables it. The trigger is suppressed while a snapshot pins an older
sequence, since those deletes must stay visible.

Writes are throttled by fresh-tier (depth 0) table count so a burst cannot
outrun the serialized compactor: at `L0SlowdownTables` (default 16) writes are
briefly delayed, and at `L0StopTables` (default 24) they block until the
scheduler drains the tier. A negative value disables a threshold. Each throttled
write is counted in `Stats.WriteStalls`.

`CompactRange` forces full compaction on demand, which also runs any configured
compaction filter without waiting for automatic tier selection. It compacts one
tier at a time from the shallowest down, committing and freeing each tier's inputs
before starting the next, rather than merging every tier in a single pass. That
bounds the peak scratch space, merge-heap memory, and crash-recovery window to a
single tier instead of the whole dataset, so a full compaction on a large (for
example multi-terabyte) store cannot exhaust the machine. The compaction filter
and tombstone drop run only on the final collapse into the deepest tier, so each
surviving key is filtered exactly once.

## Value separation

Large values dominate compaction cost: a value stored inline in an SSTable is
rewritten every time its table is merged down a tier, so a multi-megabyte value can
be copied many times over its lifetime even though its bytes never change. Value
separation stores such values out of line so compaction moves a small pointer
instead.

Set `ValueThreshold` to a positive byte count to enable it (it is **off by
default**, so a database that never sets it is byte-for-byte unchanged). A flushed
value whose length is at least `ValueThreshold` is appended to a **blob file** and
the SSTable stores a fixed-width pointer `(file, offset, length, deadline)` under a
dedicated internal kind; smaller values stay inline so reading them needs no second
seek. A point read or scan resolves the pointer with one read into the blob file;
the TTL deadline rides in the pointer, so expiry and `ExpiresAt` work without
fetching the value. Compaction copies pointers through the tiers untouched, so a
separated value is written once no matter how deep it later sinks — its compaction
write amplification is ~1x.

Blob files roll at `BlobFileSize` (default 256 MiB) and are tracked in the manifest.
Creation is crash-safe in durable mode: a blob file is fsynced and its records committed to the
manifest before the table that points into it, so recovery never sees a pointer to a
missing value, and a blob written but never committed (lost to a crash) is reclaimed
as an orphan on the next writable open.

Current limitation: a blob whose last referencing table is dropped by compaction (an
overwritten or deleted large value) is not yet reclaimed while the database runs;
its space is recovered only by a full rebuild. For a write-once value workload — the
case value separation targets — values are rarely overwritten, so this is a minor
space cost. Online blob garbage collection is a planned follow-up.

## Compression

Compression is a split by depth, with two knobs:

| Option | Default | Applies to |
| --- | --- | --- |
| `FreshCodec` | `CodecS2` (fast) | flushed L0 tables and every compaction output except the deepest tier |
| `BottomCodec` | `CodecS2` | only the deepest tier, where data is coldest and rewritten least |

Each accepts `CodecNone`, `CodecS2`, `CodecFlate`, or `CodecZstd`. Both default to
S2 (fast, moderate ratio) because Zstd's encode cost dominated compaction on large
compressible values; set `BottomCodec = CodecZstd` for a higher-ratio cold tier
when the extra encode cost is acceptable. `CodecFlate` (DEFLATE) is a middle
point: a better ratio than S2 at a higher CPU cost, for a mid tier that wants
more compression than S2 without Zstd's encode cost.

For finer control, `LevelCodecs []string` overrides the codec per tier depth:
`LevelCodecs[d]` names the codec for tables written at depth `d`. Depths past
the end of the slice, and empty entries, fall back to the Fresh/Bottom split, so
you only specify the depths you care about.

```go
opts := levisdb.DefaultOptions("./data")

// Two-way split (the default shape): fast fresh, high-ratio bottom.
opts.FreshCodec = levisdb.CodecS2
opts.BottomCodec = levisdb.CodecZstd

// Per level: no compression at L0 (hot, churny), s2 at L1-L2, zstd for L3 and
// anything deeper (via BottomCodec).
opts.LevelCodecs = []string{levisdb.CodecNone, levisdb.CodecS2, levisdb.CodecS2}

// Leave a gap: override only L0; every other depth keeps the Fresh/Bottom split.
opts.LevelCodecs = []string{levisdb.CodecNone}

// Disable compression entirely.
opts.FreshCodec = levisdb.CodecNone
opts.BottomCodec = levisdb.CodecNone
```

Whichever codec a block is assigned, any block that would not shrink is stored
raw, so the codec choice is a ceiling and incompressible data is never stored
larger than raw. Because each block records its own codec id, changing these
options only affects tables written afterward; existing tables keep decoding with
the codec they were written with, and a later compaction re-encodes them under
the new setting.

## Monitoring

`Stats` returns a point-in-time snapshot: live table count and size, tables per
depth, block-cache blocks/bytes/hits/misses, open file descriptors, cumulative
compaction/flush/WAL byte counters, write stalls, and the background error. It
also exposes read- and write-amplification counters: `PointReads` and
`TableProbes` (their ratio is the average structural read fan-out per lookup),
`BloomFalsePositives` (bloom admitted the key but the table did not hold it, so
the block read was wasted — a high rate relative to `CacheMisses` means raising
`BloomBits` pays off), and `UserBytesWritten` (caller key+value bytes stored,
the write-amplification denominator against the flush/compaction/WAL byte
counters).

`GetProperty` returns individual values by LevelDB-style name:
`levisdb.num-tables`, `levisdb.tables-size`, `levisdb.live-snapshots`,
`levisdb.cache-blocks`, `levisdb.cache-bytes`, `levisdb.cache-hits`,
`levisdb.cache-misses`, `levisdb.open-files`, `levisdb.tables-per-depth`,
`levisdb.compaction-count`, `levisdb.compaction-bytes-read`,
`levisdb.compaction-bytes-written`, `levisdb.flush-count`,
`levisdb.flush-bytes-written`, `levisdb.wal-bytes-written`,
`levisdb.write-stalls`, `levisdb.point-reads`, `levisdb.table-probes`,
`levisdb.bloom-false-positives`, `levisdb.user-bytes-written`, and
`levisdb.background-error`.

Set the `Logger` option to a `*slog.Logger` to receive structured storage-engine
events (open, flush, compaction, WAL rotation and checkpoint, close), mirroring
what LevelDB writes to its `LOG` file. The engine logs only through this logger
— never to stderr or a package global — so the caller controls level, format,
and destination. Routine per-operation detail is emitted at `Debug`, lifecycle
milestones at `Info`; each event carries a `component=levisdb` attribute plus an
`op` and context such as table numbers.

Opening a database also publishes a process-wide `expvar` named `levisdb`, a
map of data directory to its stats, so a `net/http/pprof` or `expvar` HTTP
handler exposes every open database with no extra wiring. Closing a database
removes it from that view.

`Verify` is a scrub for proactive integrity checking: it reads every block of
every on-disk table and forces the per-block CRC32C check that reads already
perform, so bit rot or a truncated file is caught before a query happens to hit
the damaged block. It returns the corrupt tables (`[]CorruptTable`) and changes
nothing on disk; a caller with a replica or backup can then restore or
re-replicate them. It is I/O-heavy on a large database and does not block writes,
so run it during quiet periods. Reads already fail safe on corruption (a bad CRC
errors rather than returning wrong data); Verify only makes the detection
proactive rather than lazy.

## Errors

Sentinel errors returned by the API, all matchable with `errors.Is`:
`ErrNotFound`, `ErrClosed`, `ErrReadOnly`, `ErrEmptyKey`, `ErrInvalidTTL`,
`ErrInvalidRange`, `ErrEntryTooLarge`, `ErrBatchTooLarge`, `ErrIngestRangeDeletes`
(an ingested external file carries range tombstones, which ingest cannot
reproduce), `ErrRetentionExpired`, and `ErrFileNumberExhausted`.

## Replication

levisdb exposes the committed write stream so a follower or change-data-capture
consumer can stay in sync. Every mutation carries a monotonic sequence, and a
consumer records the highest sequence it has durably applied.

- `LatestSeq()` returns the current highest committed sequence without pinning
  anything (cheaper than `Snapshot().Seq()`).
- `WALObserver` (above) delivers the live stream synchronously as batches commit.
- `GetUpdatesSince(seq)` replays every committed mutation after `seq` for a
  consumer that fell behind. Each `WALEntry` carries `Seq`, `Kind`, `Key`,
  `Value`, and for TTL puts `ExpiresAt` (the absolute deadline, so a replica
  reproduces the exact expiry by applying it as `PutOptions.ExpiresAt`).

`GetUpdatesSince` serves mutations still in the live WAL for free. To serve
mutations already flushed and retired, enable retention with `WALRetention` (a
duration) and/or `WALRetentionBytes`; flushed segments are then kept until they
are past *both* horizons. A request below the retained horizon returns
`ErrRetentionExpired`, signalling the consumer to re-bootstrap from a `Snapshot`
and resume `GetUpdatesSince` from there. Delivery is at-least-once: a consumer
may re-see entries after a crash, so it must be idempotent.

Catch-up is bounded by the committed sequence captured when the call starts.
Corrupted or truncated retained segments return an error instead of silently
skipping mutations. WAL history is cleared across a reopen; consumers behind the
startup sequence receive `ErrRetentionExpired` even when retention is enabled.
Ingesting an external file also advances the retention horizon to its assigned
sequence: the ingested mutations bypass the WAL, so older consumers must take
a new snapshot before resuming catch-up.

```go
u, err := db.GetUpdatesSince(lastApplied)
if err != nil {
	// errors.Is(err, levisdb.ErrRetentionExpired) -> re-bootstrap from a snapshot
	return err
}
defer u.Close()
for u.Next() {
	for _, e := range u.Batch() {
		apply(e) // e.Seq, e.Kind, e.Key, e.Value, e.ExpiresAt
	}
}
```

To bootstrap a follower with the existing data (the base the tail builds on),
take a `Snapshot` and call `WriteTo`: it writes the pinned data as an ingestible
table and returns the sequence to resume the tail from. TTL entries keep their
exact stored deadline, so the follower's expiry matches what the tail delivers.
The follower must be fresh or quiesced, since `IngestExternalFile` rejects a file
overlapping keys still live in its memtable.

```go
snap, err := db.Snapshot()
if err != nil {
	return err
}
defer snap.Release()
resume, err := snap.WriteTo(basePath, levisdb.SstWriterOptions{})
if err != nil {
	return err
}
// ship basePath to the follower, then on the follower:
//   follower.IngestExternalFile(basePath)
//   follower.GetUpdatesSince(resume) // resume the tail with no gap
```

`WriteTo` puts the whole snapshot in one file. For a large (multi-terabyte)
database use `WriteToDir`, which rolls the image into bounded files (at
`maxFileBytes`, or `FileSizeMax` when zero) that the follower ingests one at a
time and compacts as normal-sized tables; it returns the ordered chunk paths and
the same resume seq. One snapshot pins the read view for the whole scan, so all
chunks are consistent — but on a large database that scan is long and holds
versions on the source (growing its disk) until it finishes and the snapshot is
released.

For bulk load unrelated to replication, build a table offline with
`SstFileWriter` (keys ascending) and load it with `IngestExternalFile`. The whole
file is assigned one fresh sequence above every committed write and installed at
the bottom tier, so its keys become the newest version of whatever they carry.
The file's key range must not overlap keys still in the memtable; overlapping
already-flushed tables is fine.

## Write-ahead log

```mermaid
stateDiagram-v2
    [*] --> Live: open / rotate
    Live --> Live: append (group commit)
    Live --> Retiring: reaches WALSegmentBytes or a flush
    Retiring --> Retired: flush captures records, manifest records boundary
    Retired --> Deleted: retention off
    Retired --> Reaped: retention on, past age/size horizon
    Deleted --> [*]
    Reaped --> [*]
```

Every mutation is first appended to the WAL. In the default durable mode, a
committed write survives a crash even before the memtable is flushed to a table;
`NoSync` instead trades durability for speed, as described below.

**Group commit.** Concurrent `Put`/`Delete`/`Write` calls are coalesced by a
single committer into one grouped journal write and, in durable mode, one fsync,
so the WAL sees one sequential stream no matter how many goroutines write to it.
Each call returns only after its batch is committed and any `WALObserver` has run.

**Batch atomicity.** A `Batch` is one record: all of its ops commit together or
none do, and it becomes visible to reads and snapshots atomically (crash
durability still follows the selected durability mode).
A global sequence number is assigned to the batch as a contiguous range, and the
read sequence advances past the batch only once it has applied, so a concurrent
reader never sees a batch half-applied.

**Durability modes.** By default (`NoSync` false) the committer fsyncs once per
group, so a returned write is crash-durable and the loss window is just the
in-flight group. `NoSync` skips that per-commit fsync and every table, blob,
manifest, `CURRENT` and directory fsync. A background goroutine still
blocking-fsyncs the live WAL every `WALSyncInterval` (default one second), so
unflushed writes are lost for at most that interval. Flushed data relies on the OS
page cache: a power loss can lose it or leave the database unopenable, while a
process crash loses nothing the OS wrote back. The interval must not be negative;
zero uses the default.

**Rotation and checkpoint.** When the live segment grows past `WALSegmentBytes`
(default 64 MiB) the WAL rotates to a fresh segment and checkpoints: the memtable
the old segment covered is flushed, then the manifest records the first segment
still needed for recovery. Earlier segments are removed or retained for
replication; recovery skips them even when they remain on disk, so filtered values
cannot reappear. A background flush also triggers the checkpoint check, so the WAL
does not keep already-flushed records on disk after writes go idle. The checkpoint
runs on a background goroutine, so a write never blocks on the flush barrier
(backpressure already bounds how far writes get ahead); `Close` waits for an
in-flight checkpoint before it returns. Enabling a `CompactionFilter` can force
an extra checkpoint before filtering so a crash cannot replay a value the filter
discarded.

**Recovery.** On open, levisdb replays the WAL segments back into the memtable,
then resumes. A torn tail from a crash (a half-written final record) is always
tolerated. By default recovery is also lenient about deeper damage: it stops at
the first corrupt record and keeps the intact prefix, so one bit-rotted record
does not make the database unopenable. Set `StrictWALRecovery` to fail the open
on any corruption instead. `ReadOnly` opens replay a crash WAL in memory only,
changing nothing on disk.

**Observation.** A `WALObserver` taps the committed stream in order, after fsync,
once per batch, for replication or change-data capture. See the CDC example
above. Delivery is at-least-once: a consumer resumes from its own stored `Seq`
and must be idempotent; the engine does not retain WAL history for lagging
consumers. `Stats.WALBytesWritten` / `levisdb.wal-bytes-written` report the
cumulative record volume.

## On-disk layout

Under `Dir`, all files sit directly in the directory: a write-ahead log in
segmented, checksummed journal blocks named `<num>.log` (see
[Write-ahead log](#write-ahead-log)); an append-only manifest recording every
flush and compaction, with a `CURRENT` file naming the live manifest; a `LOCK`
file for the single-process lock; `<num>.sst` tables; and, when value separation
is enabled, `<num>.blob` files holding out-of-line values (see
[Value separation](#value-separation)). Tables use LevelDB-style
prefix-compressed data blocks with restart points, a flat index, an embedded
bloom filter, and per-block CRC32C.

The manifest carries a format version in its identity record and records a WAL
recovery boundary plus (when value separation is used) the live blob files. A
binary only opens a manifest whose version it recognizes.

## TTL

`PutOptions.ExpiresAt` is a per-value absolute expiry, a Unix-second instant
(for example `time.Now().Add(ttl).Unix()`; sub-second TTLs are not supported).
Zero means no expiration; a
negative or already-past value returns `ErrInvalidTTL`. The deadline is persisted
as given, so recovery does not restart it. Once the newest value expires it
behaves as a tombstone and never reveals an older value. Point reads evaluate
wall-clock expiry when called; each iterator captures one time at creation so a
scan cannot change halfway through.

## Deduplication

`Options.Deduplication` (off by default) skips a put whose key already holds an
identical value and the same `ExpiresAt`: no WAL record, memtable version, or later
compaction work is produced for an unchanged row. Because `ExpiresAt` is absolute,
re-writing the same key/value/`ExpiresAt` is a byte-identical record, so a caller
replaying an unchanged row any number of times stores one version. It costs one
point lookup per put while enabled; deletes and range deletes are never
deduplicated.

## Range deletes

`DeleteRange(start, end)` removes every key in the half-open range `[start, end)`
as one record, so deleting a large or prefix span is O(1) rather than one
tombstone per key. `end` must be non-empty and strictly greater than `start`,
else `ErrInvalidRange`. The delete applies at the sequence it commits: a snapshot
taken earlier still sees the keys, and a write with a key in the range made after
the call is unaffected. Range deletes persist in a per-table meta-block, shadow
covered keys on reads and scans, and are reclaimed at the bottom compaction tier
once no snapshot needs them. A `WALObserver` and `GetUpdatesSince` deliver a range
delete as a `WALEntry` of kind `EntryDeleteRange` with `Key` = start, `Value` =
end.

## Compaction filtering

Set `Options.CompactionFilter` to decide whether a non-deleted, unexpired value
survives when compaction rewrites it:

```go
opts := levisdb.DefaultOptions("./data")
opts.CompactionFilter = func(entry levisdb.CompactionFilterEntry) bool {
	// Remove values that expire within five minutes instead of rewriting them.
	if entry.ExpiresAt > 0 && entry.ExpiresAt < time.Now().Add(5*time.Minute).Unix() {
		return false
	}
	return true
}

db, err := levisdb.Open(opts)
```

Returning `true` keeps the value. Returning `false` discards it as a logical
tombstone, so an older version of the same key cannot become visible. The input
fields have these meanings:

- `Key`: the user key.
- `Value`: the user value, without internal TTL metadata.
- `ExpiresAt`: the value's absolute expiry as a Unix-second timestamp (the same
  deadline a put set via `PutOptions.ExpiresAt`), or zero for a value without
  expiration.

Expired values and existing tombstones are not passed to the callback. `Key`
and `Value` are copies owned by the callback, so it may retain or modify them.
A kept value can be presented again during a later compaction.

The callback should return promptly and must not call back into the same
database. A callback panic becomes a compaction error: a manual compaction
returns it, while a background compaction records it as the database's persistent
background error.

Filtering is deferred when a snapshot, iterator, or point read is already
pinned. New reads wait while an active filtering compaction commits, preserving
stable read views. Before filtering, levisdb may rotate the WAL and flush the
memtable so a crash cannot replay a discarded value. Writes committed after that
crash-safe cutoff remain untouched until a later compaction. This means enabling
the filter can add checkpoint I/O to compaction.

`CompactRange` forces full compaction and therefore provides a way to run the
configured filter without waiting for automatic tier selection.
