package levisdb

import (
	"bytes"
	"context"
	"encoding/base64"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"
)

// logBytes renders an arbitrary key or value for a log field. Keys and values are
// raw bytes (an md5 hash, binary, control characters), so printing them as a
// string mangles the output and can inject newlines or terminal escapes into
// logs. Each rendered run of bytes made entirely of printable ASCII is logged
// as-is for readability; anything else (any control or high byte) is base64
// URL-encoded without padding, which is unambiguous and log-safe.
//
// A value up to logKeyMax bytes is rendered whole, so a timestamp, UUID, or path
// key stays readable. A longer one is capped to its first logKeyHead and last
// logKeyTail bytes, joined by an elision that carries the full length, so a
// megabyte value cannot bloat a log line (goleveldb shortens debug keys the same
// way). A nil slice logs as empty.
const (
	logKeyMax  = 128
	logKeyHead = 112
	logKeyTail = 8
)

func logBytes(b []byte) string {
	if len(b) <= logKeyMax {
		return encodeLogBytes(b)
	}
	return fmt.Sprintf("%s..(%dB)..%s", encodeLogBytes(b[:logKeyHead]), len(b), encodeLogBytes(b[len(b)-logKeyTail:]))
}

// encodeLogBytes returns b as-is when it is all printable ASCII, else base64
// URL-encoded without padding. A nil or empty slice yields "".
func encodeLogBytes(b []byte) string {
	for _, c := range b {
		if c < 0x20 || c > 0x7e {
			return base64.RawURLEncoding.EncodeToString(b)
		}
	}
	return string(b)
}

// DB is an open levisdb database.
type DB struct {
	opts         Options
	store        *storageT
	alloc        *allocatorT
	man          *manifestWriter
	manNum       uint32 // file number of the live manifest, for rotation cleanup
	replayLogNum uint32 // first WAL needed for recovery; guarded by manMu after Open
	// wal is the single write-ahead log and the segment bookkeeping the
	// checkpoint uses to rotate and retire it.
	wal *dbWAL
	// startupOutputs are tables produced by WAL recovery but not yet protected
	// by a CURRENT-selected manifest. A failed Open removes only these tables,
	// never tables restored from the previous manifest.
	startupOutputs []*tableMeta
	eng            *engineT

	// walSeq is the global monotonic sequence assigned to every mutation as it is
	// logged. readSeq is the highest committed sequence, published only after a
	// batch applies, so snapshot reads never observe a half-applied batch.
	walSeq  atomic.Uint64
	readSeq atomic.Uint64 // highest committed sequence, for snapshot reads
	// filterSafeSeq is the highest sequence whose WAL segment is excluded from
	// recovery by the durable manifest. A filter may physically discard only
	// versions at or below this point, or crash replay could resurrect them.
	filterSafeSeq atomic.Uint64

	sched *scheduler   // serializes flush + compaction off the write path
	snaps *snapshots   // live read snapshots, for compaction retention
	cache *blockCacheT // block cache
	fds   *fdPool      // bounded open-table-descriptor pool

	metrics dbMetrics // cumulative counters since open

	// log is the root storage-engine logger (Options.Logger tagged with
	// component=levisdb, or a discarding logger when none was set). Subsystems
	// derive child loggers from it (see newRootLogger).
	log *slog.Logger

	// walSyncStop stops the NoSync background fsync loop; walSyncWG awaits it.
	walSyncStop chan struct{}
	walSyncWG   sync.WaitGroup

	// fdReapStop stops the idle-descriptor reaper loop; fdReapWG awaits it.
	fdReapStop chan struct{}
	fdReapWG   sync.WaitGroup

	// memFlushStop stops the time-based memtable flush loop; memFlushWG awaits it.
	memFlushStop chan struct{}
	memFlushWG   sync.WaitGroup

	// checkpointWG tracks the at-most-one background WAL checkpoint launched from
	// the write path (maybeCheckpoint), so Close and crash can wait for it to
	// finish before they touch the WAL fields it mutates. checkpointRunning is a
	// single-flight guard: writes trigger a checkpoint often, but only one runs at
	// a time and later triggers are dropped while it is in flight.
	checkpointWG      sync.WaitGroup
	checkpointRunning atomic.Bool

	// writeSlowing latches whether writers are currently in the soft slowdown, so
	// the throttle logs once on entry and once on exit instead of one line per
	// write (a burst over the mark would otherwise flood the log).
	writeSlowing atomic.Bool

	closeMu      sync.Mutex // serializes Close/crash teardown
	manMu        sync.Mutex // guards manifest appends from concurrent scheduler workers
	checkpointMu sync.Mutex

	// blobMu guards the live blob registry (num -> size), the source of truth for
	// which value-separation blob files the manifest references. It feeds the
	// manifest baseline (re-emitting live blobs on rotation) and blob GC. Empty when
	// value separation is off.
	blobMu    sync.Mutex
	liveBlobs map[uint32]int64
	bgMu      sync.Mutex
	bgErr     error

	// seqMu orders sequence assignment with WAL enqueue: a batch reserves its
	// contiguous seq range and enqueues it while holding this, so records are
	// written and recovered in ascending seq order. The WAL fsync/commit runs
	// outside it so a slow commit does not serialize the next batch's enqueue.
	seqMu sync.Mutex

	mu     sync.RWMutex
	closed bool
}

// dbWAL is the write-ahead log and the segment bookkeeping the checkpoint uses
// to rotate and retire it.
type dbWAL struct {
	wal     *walT
	file    *os.File
	num     uint32   // live segment file number
	retired []uint32 // rotated-out segments awaiting removal after their flush
	// reapedThroughSeq is the oldest usable catch-up watermark. Restart, WAL
	// reaping, and ingestion advance it when earlier mutations cannot be served.
	// Atomic because ingestion advances it under db.mu while the reaper uses
	// checkpointMu; concurrent advances must never move the horizon backward.
	reapedThroughSeq atomic.Uint64
}

func (db *DB) setBackgroundError(err error) {
	if err == nil {
		return
	}
	db.bgMu.Lock()
	if db.bgErr == nil {
		db.bgErr = fmt.Errorf("levisdb: persistent database failure: %w", err)
	}
	db.bgMu.Unlock()
}

func (db *DB) backgroundError() error {
	db.bgMu.Lock()
	defer db.bgMu.Unlock()
	return db.bgErr
}

// Batch is an ordered set of writes applied atomically by Write.
type Batch struct {
	ops []batchOp
}

type batchOp struct {
	kind      EntryKind
	key       []byte
	value     []byte
	expiresAt int64
	// rangeDel marks a range delete: key is the inclusive start and value is the
	// exclusive end. kind is ignored for a range delete.
	rangeDel bool
}

// Iterator iterates over key/value pairs in key order.
type Iterator interface {
	// Next advances to the next key; it reports whether one exists.
	Next() bool
	// Key returns the current key. The slice is valid only until the next call to
	// Next or Close; copy it to retain.
	Key() []byte
	// Value returns the current value. The slice is valid only until the next call
	// to Next or Close; copy it to retain.
	Value() []byte
	// ExpiresAt returns the absolute expiration (Unix seconds) of the current entry,
	// or 0 when it has no TTL. Mirrors GetResult.ExpiresAt and WALEntry.ExpiresAt so
	// a scan preserves the exact deadline, not a value re-derived from the wall clock.
	ExpiresAt() int64
	// IsPrefix reports whether the current entry is a common prefix rolled up by
	// IterOptions.Delimiter rather than a key; then Value is nil and ExpiresAt 0.
	IsPrefix() bool
	// Error returns any error accumulated during iteration.
	Error() error
	// Close releases the iterator.
	Close() error
}

// Open opens or creates a database at opts.Dir.
func Open(opts Options) (*DB, error) {
	opts.fillDefaults()
	if err := opts.validate(); err != nil {
		return nil, err
	}

	store, err := openStorageMode(opts.Dir, opts.ReadOnly, opts.NoSync)
	if err != nil {
		return nil, err
	}

	cacheSize := opts.BlockCacheSize
	if opts.DisableBlockCache {
		cacheSize = 0
	}
	db := &DB{
		opts:  opts,
		store: store,
		snaps: newSnapshots(),
		cache: newBlockCache(cacheSize),
		fds:   newFDPool(opts.MaxOpenFiles),
		log:   newRootLogger(opts.Logger),
	}
	db.log.Info("opening database",
		"op", "open", "dir", opts.Dir, "read_only", opts.ReadOnly)

	if err := db.load(); err != nil {
		db.log.Error("open failed", "op", "open", "err", err)
		db.closeAfterOpenError()
		return nil, err
	}
	db.startWALSyncLoop()
	db.startFDReapLoop()
	db.startMemFlushLoop()
	registerMetrics(db)
	db.log.Info("database opened", "op", "open", "recovered_seq", db.readSeq.Load())
	return db, nil
}

// startWALSyncLoop runs a background fsync of the WAL under NoSync to bound the
// crash-loss window. It is a no-op for read-only, durable (sync), or disabled
// (negative interval) configurations.
func (db *DB) startWALSyncLoop() {
	if db.opts.ReadOnly || !db.opts.NoSync || db.opts.WALSyncInterval <= 0 || db.wal == nil {
		return
	}
	stop := make(chan struct{})
	db.walSyncStop = stop
	db.walSyncWG.Add(1)
	// Capture stop and the interval locally so the goroutine never reads db fields
	// that stopWALSyncLoop mutates concurrently.
	interval := db.opts.WALSyncInterval
	go func() {
		defer db.walSyncWG.Done()
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			select {
			case <-stop:
				return
			case <-t.C:
				if _, err := db.wal.wal.syncNow(); err != nil && err != os.ErrClosed {
					db.setBackgroundError(err)
				}
			}
		}
	}()
}

// stopWALSyncLoop signals the background syncer and waits for it to exit. Safe to
// call more than once and when the loop never started.
func (db *DB) stopWALSyncLoop() {
	if db.walSyncStop != nil {
		close(db.walSyncStop)
		db.walSyncStop = nil
	}
	db.walSyncWG.Wait()
}

// startFDReapLoop runs a background sweep that closes table descriptors idle for
// at least FDIdleTimeout, returning them to the OS during quiet periods. It is a
// no-op for read-only opens, when the timeout is disabled, or when descriptors are
// never bounded (no pool). The sweep runs at half the timeout so an idle handle is
// closed within about 1.5 timeouts of its last use.
func (db *DB) startFDReapLoop() {
	if db.opts.ReadOnly || db.opts.FDIdleTimeout <= 0 || db.fds == nil {
		return
	}
	timeout := db.opts.FDIdleTimeout
	interval := timeout / 2
	if interval < time.Second {
		interval = time.Second
	}
	stop := make(chan struct{})
	db.fdReapStop = stop
	db.fdReapWG.Add(1)
	go func() {
		defer db.fdReapWG.Done()
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			select {
			case <-stop:
				return
			case <-t.C:
				if n := db.fds.reapIdle(int64(timeout)); n > 0 {
					db.log.Debug("closed idle table descriptors",
						"op", "fd_reap", "closed", n, "idle_timeout", timeout)
				}
			}
		}
	}()
}

// stopFDReapLoop signals the reaper and waits for it to exit. Safe to call more
// than once and when the loop never started.
func (db *DB) stopFDReapLoop() {
	if db.fdReapStop != nil {
		close(db.fdReapStop)
		db.fdReapStop = nil
	}
	db.fdReapWG.Wait()
}

// startMemFlushLoop runs a background timer that signals a flush once the active
// memtable has held un-flushed data for at least MemtableFlushInterval, bounding the
// idle crash-recovery window and WAL footprint below the size trigger. It tracks the
// dirty age entirely in the goroutine (no write-path cost): an empty memtable resets
// the clock, and a non-empty one that stays non-empty past the interval triggers a
// flush. It is a no-op for read-only or disabled (zero/negative interval) configs.
func (db *DB) startMemFlushLoop() {
	if db.opts.ReadOnly || db.opts.MemtableFlushInterval <= 0 {
		return
	}
	interval := db.opts.MemtableFlushInterval
	// Tick at half the interval so dirty data is flushed within about 1.5 intervals
	// of the first un-flushed write, mirroring the fd reaper's sampling.
	tick := interval / 2
	if tick < time.Millisecond {
		tick = time.Millisecond
	}
	stop := make(chan struct{})
	db.memFlushStop = stop
	db.memFlushWG.Add(1)
	go func() {
		defer db.memFlushWG.Done()
		t := time.NewTicker(tick)
		defer t.Stop()
		var tracker memFlushTracker
		for {
			select {
			case <-stop:
				return
			case now := <-t.C:
				mem, empty := db.eng.memState()
				if tracker.ready(mem, empty, now, interval) {
					// The scheduler's flush is size-gated (needFlush), so a sub-threshold
					// memtable is flushed directly here; flushAndLog serializes with any
					// scheduler flush via flushMu. Then signal the scheduler to run any
					// compaction the new L0 table may have made ready.
					if err := db.flushAndLog(); err != nil {
						db.setBackgroundError(err)
						return
					}
					db.maybeCheckpoint()
					db.sched.Signal()
					tracker.reset() // re-arm after flushing
				}
			}
		}
	}()
}

// memFlushTracker measures dirty age per active memtable. Tracking only whether
// the engine is non-empty is insufficient: a size flush can rotate a dirty
// memtable and a concurrent writer can immediately dirty the replacement, so
// the loop may never observe an empty state and would inherit the old table's
// age, flushing the replacement too early.
type memFlushTracker struct {
	mem   *memtableT
	since time.Time
}

func (t *memFlushTracker) ready(mem *memtableT, empty bool, now time.Time, interval time.Duration) bool {
	if empty {
		t.reset()
		return false
	}
	if t.mem != mem {
		t.mem = mem
		t.since = now
		return false
	}
	return now.Sub(t.since) >= interval
}

func (t *memFlushTracker) reset() {
	t.mem = nil
	t.since = time.Time{}
}

// stopMemFlushLoop signals the time-based flush loop and waits for it to exit. Safe
// to call more than once and when the loop never started.
func (db *DB) stopMemFlushLoop() {
	if db.memFlushStop != nil {
		close(db.memFlushStop)
		db.memFlushStop = nil
	}
	db.memFlushWG.Wait()
}

// closeAfterOpenError releases resources created during a partial Open without
// flushing recovered state or changing the manifest selected by CURRENT.
func (db *DB) closeAfterOpenError() {
	if db.sched != nil {
		db.sched.Close()
	}
	if db.wal != nil {
		_ = db.wal.file.Close()
		if db.wal.num != 0 {
			_ = db.store.removeLog(db.wal.num)
		}
	}
	if db.man != nil {
		_ = db.man.Close()
	}
	if len(db.startupOutputs) > 0 && db.eng != nil {
		unmanifested := make(map[*tableMeta]bool, len(db.startupOutputs))
		for _, table := range db.startupOutputs {
			unmanifested[table] = true
		}
		db.eng.mu.Lock()
		kept := db.eng.tables[:0]
		for _, table := range db.eng.tables {
			if !unmanifested[table] {
				kept = append(kept, table)
			}
		}
		db.eng.tables = kept
		db.eng.mu.Unlock()
		for _, table := range db.startupOutputs {
			_ = table.releaseOwner(true)
		}
		db.startupOutputs = nil
	}
	if db.eng != nil {
		_ = db.eng.Close()
	}
	_ = db.store.Close()
}

// load recovers existing state or initializes a fresh database.
func (db *DB) load() error {
	manNum, ok, err := db.store.readCurrent()
	if err != nil {
		return err
	}

	var startSeq uint64
	var state *manifestState
	if ok {
		state, err = db.replayManifest(manNum)
		if err != nil {
			return err
		}
		startSeq = state.LastSeq
		db.replayLogNum = state.ReplayLogNum
	}

	// Existing WAL segments (from a crash) and the current manifest number come
	// from the shared counter; start the allocator above all of them so no file
	// number is reused.
	logs, lerr := db.store.listLogs()
	if lerr != nil {
		return lerr
	}
	// Every on-disk table must bound the allocator, not just those the manifest
	// records. A crash can leave a table file whose number exceeds every manifested
	// one (an output written and synced before its manifest edit committed).
	// writeTable opens with O_CREATE|O_TRUNC, so if the allocator ever reissues an
	// existing number it silently truncates that file. Seeding start only from the
	// manifest relied on table numbers happening to be below it; scanning the actual
	// directory enforces the "never reuse a file number" invariant instead.
	tables, terr := db.store.listTables()
	if terr != nil {
		return terr
	}
	// Blob files draw from the same never-reused number space; a blob written and
	// synced before its manifest edit committed can exceed every manifested number,
	// so the on-disk blob listing bounds the allocator too (mirrors tables).
	blobs, berr := db.store.listBlobs()
	if berr != nil {
		return berr
	}
	start := db.highestFileNum(state)
	for _, n := range logs {
		if n > start {
			start = n
		}
	}
	for _, n := range tables {
		if n > start {
			start = n
		}
	}
	for _, n := range blobs {
		if n > start {
			start = n
		}
	}
	if ok && manNum > start {
		start = manNum
	}
	db.alloc = newAllocator(start)

	db.eng = newEngine(db.engineConfig(), db.alloc, db.tablePathFn())
	if state != nil {
		if err := db.restoreTables(state); err != nil {
			return err
		}
	}
	originalTables := db.liveTableSet()

	// Replay leftover WAL segments into the memtable. This recovers writes
	// committed since the last flush that a crash left only in the WAL.
	recoveredSeq, err := db.recoverWALMode(logs, startSeq, !db.opts.ReadOnly)
	if !db.opts.ReadOnly {
		db.startupOutputs = db.tablesAddedSince(originalTables)
	}
	if err != nil {
		return err
	}
	if recoveredSeq > startSeq {
		startSeq = recoveredSeq
	}
	if db.opts.ReadOnly {
		db.readSeq.Store(startSeq)
		return nil
	}

	// Open a fresh WAL segment and manifest for this session.
	if err := db.openWAL(startSeq); err != nil {
		return err
	}
	// Recovery flushed every replayed entry; the new baseline can exclude all
	// earlier segments even if a crash interrupts their subsequent deletion.
	db.replayLogNum = db.wal.num
	if err := db.openManifest(); err != nil {
		return err
	}
	db.startupOutputs = nil // CURRENT now protects every recovery output
	// CURRENT now durably names a baseline containing every table produced by
	// recovery. Only at this point is it safe to retire the old WAL segments.
	for _, num := range logs {
		if err := db.store.removeLog(num); err != nil {
			return err
		}
	}
	db.filterSafeSeq.Store(startSeq)
	// Remove stale manifests and orphaned tables now that CURRENT points at the
	// fresh baseline. Read-only opens return above and never perform this.
	db.cleanupManifests()
	db.cleanupTables()
	db.cleanupBlobs()

	db.sched = newScheduler(db.flushEngine)
	return nil
}

func (db *DB) liveTableSet() map[*tableMeta]bool {
	set := make(map[*tableMeta]bool)
	db.eng.mu.RLock()
	for _, table := range db.eng.tables {
		set[table] = true
	}
	db.eng.mu.RUnlock()
	return set
}

func (db *DB) tablesAddedSince(original map[*tableMeta]bool) []*tableMeta {
	var added []*tableMeta
	db.eng.mu.RLock()
	for _, table := range db.eng.tables {
		if !original[table] {
			added = append(added, table)
		}
	}
	db.eng.mu.RUnlock()
	return added
}

// cleanupManifests removes every manifest file except the live one.
func (db *DB) cleanupManifests() {
	nums, err := db.store.listManifests()
	if err != nil {
		return
	}
	for _, n := range nums {
		if n != db.manNum {
			_ = db.store.removeManifest(n)
		}
	}
}

// cleanupTables removes canonical .sst files that are absent from the live
// table set selected by CURRENT. Failures are best-effort: an orphan must not
// make otherwise-valid data unavailable, and a later writable open retries.
func (db *DB) cleanupTables() {
	live := make(map[uint32]bool)
	db.eng.mu.RLock()
	for _, table := range db.eng.tables {
		live[table.num] = true
	}
	db.eng.mu.RUnlock()

	nums, err := db.store.listTables()
	if err != nil {
		return
	}
	for _, num := range nums {
		if live[num] {
			continue
		}
		path, err := db.store.tablePath(num)
		if err == nil {
			_ = removeFileDurable(path, db.opts.NoSync)
		}
	}
}

// cleanupBlobs removes .blob files absent from the live blob set the replayed
// manifest selected: a blob written and synced before its manifest edit committed
// (then lost to a crash) is an orphan. Best-effort, same contract as cleanupTables.
// A blob still referenced by a live table is always in liveBlobs, so this never
// deletes a reachable value.
func (db *DB) cleanupBlobs() {
	db.blobMu.Lock()
	live := make(map[uint32]bool, len(db.liveBlobs))
	for num := range db.liveBlobs {
		live[num] = true
	}
	db.blobMu.Unlock()

	nums, err := db.store.listBlobs()
	if err != nil {
		return
	}
	for _, num := range nums {
		if live[num] {
			continue
		}
		path, err := db.store.blobPath(num)
		if err == nil {
			_ = removeFileDurable(path, db.opts.NoSync)
		}
	}
}

func (db *DB) engineConfig() engineConfigT {
	return engineConfigT{
		MemtableSize:   db.opts.MemtableSize,
		BloomBits:      db.opts.BloomBits,
		BlockSize:      db.opts.BlockSize,
		MaxLevels:      db.opts.MaxLevels,
		FreshCodecName: db.opts.FreshCodec,
		LevelCodecs:    db.opts.LevelCodecs,
		Cache:          db.cache,
		FDs:            db.fds,
		Commit: func(inputs, outputs []*tableMeta, install func()) error {
			return db.commitTableChange(inputs, outputs, install)
		},
		LazyTableMetadata: db.opts.LazyTableMetadata,
		ValueThreshold:    db.opts.ValueThreshold,
		BlobFileSize:      db.opts.BlobFileSize,
		blobPath: func() func(uint32) (string, error) {
			if db.opts.ValueThreshold <= 0 {
				return nil // feature off: no blob path, valueSeparationOn() stays false
			}
			return func(num uint32) (string, error) { return db.store.blobPath(num) }
		}(),
		CommitBlobs: func(added []blobFileMeta) error {
			return db.commitBlobAdd(added)
		},
		NoSync: db.opts.NoSync,
	}
}

func (db *DB) tablePathFn() func(uint32) (string, error) {
	return func(num uint32) (string, error) {
		return db.store.tablePath(num)
	}
}

// maxCompactionBytes maps the option to the compaction config: a negative value
// (caller disabled the cap) becomes 0, which the picker treats as unbounded.
func maxCompactionBytes(v int64) int64 {
	if v < 0 {
		return 0
	}
	return v
}

func (db *DB) compactionConfig() compactionConfigT {
	return compactionConfigT{
		TierRatio:          db.opts.TierRatio,
		TierByteTrigger:    db.opts.TierByteTrigger,
		BloomBits:          db.opts.BloomBits,
		BlockSize:          db.opts.BlockSize,
		FreshCodecName:     db.opts.FreshCodec,
		BottomCodecName:    db.opts.BottomCodec,
		LevelCodecs:        db.opts.LevelCodecs,
		FileSizeBase:       db.opts.FileSizeBase,
		FileSizeMultiplier: db.opts.FileSizeMultiplier,
		FileSizeMax:        db.opts.FileSizeMax,
		MaxLevels:          db.opts.MaxLevels,
		ExpireBefore:       db.snaps.oldestIteratorTime(time.Now().Unix()),
		Filter:             db.opts.CompactionFilter,
		MaxCompactionBytes: maxCompactionBytes(db.opts.MaxCompactionBytes),
		OverlapSelection:   !db.opts.DisableOverlapSelection,
	}
}

// compactionRunConfig atomically decides whether this compaction may apply the
// user filter. If a read view is already pinned, the compaction still proceeds
// but leaves filtering for a later run. A successful reservation blocks new
// reads until release is called.
func (db *DB) compactionRunConfig(forceCheckpoint bool) (retain uint64, cc compactionConfigT, release func(), err error) {
	cc = db.compactionConfig()
	// Checkpoint before reserving the filter interval. Readers wait for that
	// interval while holding db.mu.RLock; checkpoint/Close must never wait on
	// those readers while a filter reservation waits for checkpointMu.
	if cc.Filter != nil && forceCheckpoint {
		if _, prepareErr := db.prepareCompactionFilter(); prepareErr != nil {
			return 0, compactionConfigT{}, func() {}, prepareErr
		}
	}
	safe := db.filterSafeSeq.Load()
	// Zero means unbounded for standalone engine users, so a DB must disable
	// filtering entirely when no sequence has yet become recovery-safe.
	if cc.Filter != nil && safe != 0 && db.snaps.beginCompactionFilter() {
		cc.FilterThrough = safe
		return db.readSeq.Load(), cc, db.snaps.endCompactionFilter, nil
	}
	cc.Filter = nil
	return db.snaps.oldest(db.readSeq.Load()), cc, func() {}, nil
}

// openWAL creates a fresh WAL segment for this session. The global sequence and
// readSeq are seeded from startSeq (the highest recovered seq).
func (db *DB) openWAL(startSeq uint64) error {
	db.walSeq.Store(startSeq)
	db.readSeq.Store(startSeq)
	num := db.alloc.Next()
	if num == 0 {
		return ErrFileNumberExhausted
	}
	path, err := db.store.logPath(num)
	if err != nil {
		return err
	}
	// O_EXCL: a fresh allocator number must not name an existing WAL segment;
	// reusing one would truncate a live segment, so fail loudly instead.
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o644)
	if err != nil {
		return err
	}
	if err := syncDir(filepath.Dir(path), db.opts.NoSync); err != nil {
		_ = f.Close()
		_ = db.store.removeLog(num)
		return err
	}
	w := newWAL(f, db.walBridge(), walConfig{sync: !db.opts.NoSync})
	w.apply = db.applyCommitted
	db.wal = &dbWAL{wal: w, file: f, num: num}
	db.wal.reapedThroughSeq.Store(startSeq)
	return nil
}

// openManifest creates a fresh manifest for this session and records the
// current live table set as its baseline.
func (db *DB) openManifest() error {
	w, num, err := db.newManifestWithBaseline()
	if err != nil {
		return err
	}
	if err := db.store.setCurrent(num); err != nil {
		if currentWasInstalled(err) {
			// CURRENT already names this complete baseline. Keep both it and any
			// recovery outputs it references; the old WAL remains because load
			// stops here, so either pre- or post-rename state can recover safely.
			db.man = w
			db.manNum = num
			db.startupOutputs = nil
			return err
		}
		_ = w.Close()
		_ = db.store.removeManifest(num)
		return err
	}
	db.man = w
	db.manNum = num
	return nil
}

// newManifestWithBaseline creates a new manifest file and writes a baseline
// edit capturing every live table plus the allocated-sequence watermark, so a
// reopen can reconstruct the full state from this one manifest without the
// history that preceded it. It does not touch CURRENT.
func (db *DB) newManifestWithBaseline() (*manifestWriter, uint32, error) {
	num := db.alloc.Next()
	if num == 0 {
		return nil, 0, ErrFileNumberExhausted
	}
	w, err := createManifest(db.store.manifestPath(num), db.opts.NoSync)
	if err != nil {
		return nil, 0, err
	}

	edit := manifestEdit{HasLastSeq: true, LastSeq: db.walSeq.Load(), ReplayLogNum: db.replayLogNum}
	for _, t := range db.eng.Tables() {
		edit.Added = append(edit.Added, manifestTableInfo(t))
	}
	// Re-emit every live blob file so the fresh baseline carries them forward;
	// otherwise rotation would drop their records and orphan referenced blobs.
	db.blobMu.Lock()
	for num, size := range db.liveBlobs {
		edit.AddedBlobs = append(edit.AddedBlobs, manifestBlobInfo{Num: num, Size: size})
	}
	db.blobMu.Unlock()
	if err := w.append(&edit); err != nil {
		_ = w.Close()
		_ = db.store.removeManifest(num)
		return nil, 0, err
	}
	return w, num, nil
}

// maybeRotateManifest replaces the live manifest with a fresh baseline once it
// has accumulated many edits, bounding both the manifest file size and the
// replay cost on the next open. The new manifest is fully written and CURRENT
// swapped before the old is removed, so a crash mid-rotation always leaves
// CURRENT pointing at a complete manifest. Caller holds db.manMu.
func (db *DB) maybeRotateManifest() {
	if db.man.editCount() < manifestRotateEdits {
		return
	}
	w, num, err := db.newManifestWithBaseline()
	if err != nil {
		return // keep appending to the old manifest; rotation is best-effort
	}
	if err := db.store.setCurrent(num); err != nil {
		if !currentWasInstalled(err) {
			_ = w.Close()
			_ = db.store.removeManifest(num)
			return
		}
		// The rename is visible but not known durable. Adopt the new manifest
		// for the live process, preserve the old one as a crash fallback, and
		// poison writes so Close retains the WAL for either recovery path.
		old := db.man
		db.man = w
		db.manNum = num
		_ = old.Close()
		db.setBackgroundError(err)
		return
	}
	old, oldNum := db.man, db.manNum
	db.man = w
	db.manNum = num
	old.Close()
	_ = db.store.removeManifest(oldNum)
	// LevelDB's "Delete type=manifest #num": the superseded manifest after rotation.
	db.log.Debug("deleted obsolete file",
		"op", "gc", "type", "manifest", "file", manifestFileName(oldNum), "new_file", manifestFileName(num))
}

// manifestRotateEdits is the edit threshold that triggers a manifest rotation.
// It is a var only so tests can lower it; it is otherwise constant.
var manifestRotateEdits = 4096

// walCheckpointStallMultiple caps how far the live WAL may outgrow
// Options.WALSegmentBytes before a writer stops firing checkpoints asynchronously
// and instead blocks until the in-flight checkpoint drains. Checkpointing is
// normally async so writes do not stall on the flush barrier, but a sustained
// writer can outrun a single background checkpoint and grow the WAL without bound
// (and with it, crash-recovery cost). Once the segment reaches this multiple of
// WALSegmentBytes, the writer waits, bounding the live WAL at roughly this size.
var walCheckpointStallMultiple int64 = 2

// Close flushes and releases the database. It is safe to call more than once.
func (db *DB) Close() error {
	db.closeMu.Lock()
	defer db.closeMu.Unlock()

	// Mark the DB closed while holding both lifecycle locks, then release the
	// checkpoint lock before draining scheduler workers. A filtering worker may
	// itself be checkpointing; holding checkpointMu while waiting for it would
	// deadlock shutdown.
	db.checkpointMu.Lock()
	db.mu.Lock()
	if db.closed {
		db.mu.Unlock()
		db.checkpointMu.Unlock()
		return nil
	}
	db.closed = true
	db.mu.Unlock()
	db.checkpointMu.Unlock()
	db.log.Info("closing database", "op", "close", "last_seq", db.readSeq.Load())
	deregisterMetrics(db)
	// Wait for any background WAL checkpoint to finish before touching the WAL
	// fields it mutates. closed is now set, so no new checkpoint will start (it
	// returns ErrClosed), and this drains the at-most-one already in flight.
	db.checkpointWG.Wait()
	// Stop the background WAL syncer before closing the WAL so it cannot fsync a
	// closed file. It holds no db locks, so this is safe here.
	db.stopWALSyncLoop()
	db.stopFDReapLoop()
	// Stop the time-based flush loop before the scheduler it signals.
	db.stopMemFlushLoop()
	if db.sched != nil {
		db.sched.Close()
	}

	db.checkpointMu.Lock()
	defer db.checkpointMu.Unlock()
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.opts.ReadOnly {
		var firstErr error
		if err := db.eng.Close(); err != nil {
			firstErr = err
		}
		if err := db.store.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		return firstErr
	}

	firstErr := db.backgroundError()
	setErr := func(e error) {
		if e != nil && firstErr == nil {
			firstErr = e
		}
	}
	// Durable mode flushes buffered writes to tables on clean shutdown so the WAL can
	// be retired. NoSync already accepts a bounded, WAL-recoverable loss model, so its
	// close skips the flush (and the table/manifest fsyncs it entails) and retains the
	// WAL instead: walT.Close flushes the buffered records to the OS page cache, and
	// the next Open replays them exactly as it would after a crash. This turns a
	// data-carrying close from several fsyncs into none, which dominates a workload of
	// many short-lived NoSync databases (tests). Durable mode is unchanged.
	if !db.opts.NoSync {
		// A background flush may already have sealed an immutable memtable, so the
		// first pass drains it and the second captures the active memtable too.
		if err := db.flushAndLog(); err != nil {
			setErr(err)
		} else if err := db.flushAndLog(); err != nil {
			setErr(err)
		}
		// A manifest rotation can fail at the final directory sync after its
		// rename. That failure is recorded asynchronously by commitTableChange even
		// though the table installation itself succeeded. Re-read it before deciding
		// whether WAL removal is safe; firstErr was captured before shutdown flushes.
		setErr(db.backgroundError())
	}
	// Close the fully-synced manifest before retiring its recovery WAL. Some
	// filesystems report deferred writeback errors from Close; in that case the
	// WAL must remain available even though every earlier Sync appeared to pass.
	if db.man != nil {
		setErr(db.man.Close())
	}
	if db.wal != nil {
		setErr(db.wal.wal.Close())
	}
	// Retire the WAL only in durable mode, where the flush above captured every
	// buffered write into a durable table. Under NoSync the WAL is the sole record of
	// the not-yet-flushed tail, so it must survive for the next Open to replay.
	if firstErr == nil && !db.opts.NoSync && db.wal != nil {
		// Delete every WAL segment on disk. This covers the live and retired segments
		// and any left on disk for replication retention (all now captured in tables).
		// Retention is a live-process feature; a consumer re-bootstraps across a
		// restart. Listing the directory is authoritative, so no orphan .log file is
		// left behind.
		nums, listErr := db.store.listLogs()
		if listErr != nil {
			// Fall back to the tracked numbers if the listing fails. Build a fresh
			// slice so db.wal.retired is not mutated by the append.
			nums = make([]uint32, 0, len(db.wal.retired)+1)
			nums = append(nums, db.wal.retired...)
			nums = append(nums, db.wal.num)
		}
		for _, num := range nums {
			if num != 0 {
				setErr(db.store.removeLog(num))
			}
		}
	}
	setErr(db.eng.Close())
	setErr(db.store.Close())
	if firstErr != nil {
		db.log.Error("database closed with error", "op", "close", "err", firstErr)
	} else {
		db.log.Info("database closed", "op", "close")
	}
	return firstErr
}

// crash simulates a process crash for tests: it stops the scheduler and
// releases the directory lock and file handles WITHOUT flushing memtables or
// removing the WAL, leaving exactly the on-disk state a real crash would.
func (db *DB) crash() {
	db.closeMu.Lock()
	defer db.closeMu.Unlock()

	db.checkpointMu.Lock()
	db.mu.Lock()
	if db.closed {
		db.mu.Unlock()
		db.checkpointMu.Unlock()
		return
	}
	db.closed = true
	db.mu.Unlock()
	db.checkpointMu.Unlock()
	deregisterMetrics(db)
	// Drain any in-flight background checkpoint before touching WAL fields, as in
	// Close: a real crash cannot corrupt these, but the test harness must not race
	// the checkpoint goroutine against walFile.Close.
	db.checkpointWG.Wait()
	db.stopWALSyncLoop()
	db.stopFDReapLoop()
	db.stopMemFlushLoop()
	if db.sched != nil {
		db.sched.Close()
	}

	db.checkpointMu.Lock()
	defer db.checkpointMu.Unlock()
	db.mu.Lock()
	defer db.mu.Unlock()
	// Close the WAL WITHOUT fsync: a real crash never fsyncs, and the records
	// already reached the OS page cache in writeGroup, which survives process
	// exit. No segment is removed, so recovery replays them.
	if db.wal != nil && db.wal.file != nil {
		db.wal.file.Close()
	}
	if db.man != nil {
		db.man.Close()
	}
	if db.eng != nil {
		db.eng.Close()
	}
	db.store.Close()
}

// Put applies opts as one set operation.
func (db *DB) Put(opts PutOptions) error {
	var b Batch
	b.Put(opts)
	return db.Write(&b)
}

// Delete removes key.
func (db *DB) Delete(key []byte) error {
	var b Batch
	b.Delete(key)
	return db.Write(&b)
}

// DeleteRange removes every key in the half-open range [start, end): every key k
// with start <= k < end becomes invisible as of this call. It is one record
// regardless of how many keys the range spans, so deleting a large or prefix
// range is O(1) rather than one tombstone per key. end must be strictly greater
// than start and non-empty, else ErrInvalidRange. Keys written after this call
// with a key in the range are unaffected (the delete applies only to the sequence
// at which it commits).
func (db *DB) DeleteRange(start, end []byte) error {
	var b Batch
	b.DeleteRange(start, end)
	return db.Write(&b)
}

// GetResult is the result of a read. Value is the user value; ExpiresAt is the
// stored absolute expiry as a Unix-second timestamp, or 0 when the value has no
// TTL (the same deadline a Put set via PutOptions.ExpiresAt). It is a struct so a
// read can surface per-value metadata without widening the method signature.
type GetResult struct {
	Value     []byte
	ExpiresAt int64
}

// Get returns the value for key, with its stored expiry, at the latest committed
// sequence, or ErrNotFound when the key is absent, deleted, or expired.
func (db *DB) Get(key []byte) (GetResult, error) {
	db.mu.RLock()
	if db.closed {
		db.mu.RUnlock()
		return GetResult{}, ErrClosed
	}
	if len(key) == 0 {
		db.mu.RUnlock()
		return GetResult{}, ErrEmptyKey
	}
	// Keep the captured version alive until the lookup has acquired its read
	// lock. Otherwise a concurrent write and compaction can reclaim this version
	// in the gap between loading readSeq and reading the table set.
	seq := db.snaps.acquireCurrent(&db.readSeq)
	db.mu.RUnlock()
	defer db.snaps.release(seq)
	return db.getAt(seq, key)
}

// getAt resolves key at a specific snapshot sequence.
func (db *DB) getAt(seq uint64, key []byte) (GetResult, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.closed {
		return GetResult{}, ErrClosed
	}
	if len(key) == 0 {
		return GetResult{}, ErrEmptyKey
	}
	v, expiresAt, found, err := db.eng.getWithExpiry(seq, key)
	if err != nil {
		return GetResult{}, err
	}
	if !found {
		return GetResult{}, ErrNotFound
	}
	return GetResult{Value: v, ExpiresAt: expiresAt}, nil
}

// Has reports whether key exists at the latest committed sequence. It is
// cheaper than Get: it is bloom-gated and never copies the value.
func (db *DB) Has(key []byte) (bool, error) {
	db.mu.RLock()
	if db.closed {
		db.mu.RUnlock()
		return false, ErrClosed
	}
	if len(key) == 0 {
		db.mu.RUnlock()
		return false, ErrEmptyKey
	}
	seq := db.snaps.acquireCurrent(&db.readSeq)
	db.mu.RUnlock()
	defer db.snaps.release(seq)
	return db.hasAt(seq, key)
}

// hasAt resolves membership at a specific snapshot sequence.
func (db *DB) hasAt(seq uint64, key []byte) (bool, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.closed {
		return false, ErrClosed
	}
	if len(key) == 0 {
		return false, ErrEmptyKey
	}
	found, deleted, err := db.eng.has(seq, key)
	if err != nil {
		return false, err
	}
	return found && !deleted, nil
}

// LatestSeq returns the highest committed sequence number: every mutation with a
// sequence at or below it is visible to reads (and crash-durable unless NoSync is
// enabled). It is the resume point a WALObserver consumer records, and the sequence
// a replica has caught up to. A closed database returns 0. Unlike Snapshot().Seq()
// it pins nothing, so it is a cheap way to read the current write position.
func (db *DB) LatestSeq() uint64 {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.closed {
		return 0
	}
	return db.readSeq.Load()
}

// backpressure poll/slowdown tuning. The slowdown delay matches LevelDB's
// ~1ms-per-write nudge; the hard-stop path polls at the same cadence and
// re-signals the scheduler so a blocked writer always makes progress once
// compaction drains the engine.
const (
	writeSlowdownDelay = time.Millisecond
	writeStopPoll      = time.Millisecond
)

// Write applies a batch atomically.
func (db *DB) Write(b *Batch) error {
	if b == nil || len(b.ops) == 0 {
		return nil
	}
	// Reject an empty key before throttling so a bad batch fails fast; writeBatch
	// re-checks under the lock.
	for _, op := range b.ops {
		if len(op.key) == 0 {
			return ErrEmptyKey
		}
	}
	db.throttleWrite()
	db.mu.RLock()
	err := db.writeBatch(b)
	db.mu.RUnlock()
	if err != nil {
		return err
	}
	db.maybeCheckpoint()
	return nil
}

// throttleWrite applies write backpressure before the batch is logged, so a
// burst cannot outrun the serialized compactor and grow the fresh tier without
// bound. It never holds db.mu, so background flush/compaction keeps running
// while a writer waits.
func (db *DB) throttleWrite() {
	if db.opts.ReadOnly {
		return
	}
	slow, stop := db.opts.L0SlowdownTables, db.opts.L0StopTables
	if slow <= 0 && stop <= 0 {
		return
	}
	stalled := false
	// Hard stop: block while the fresh tier is at or above the stop threshold,
	// re-signalling the scheduler so it drains, until it falls below stop.
	if stop > 0 {
		for n := db.eng.depth0Count(); n >= stop; n = db.eng.depth0Count() {
			if !stalled {
				db.metrics.writeStalls.Add(1)
				stalled = true
				// LevelDB's "Too many L0 files; waiting...".
				db.log.Debug("write stalled: too many fresh-tier tables",
					"op", "stall", "reason", "stop", "l0_tables", n, "l0_stop", stop)
			}
			db.mu.RLock()
			closed := db.closed
			db.mu.RUnlock()
			// Stop waiting if the DB closed or a background compaction/flush failure
			// is latched: the tier will never drain, so let writeBatch surface the
			// error instead of spinning here forever.
			if closed || db.backgroundError() != nil {
				return
			}
			db.sched.Signal()
			time.Sleep(writeStopPoll)
		}
	}
	// Soft slowdown: a brief delay on every write while the fresh tier is over the
	// mark (skip if the hard path already stalled this write). The delay is
	// per-write backpressure, but the log is coalesced via writeSlowing: one line
	// when writers enter the slowdown and one when it clears, not one per write.
	n := db.eng.depth0Count()
	if !stalled && slow > 0 && n >= slow {
		db.metrics.writeStalls.Add(1)
		if db.writeSlowing.CompareAndSwap(false, true) {
			// LevelDB's "Current memtable full; waiting...".
			db.log.Debug("write slowdown started: fresh tier over slowdown mark",
				"op", "stall", "reason", "slowdown", "l0_tables", n, "l0_slowdown", slow,
				"delay", writeSlowdownDelay)
		}
		time.Sleep(writeSlowdownDelay)
	} else if !stalled && db.writeSlowing.CompareAndSwap(true, false) {
		db.log.Debug("write slowdown ended: fresh tier back under slowdown mark",
			"op", "stall", "reason", "slowdown", "l0_tables", n, "l0_slowdown", slow)
	}
}

func (db *DB) writeBatch(b *Batch) error {
	if db.closed {
		return ErrClosed
	}
	if db.opts.ReadOnly {
		return ErrReadOnly
	}
	if err := db.backgroundError(); err != nil {
		return err
	}
	if b == nil || b.Len() == 0 {
		return nil
	}

	entries := make([]walEntry, 0, len(b.ops))
	now := time.Now()
	// The whole batch is applied to the memtable before any flush check, so bound
	// the cumulative bytes as well as each entry. Both limits keep the skiplist
	// arena (uint32 offsets) well below 2^32.
	var total, userBytes int64
	// seen and rangeDels record the keys earlier ops of the batch touched, for
	// deduplication; they stay nil when it is off.
	var seen map[string]struct{}
	var rangeDels []batchOp
	if db.opts.Deduplication {
		seen = make(map[string]struct{}, len(b.ops))
	}
	for _, op := range b.ops {
		if len(op.key) == 0 {
			return ErrEmptyKey
		}
		if op.rangeDel {
			// A range delete needs a non-empty exclusive end strictly above start.
			if len(op.value) == 0 || bytes.Compare(op.key, op.value) >= 0 {
				return ErrInvalidRange
			}
			entrySize := len(op.key) + len(op.value)
			if entrySize > maxEntrySize {
				return ErrEntryTooLarge
			}
			total += int64(entrySize)
			if total > int64(maxEntrySize) {
				return ErrBatchTooLarge
			}
			entries = append(entries, walEntry{Kind: walKindRangeDelete, Key: op.key, Value: op.value})
			if db.opts.Deduplication {
				rangeDels = append(rangeDels, op)
			}
			continue
		}
		// Reject an entry that would approach the uint32 offset limits and
		// silently corrupt the skiplist arena or a data block. A TTL value carries
		// an extra 8-byte expiry prefix, so count it toward the limit.
		entrySize := len(op.key) + len(op.value)
		if op.expiresAt != 0 {
			entrySize += expiryPrefixLen
		}
		if entrySize > maxEntrySize {
			return ErrEntryTooLarge
		}
		total += int64(entrySize)
		if total > int64(maxEntrySize) {
			return ErrBatchTooLarge
		}
		if err := validateExpiresAt(now, op.expiresAt); err != nil {
			return err
		}
		// Deduplication: skip a put whose committed value, and absolute expiry,
		// already match. Because ExpiresAt is absolute, re-writing the same
		// key/value/ExpiresAt is byte-identical, so a caller rewriting an unchanged
		// row (even thousands of times) adds no WAL record, memtable version, or
		// compaction work. Only puts dedup; deletes and range deletes always apply.
		// The committed value predates the batch, so a put is never skipped after
		// an earlier op of the same batch touched its key.
		if db.opts.Deduplication {
			touched := batchTouched(seen, rangeDels, op.key)
			seen[string(op.key)] = struct{}{}
			if op.kind == EntryPut && !touched && db.isDuplicatePut(op) {
				continue
			}
		}
		kind := walKind(op.kind)
		if kind == walKindPut && op.expiresAt != 0 {
			kind = walKindPutTTL
		}
		entries = append(entries, walEntry{
			Kind:      kind,
			Key:       op.key,
			Value:     op.value,
			ExpiresAt: op.expiresAt,
		})
		userBytes += int64(len(op.key) + len(op.value))
	}

	if len(entries) == 0 {
		return nil
	}
	if err := db.appendWAL(entries); err != nil {
		db.setBackgroundError(err)
		return err
	}
	// Logical bytes the caller actually stored (post-dedup), the write-amplification
	// denominator: disk bytes written / this.
	db.eng.userBytesWritten.Add(userBytes)
	return nil
}

// batchTouched reports whether an earlier op of a batch wrote key: a point op
// recorded in seen, or a range delete covering it.
func batchTouched(seen map[string]struct{}, rangeDels []batchOp, key []byte) bool {
	if _, ok := seen[string(key)]; ok {
		return true
	}
	for _, rd := range rangeDels {
		if bytes.Compare(key, rd.key) >= 0 && bytes.Compare(key, rd.value) < 0 {
			return true
		}
	}
	return false
}

// isDuplicatePut reports whether op would store a value identical to the one
// already committed for its key: same value bytes and the same absolute expiry.
// It is called only when Options.Deduplication is set, under db.mu held by the
// caller (writeBatch runs inside Write's read lock). A tombstoned or absent key is
// never a duplicate, so the put proceeds. A lookup error (for example a corrupt
// table) is treated as "not a duplicate" so the write still happens; the error
// surfaces on the caller's own read, not here.
func (db *DB) isDuplicatePut(op batchOp) bool {
	cur, expiresAt, found, err := db.eng.getWithExpiry(db.readSeq.Load(), op.key)
	if err != nil || !found {
		return false
	}
	return expiresAt == op.expiresAt && bytes.Equal(cur, op.value)
}

// reserveSeq atomically reserves n consecutive global sequence numbers and
// returns the first. It fails rather than wrap the 56-bit ikey sequence space.
func (db *DB) reserveSeq(n uint64) (uint64, error) {
	for {
		cur := db.walSeq.Load()
		if cur > maxIKeySeq || n > maxIKeySeq-cur {
			return 0, fmt.Errorf("levisdb: sequence number exhausted")
		}
		if db.walSeq.CompareAndSwap(cur, cur+n) {
			return cur + 1, nil
		}
	}
}

// appendWAL assigns the batch a contiguous seq range and enqueues it to the
// single WAL under db.seqMu, so records are written and recovered in ascending
// seq order. The fsync/commit runs outside seqMu, so a slow commit does not
// serialize the next batch's enqueue. readSeq advances only after the batch
// applies (publishSeq), so a snapshot never observes it half-applied.
func (db *DB) appendWAL(entries []walEntry) error {
	db.seqMu.Lock()
	base, err := db.reserveSeq(uint64(len(entries)))
	if err != nil {
		db.seqMu.Unlock()
		return err
	}
	for i := range entries {
		entries[i].Seq = base + uint64(i)
	}
	pb, mustCommit, err := db.wal.wal.enqueue(entries)
	db.seqMu.Unlock()
	if err != nil {
		return err
	}
	return db.wal.wal.runCommit(pb, mustCommit)
}

// maxWALSegmentSize returns the current WAL segment byte count, the checkpoint
// trigger.
func (db *DB) maxWALSegmentSize() int64 {
	if db.wal == nil {
		return 0
	}
	return db.wal.wal.currentSize()
}

// maybeCheckpoint rotates and retires the WAL once it grows past
// Options.WALSegmentBytes. It runs the checkpoint on a background goroutine so a
// writer never blocks on the flush barrier; write backpressure (throttleWrite)
// already bounds how far ahead writes can get. It is called both from the write
// path and after a background flush, so WAL retirement tracks flush progress and
// the WAL does not retain already-flushed records when writes go idle. Only one
// checkpoint runs at a time (checkpointRunning), and Close/crash wait for an
// in-flight one via checkpointWG. The synchronous force path
// (prepareCompactionFilter) still calls checkpointWALMode directly.
func (db *DB) maybeCheckpoint() {
	if db.opts.ReadOnly {
		return
	}
	segBytes := db.opts.WALSegmentBytes
	size := db.maxWALSegmentSize()
	if size < segBytes {
		return
	}
	// Single-flight: at most one checkpoint runs at a time. If one is already
	// running, the write normally proceeds without blocking (async) - but if the
	// live WAL has grown past the hard cap, the writer has outrun the background
	// checkpoint, so stall here until it drains rather than let the WAL grow
	// without bound. This bounds the live WAL (and crash-recovery cost) at roughly
	// walCheckpointStallMultiple * WALSegmentBytes.
	if !db.checkpointRunning.CompareAndSwap(false, true) {
		stallBytes := saturatingByteMultiple(segBytes, walCheckpointStallMultiple)
		for size >= stallBytes {
			db.mu.RLock()
			closed := db.closed
			db.mu.RUnlock()
			if closed || db.backgroundError() != nil {
				return
			}
			if !db.checkpointRunning.Load() {
				return
			}
			time.Sleep(writeStopPoll)
			size = db.maxWALSegmentSize()
		}
		return
	}
	// Register the checkpoint under db.mu with the closed check, so Close/crash
	// (which set closed under db.mu.Lock before calling checkpointWG.Wait) never
	// race a WaitGroup.Add against their Wait: either we add before closed is set,
	// or we observe closed and do not add.
	db.mu.RLock()
	if db.closed {
		db.mu.RUnlock()
		db.checkpointRunning.Store(false)
		return
	}
	db.checkpointWG.Add(1)
	db.mu.RUnlock()
	go func() {
		defer db.checkpointWG.Done()
		defer db.checkpointRunning.Store(false)
		if err := db.checkpointWAL(); err != nil && err != ErrClosed {
			db.setBackgroundError(err)
		}
	}()
}

func (db *DB) checkpointWAL() error {
	_, err := db.checkpointWALMode(false)
	return err
}

// prepareCompactionFilter retires the recovery WAL through a stable sequence
// before table compaction physically removes any value at or below it. Without
// this checkpoint, replaying the still-live WAL after a crash could resurrect a
// value that the filter removed from its table.
func (db *DB) prepareCompactionFilter() (uint64, error) {
	safe := db.filterSafeSeq.Load()
	if db.readSeq.Load() <= safe {
		return safe, nil
	}
	return db.checkpointWALMode(true)
}

func (db *DB) checkpointWALMode(force bool) (uint64, error) {
	db.checkpointMu.Lock()
	defer db.checkpointMu.Unlock()

	if db.closed {
		return db.filterSafeSeq.Load(), ErrClosed
	}
	if db.opts.ReadOnly {
		return db.filterSafeSeq.Load(), ErrReadOnly
	}
	if !force && db.maxWALSegmentSize() < db.opts.WALSegmentBytes {
		return db.filterSafeSeq.Load(), nil
	}
	if force && db.readSeq.Load() <= db.filterSafeSeq.Load() {
		return db.filterSafeSeq.Load(), nil
	}
	ckStart := time.Now()
	walBytes := db.maxWALSegmentSize()
	// Rotate the WAL to a fresh segment, recording the retired segment.
	num := db.alloc.Next()
	if num == 0 {
		return db.filterSafeSeq.Load(), ErrFileNumberExhausted
	}
	db.log.Debug("wal checkpoint started",
		"op", "checkpoint", "force", force, "wal_bytes", walBytes, "new_wal", walName(num))
	path, err := db.store.logPath(num)
	if err != nil {
		return db.filterSafeSeq.Load(), err
	}
	// O_EXCL: a fresh allocator number must not name an existing WAL segment;
	// reusing one would truncate a live segment, so fail loudly instead.
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o644)
	if err != nil {
		return db.filterSafeSeq.Load(), err
	}
	if err := syncDir(filepath.Dir(path), db.opts.NoSync); err != nil {
		_ = f.Close()
		_ = db.store.removeLog(num)
		return db.filterSafeSeq.Load(), err
	}
	oldNum := db.wal.num
	oldFile, cutoff, err := db.wal.wal.rotate(f, &db.readSeq)
	if err != nil {
		_ = f.Close()
		_ = removeFileDurable(path, db.opts.NoSync)
		return db.filterSafeSeq.Load(), err
	}
	db.wal.file = f
	db.wal.num = num
	db.wal.retired = append(db.wal.retired, oldNum)
	if err := oldFile.Close(); err != nil {
		return db.filterSafeSeq.Load(), err
	}

	// Two passes cover the case where an immutable memtable already existed when
	// the checkpoint began: the first drains it, the second captures the active
	// table that contains every write from the retired segment. flushAndLog so a
	// checkpoint flush is traceable like a scheduled one.
	if err := db.flushAndLog(); err != nil {
		return db.filterSafeSeq.Load(), err
	}
	if err := db.flushAndLog(); err != nil {
		return db.filterSafeSeq.Load(), err
	}
	if err := db.backgroundError(); err != nil {
		return db.filterSafeSeq.Load(), err
	}
	// Record the recovery boundary before allowing filters to discard versions.
	// Retained logs remain available to CDC, but must never be replayed into the
	// filtered table set. Serialize this edit and baseline rotation together.
	db.manMu.Lock()
	err = db.man.append(&manifestEdit{ReplayLogNum: num})
	if err == nil {
		db.replayLogNum = num
		db.maybeRotateManifest()
	}
	db.manMu.Unlock()
	if err != nil {
		db.setBackgroundError(err)
		return db.filterSafeSeq.Load(), err
	}
	if err := db.backgroundError(); err != nil {
		return db.filterSafeSeq.Load(), err
	}
	// Flushed through cutoff; the old segments are now captured in tables. With
	// retention off they are deleted immediately. With retention on they are left
	// on disk for GetUpdatesSince and the disk-driven reaper deletes them once past
	// the age/size horizon.
	retain := db.opts.WALRetention > 0 || db.opts.WALRetentionBytes > 0
	for len(db.wal.retired) > 0 {
		segNum := db.wal.retired[0]
		if !retain {
			if err := db.store.removeLog(segNum); err != nil {
				return db.filterSafeSeq.Load(), err
			}
		}
		db.wal.retired = db.wal.retired[1:]
	}
	if retain {
		db.reapRetainedWAL(db.wal.num)
	}
	// Advance filterSafeSeq only forward: a concurrent force checkpoint may already
	// have stored a higher cutoff, so never move it backward.
	safe := db.filterSafeSeq.Load()
	if cutoff > safe {
		db.filterSafeSeq.Store(cutoff)
		safe = cutoff
	}
	db.log.Debug("wal checkpoint done",
		"op", "checkpoint", "cutoff", cutoff, "filter_safe_seq", safe, "dur", time.Since(ckStart))
	return safe, nil
}

// applyCommitted installs one committed WAL batch into the memtable and advances
// readSeq over it. The single WAL commits batches in seq order, so readSeq is a
// simple forward store and a snapshot never observes a half-applied batch.
func (db *DB) applyCommitted(entries []walEntry) {
	if len(entries) == 0 {
		return
	}
	for i := range entries {
		e := &entries[i]
		switch e.Kind {
		case walKindDelete:
			db.eng.del(e.Seq, e.Key)
		case walKindRangeDelete:
			db.eng.delRange(e.Seq, e.Key, e.Value)
		case walKindPutTTL:
			db.eng.putTTL(e.Seq, e.Key, e.Value, e.ExpiresAt)
		default:
			db.eng.Put(e.Seq, e.Key, e.Value)
		}
	}
	db.publishSeq(entries[len(entries)-1].Seq)
	// Signal a flush if the memtable reached the threshold; the scheduler drains
	// it off this goroutine so writes are not blocked by flush or compaction.
	if db.eng.needFlush() {
		db.sched.Signal()
	}
}

// publishSeq advances readSeq to seq. Batches commit in seq order on the single
// WAL, so a forward CAS keeps readSeq a true "all seqs <= readSeq are applied"
// watermark.
func (db *DB) publishSeq(seq uint64) {
	for {
		cur := db.readSeq.Load()
		if seq <= cur {
			return
		}
		if db.readSeq.CompareAndSwap(cur, seq) {
			return
		}
	}
}

// flushEngine flushes the memtable and runs any ready compaction, recording each
// change in the manifest. It is the scheduler's work unit.
func (db *DB) flushEngine() {
	s := db.eng

	// Flush and compaction alternate: flush any over-limit memtable, then drain
	// every ready tier, and repeat until neither has work. A flush-until-drained
	// loop followed by a one-shot compaction pass let a continuous write stream
	// keep needFlush true and service flushes forever, never compacting, so the
	// fresh tier grew until writes hard stopped (the 12s-per-flush stall). Pairing
	// each flush round with a compaction round bounds the fresh tier: L0 can no
	// longer outrun the compactor within a pass. needFlush stays true across the
	// flush (imm is installed mid-flush, so a writer that fills the next active
	// memtable can't re-signal), which is why the flush is re-checked in-loop
	// rather than relying on the scheduler to re-arm.
	for {
		flushed := false
		if s.needFlush() {
			if !db.flushOnce(s) {
				return
			}
			flushed = true
			// A flush captured memtable data into a table, so the WAL records it
			// covered are now redundant. Trigger the checkpoint check here (not just
			// on the write path) so WAL retirement tracks flush progress and the WAL
			// does not stay large when writes go idle after a flush.
			db.maybeCheckpoint()
		}
		compacted := db.compactOnce(s)
		if db.backgroundError() != nil {
			return
		}
		if !flushed && !compacted {
			return
		}
	}
}

// flushOnce flushes the active memtable once, logging the before/after detail.
// It returns false (and latches the background error) on flush failure.
func (db *DB) flushOnce(s *engineT) bool {
	logFlush := db.log.Enabled(context.Background(), slog.LevelDebug)
	var memSize int64
	var start time.Time
	if logFlush {
		memSize = s.memSize()
		start = time.Now()
		db.log.Debug("flush started",
			"op", "flush", "memtable_entries", s.memCount(), "memtable_bytes", memSize)
	}
	if err := s.Flush(); err != nil {
		db.log.Error("flush failed", "op", "flush", "err", err)
		db.setBackgroundError(err)
		return false
	}
	if logFlush {
		l0Tables, l0Bytes := s.tierTableStats(0)
		tableNum, tableEntries, tableBytes := s.newestTable()
		db.log.Debug("memtable flushed",
			"op", "flush", "memtable_bytes", memSize,
			"table_file", tableName(tableNum), "table_entries", tableEntries, "table_bytes", tableBytes,
			"l0_tables", l0Tables, "l0_bytes", l0Bytes,
			"levels", s.levelSummary(), "dur", time.Since(start))
	}
	return true
}

// flushAndLog flushes once from a non-scheduler caller (shutdown) and logs the
// same detail as flushOnce, but only when a table was actually written: the
// shutdown path flushes unconditionally and twice, so the active-memtable pass
// and any no-op second pass must stay silent rather than emit a phantom flush
// line with stale numbers. A written table changes the newest table number.
func (db *DB) flushAndLog() error {
	logFlush := db.log.Enabled(context.Background(), slog.LevelDebug)
	var memSize int64
	var start time.Time
	beforeNum, _, _ := db.eng.newestTable()
	if logFlush {
		memSize = db.eng.memSize()
		start = time.Now()
	}
	if err := db.eng.Flush(); err != nil {
		db.log.Error("flush failed", "op", "flush", "err", err)
		return err
	}
	afterNum, tableEntries, tableBytes := db.eng.newestTable()
	if logFlush && afterNum != beforeNum {
		l0Tables, l0Bytes := db.eng.tierTableStats(0)
		db.log.Debug("memtable flushed",
			"op", "flush", "memtable_bytes", memSize,
			"table_file", tableName(afterNum), "table_entries", tableEntries, "table_bytes", tableBytes,
			"l0_tables", l0Tables, "l0_bytes", l0Bytes,
			"levels", db.eng.levelSummary(), "dur", time.Since(start))
	}
	return nil
}

// compactOnce runs a single ready-tier compaction and returns whether one ran.
// false means nothing was ready (or setup/compaction failed, in which case the
// background error is latched). Reclaims delete-heavy tiers early.
func (db *DB) compactOnce(s *engineT) bool {
	// A tombstone can only be dropped when the retained sequence covers it.
	// While a live snapshot pins the oldest retained sequence below the
	// committed one, a tombstone-triggered compaction reclaims nothing and
	// merely relocates the delete-heavy tier one level deeper, where it
	// re-fires without bound. Gate the trigger off in that state; count-based
	// compaction still runs.
	tombstoneRatio := db.opts.TombstoneCompactionRatio
	if db.snaps.oldest(db.readSeq.Load()) < db.readSeq.Load() {
		tombstoneRatio = 0
	}
	depth := s.pickCompaction(db.opts.TierRatio, db.opts.TierByteTrigger, tombstoneRatio, !db.opts.DisableOverlapSelection, db.opts.MinCompactionTables)
	if depth < 0 {
		return false
	}
	// Retain versions a live snapshot might still read; with no snapshots,
	// oldest returns the current committed seq so only the newest survives.
	retain, cc, release, err := db.compactionRunConfig(true)
	if err != nil {
		if err != ErrClosed {
			db.setBackgroundError(err)
		}
		return false
	}
	logCompaction := db.log.Enabled(context.Background(), slog.LevelDebug)
	var start time.Time
	if logCompaction {
		start = time.Now()
		db.log.Debug("compaction started",
			"op", "compaction", "depth", depth, "input_tables", s.tierTableCount(depth))
	}
	err = s.Compact(depth, retain, cc)
	release()
	if err != nil {
		db.log.Error("compaction failed", "op", "compaction", "depth", depth, "err", err)
		db.setBackgroundError(err)
		return false
	}
	res := s.takeLastCompaction()
	// A throttled or no-reclaim merge leaves res.Done false and changes nothing.
	// Report that so the scheduler loop stops instead of re-picking the identical
	// tier forever: the picker would keep selecting it (its table count still trips
	// the trigger) while the compactor keeps declining, a hot spin. Returning false
	// parks the compactor until the next flush or write re-arms it.
	if !res.Done {
		return false
	}
	if logCompaction {
		db.logCompactionOutputs(res.Outputs)
		db.log.Debug("compaction done",
			"op", "compaction", "depth", depth, "output_depth", res.OutputDepth,
			"input_tables", res.InputTables, "input_tables_next", res.InputTablesNext,
			"input_files", tableNames(res.InputNums), "input_bytes", res.InputBytes,
			"output_tables", res.OutputTables, "output_files", tableNames(res.OutputNums),
			"output_bytes", res.OutputBytes, "keys_written", res.KeysWritten,
			"keys_dropped", res.KeysDropped, "retain_seq", res.RetainSeq,
			"min_seq", res.MinSeq, "max_seq", res.MaxSeq,
			"levels", s.levelSummary(), "dur", time.Since(start))
	}
	return true
}

// logCompactionOutputs emits one Debug line per table a compaction produced,
// mirroring LevelDB's "Generated table #num@level: keys, bytes" and goleveldb's
// "table@build created" line: the file, its tier, entry count,
// size, and user-key range.
func (db *DB) logCompactionOutputs(outs []compactionOutputInfo) {
	for _, o := range outs {
		db.log.Debug("compaction output",
			"op", "compaction", "table_file", tableName(o.Num), "depth", o.Depth,
			"entries", o.Entries, "bytes", o.Size,
			"min_key", logBytes(o.MinKey), "max_key", logBytes(o.MaxKey))
	}
}

// CompactRange forces a full compaction, collapsing all tiers so tombstones and
// dead versions are reclaimed without waiting for the tier threshold. The
// start/end bounds are advisory: the whole keyspace is compacted regardless.
// Versions a live snapshot may still read are retained. It blocks until done and
// is serialized against background compaction.
func (db *DB) CompactRange(start, end []byte) error {
	db.mu.RLock()
	err := db.validateManualCompaction()
	db.mu.RUnlock()
	if err != nil {
		return err
	}
	if db.opts.CompactionFilter != nil {
		if _, err := db.prepareCompactionFilter(); err != nil {
			return err
		}
	}
	db.mu.RLock()
	defer db.mu.RUnlock()
	if err := db.validateManualCompaction(); err != nil {
		return err
	}
	// LevelDB's "Manual compaction at level-N from .. to ..". Bounds are advisory
	// (the whole keyspace is compacted), but logging them records the request.
	db.log.Debug("manual compaction requested",
		"op", "compaction", "manual", true,
		"start", logBytes(start), "end", logBytes(end))
	return db.compactEngineFully()
}

// validateManualCompaction checks state while the caller holds db.mu for the
// full operation, preventing Close from releasing tables or the manifest under
// an in-flight manual compaction.
func (db *DB) validateManualCompaction() error {
	if db.closed {
		return ErrClosed
	}
	if db.opts.ReadOnly {
		return ErrReadOnly
	}
	if err := db.backgroundError(); err != nil {
		return err
	}
	return nil
}

// compactEngineFully flushes then merges all tables into sized bottom-tier
// outputs, reclaiming tombstones and dead versions.
func (db *DB) compactEngineFully() error {
	if err := db.flushAndLog(); err != nil {
		return err
	}

	retain, cc, release, err := db.compactionRunConfig(false)
	if err != nil {
		return err
	}
	logCompaction := db.log.Enabled(context.Background(), slog.LevelDebug)
	start := time.Now()
	err = db.compactTiered(retain, cc)
	release()
	if err != nil {
		return err
	}
	if res := db.eng.takeLastCompaction(); logCompaction && res.Done {
		db.logCompactionOutputs(res.Outputs)
		db.log.Debug("compaction done",
			"op", "compaction", "manual", true, "output_depth", res.OutputDepth,
			"input_tables", res.InputTables, "input_files", tableNames(res.InputNums),
			"input_bytes", res.InputBytes, "output_tables", res.OutputTables,
			"output_files", tableNames(res.OutputNums), "output_bytes", res.OutputBytes,
			"keys_written", res.KeysWritten, "keys_dropped", res.KeysDropped,
			"retain_seq", res.RetainSeq, "min_seq", res.MinSeq, "max_seq", res.MaxSeq,
			"levels", db.eng.levelSummary(), "dur", time.Since(start))
	}
	return nil
}

// compactTiered runs a full manual compaction one tier at a time instead of
// merging every tier in a single pass. CompactAll opens an iterator over every
// table at once and commits only after the whole merge, so on a large dataset it
// needs scratch space for both the old and new tables (~2x the data), holds a
// merge heap over all sources (memory), and leaves the entire reclaim in one
// non-atomic window that a crash wastes. Compacting tier by tier bounds each
// merge to a single tier's tables and commits (deleting those inputs) before the
// next tier starts, so scratch, memory, and the crash blast radius are all
// bounded to one tier.
//
// The cascade relocates every shallower tier down into the deepest populated tier
// (bottom), then collapses that tier in place to drop tombstones. It stops at the
// deepest populated tier rather than the configured cap so data already low in the
// ladder is not rewritten once per intervening tier down to the cap.
//
// The filter and tombstone drop run only on that final bottom pass: Compact
// applies cc.Filter whenever it is set, so a key relocated through N tiers would be
// filtered N times, violating the once-per-surviving-key contract. Intermediate
// hops therefore relocate with Filter disabled (they never drop tombstones anyway,
// only the bottom does); the final pass carries the filter, collapses in place
// (CollapseInPlace), and via RewriteSingle runs even after the cascade collapsed
// the data to a single bottom table.
func (db *DB) compactTiered(retain uint64, cc compactionConfigT) error {
	// A manual full compaction drives Compact directly per depth, bypassing the
	// picker (where the min-tables floor lives), so every hop runs and the ladder
	// fully collapses to the bottom. Overlap scoping and the byte cap still bound
	// each hop.
	bottom := db.eng.maxPopulatedDepth()
	for depth := 0; depth < bottom; depth++ {
		hop := cc
		hop.Filter = nil
		if err := db.eng.Compact(depth, retain, hop); err != nil {
			return err
		}
	}
	final := cc
	final.CollapseInPlace = true
	final.RewriteSingle = true
	return db.eng.Compact(bottom, retain, final)
}

// NewIterator returns an iterator over the whole keyspace at the latest
// committed sequence.
func (db *DB) NewIterator() (Iterator, error) {
	return db.NewRangeIterator(IterOptions{})
}

// NewRangeIterator returns an iterator over the entries opts selects at the
// latest committed sequence.
func (db *DB) NewRangeIterator(opts IterOptions) (Iterator, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.closed {
		return nil, ErrClosed
	}
	seq := db.snaps.acquireCurrent(&db.readSeq)
	return db.newIterator(seq, opts, false), nil
}

// NewReverseIterator returns a descending (newest-key-first) iterator over the
// whole keyspace at the latest committed sequence. It is the efficient way to
// read the latest N keys of a prefix: open over the range and read N entries,
// rather than scanning the whole prefix forward.
func (db *DB) NewReverseIterator() (Iterator, error) {
	return db.NewReverseRangeIterator(IterOptions{})
}

// NewReverseRangeIterator returns a descending iterator over the entries opts
// selects at the latest committed sequence: the same entries a forward range
// iterator yields, in reverse order.
func (db *DB) NewReverseRangeIterator(opts IterOptions) (Iterator, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.closed {
		return nil, ErrClosed
	}
	seq := db.snaps.acquireCurrent(&db.readSeq)
	return db.newIterator(seq, opts, true), nil
}
