// A memtable is an in-memory, sorted write buffer backed by a skiplist.
// Entries are keyed by internal key (user key + seq + kind) so a lookup returns
// the newest version of a user key, and tombstones shadow older values. When
// the tracked size crosses a threshold the memtable is flushed to an SSTable.

package levisdb

import (
	"bytes"
	"sync"
	"time"
)

// Memtable is a sorted in-memory buffer. A RWMutex guards the skiplist so many
// readers may run concurrently with a single writer.
//
// ponytail: RWMutex over the skiplist; swap for an atomic lock-free skiplist
// only if benchmarks show the lock is the write-path bottleneck.
type memtableT struct {
	mu    sync.RWMutex
	list  *skiplist
	size  int64
	count int // buffered entries (points plus range tombstones), for flush logging
	// rts holds range tombstones buffered by DeleteRange, in insertion order. They
	// are applied by the engine read path (a range tombstone can shadow a point key
	// in any source), persisted on flush, and carried through compaction.
	rts []rangeTombstone
}

// New returns an empty memtable. seed varies the skiplist RNG per memtable.
func newMemtable(seed int64) *memtableT {
	return &memtableT{list: newSkiplist(seed)}
}

// Size returns the approximate encoded size of buffered entries in bytes.
func (m *memtableT) Size() int64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.size
}

// Len returns the number of buffered entries (points plus range tombstones), for
// flush logging.
func (m *memtableT) Len() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.count
}

// Empty reports whether the memtable holds no entries and no range tombstones.
func (m *memtableT) empty() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.list.first() == nilNode && len(m.rts) == 0
}

// overlapsUserRange reports whether any buffered key's user portion falls within
// [minKey, maxKey] inclusive. Used by SST ingest to reject a file that overlaps
// unflushed writes. It seeks to the first internal key at or after minKey (using
// the highest possible trailer so any version of minKey qualifies) and checks its
// user key against maxKey.
func (m *memtableT) overlapsUserRange(minKey, maxKey []byte) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	seek := ikeyEncode(nil, minKey, maxIKeySeq, ikeyKindSetTTL)
	off := m.list.seek(seek)
	if off == nilNode {
		return false
	}
	return bytes.Compare(ikeyUserKey(m.list.key(off)), maxKey) <= 0
}

// Put buffers a set of key to value at seq.
func (m *memtableT) Put(seq uint64, key, value []byte) {
	m.add(seq, ikeyKindSet, key, value)
}

// putTTL buffers a set with an absolute Unix-second expiration.
func (m *memtableT) putTTL(seq uint64, key, value []byte, expiresAt int64) {
	m.add(seq, ikeyKindSetTTL, key, encodeExpiringValue(value, expiresAt))
}

// Delete buffers a tombstone for key at seq.
func (m *memtableT) del(seq uint64, key []byte) {
	m.add(seq, ikeyKindDelete, key, nil)
}

// delRange buffers a range tombstone deleting [start, end) at seq. start and end
// are copied so the caller may reuse its buffers.
func (m *memtableT) delRange(seq uint64, start, end []byte) {
	rt := rangeTombstone{
		start: append([]byte(nil), start...),
		end:   append([]byte(nil), end...),
		seq:   seq,
	}
	m.mu.Lock()
	m.rts = append(m.rts, rt)
	m.size += int64(len(rt.start) + len(rt.end))
	m.count++
	m.mu.Unlock()
}

// rangeTombstones returns a snapshot copy of the buffered range tombstones. The
// slice is owned by the caller; the tombstones' key bytes are immutable.
func (m *memtableT) rangeTombstones() []rangeTombstone {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if len(m.rts) == 0 {
		return nil
	}
	return append([]rangeTombstone(nil), m.rts...)
}

func (m *memtableT) add(seq uint64, kind ikeyKind, key, value []byte) {
	ik := ikeyEncode(nil, key, seq, kind)
	m.mu.Lock()
	m.list.insert(ik, value)
	m.size += int64(len(ik) + len(value))
	m.count++
	m.mu.Unlock()
}

// Get returns the value for key considering only versions at or below seq. The
// found bool reports whether any version was seen; deleted reports whether the
// newest such version is a tombstone (in which case value is nil).
func (m *memtableT) get(seq uint64, key []byte) (value []byte, found, deleted bool) {
	value, _, found, deleted, _ = m.getVersionAt(seq, key, time.Now().Unix())
	return value, found, deleted
}

func (m *memtableT) getVersionAt(seq uint64, key []byte, now int64) (value []byte, versionSeq uint64, found, deleted bool, expiresAt int64) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	// Stack buffer for the lookup key: it is only used to seek and never
	// retained, so it need not escape to the heap for typical key lengths.
	var buf [64]byte
	lookup := ikeyLookupKey(buf[:0], key, seq)
	n := m.list.seek(lookup)
	if n == nilNode {
		return nil, 0, false, false, 0
	}
	nkey := m.list.key(n)
	if !bytes.Equal(ikeyUserKey(nkey), key) {
		return nil, 0, false, false, 0
	}
	// n is the newest version with seq <= the lookup seq, since the skiplist is
	// ordered newest-first within a user key and LookupKey uses the query seq.
	nseq, kind := ikeySeqKind(nkey)
	if nseq > seq {
		// All versions of this key are newer than the snapshot seq.
		return nil, 0, false, false, 0
	}
	if kind == ikeyKindDelete {
		return nil, nseq, true, true, 0
	}
	if kind == ikeyKindSetTTL {
		value, exp, err := decodeExpiringValue(m.list.value(n))
		if err != nil || exp <= now {
			return nil, nseq, true, true, 0
		}
		return value, nseq, true, false, exp
	}
	return m.list.value(n), nseq, true, false, 0
}

// Iterator iterates internal entries in sorted order (user key ascending, seq
// descending). It exposes the raw internal key so the flush path can write
// every version and tombstone into the SSTable. It is intended for the flush
// path, which runs after the memtable is sealed and no longer written, so it
// does not lock.
type memtableIterator struct {
	list    *skiplist
	n       uint32 // current node offset; nilNode before start / at end
	started bool
}

// NewIterator returns an iterator over the memtable, positioned before the
// first entry. Call Next to advance to the first entry.
func (m *memtableT) newIterator() *memtableIterator {
	return &memtableIterator{list: m.list}
}

// Next advances to the next entry and reports whether one is available.
func (it *memtableIterator) Next() bool {
	if !it.started {
		it.started = true
		it.n = it.list.first()
	} else if it.n != nilNode {
		it.n = it.list.next(it.n, 0)
	}
	return it.n != nilNode
}

// InternalKey returns the current internal key.
func (it *memtableIterator) internalKey() []byte { return it.list.key(it.n) }

// Value returns the current value.
func (it *memtableIterator) Value() []byte { return it.list.value(it.n) }

func (it *memtableIterator) Error() error { return nil }

// memtableIterChunk is how many node offsets a forward snapshot iterator
// captures per lock acquisition.
const memtableIterChunk = 128

type memtableSnapshotIterator struct {
	m          *memtableT // source of the next chunk; nil once the walk is done
	arena      []byte     // arena backing array pinned at snapshot time
	boundary   uint32     // nodes at or past this offset were written after the snapshot
	start      []byte     // inclusive user-key bound for reverse walks
	end        []byte     // exclusive upper bound (internal key on reverse walks)
	resume     uint32     // first node not yet examined
	offs       []uint32   // captured node offsets, in ascending key order
	index      int
	descending bool // walk offs from the tail toward the head (descending internal-key order)
}

// newSnapshotIterator captures a stable view of a (possibly still mutable)
// memtable without copying key/value bytes. It pins the arena's backing array
// and the arena length (the boundary), then captures node offsets in chunks of
// memtableIterChunk, each under the read lock, while writers keep appending.
// This is safe because: node data bytes are immutable once written (a re-Put
// appends a new node, never overwrites); the arena only grows by append, so a
// growth reallocates into a NEW array and leaves the pinned one stable; nodes
// are never unlinked, so the resume node stays in the list; and a concurrent
// write's node (offset >= boundary) is skipped. Reading links lock-free would
// race with setNext, so links are followed only under the lock; the captured
// offsets are then read lock-free via the pinned arena.
//
// Only nodes whose user key is in [start, end) are captured, every version of
// each; a nil bound is unbounded. The walk seeks to start, stops at end, and
// captures a chunk at a time, so a scan that stops early costs what it reads,
// not its whole range. end is retained: the caller must not modify it while
// the iterator is in use.
func (m *memtableT) newSnapshotIterator(start, end []byte) *memtableSnapshotIterator {
	m.mu.RLock()
	defer m.mu.RUnlock()
	it := &memtableSnapshotIterator{
		m:        m,
		arena:    m.list.arena,
		boundary: uint32(len(m.list.arena)),
		end:      end,
		resume:   m.list.first(),
		index:    -1,
	}
	if start != nil {
		it.resume = m.list.seek(ikeyLookupKey(nil, start, maxIKeySeq))
	}
	it.fill()
	return it
}

// fill replaces offs with up to memtableIterChunk offsets from resume onward. The
// caller holds m.mu.
func (it *memtableSnapshotIterator) fill() {
	it.offs = it.offs[:0]
	list := it.m.list
	n := it.resume
	for ; n != nilNode && len(it.offs) < memtableIterChunk; n = list.next(n, 0) {
		if n >= it.boundary {
			continue // a node appended after the snapshot; exclude it
		}
		if it.end != nil && bytes.Compare(ikeyUserKey(list.key(n)), it.end) >= 0 {
			n = nilNode
			break
		}
		it.offs = append(it.offs, n)
	}
	it.resume = n
	if n == nilNode {
		it.m = nil
	}
}

// newReverseSnapshotIterator captures the same stable view as
// newSnapshotIterator but emits entries in descending internal-key order (user
// key descending, newest version of a user key last). Internal keys sort newest
// version first ascending, so a descending walk sees each user key's oldest
// version first; the reverse engine iterator relies on that ordering to resolve
// the newest visible version per key. The iterator retains start.
func (m *memtableT) newReverseSnapshotIterator(start, end []byte) *memtableSnapshotIterator {
	m.mu.RLock()
	defer m.mu.RUnlock()
	it := &memtableSnapshotIterator{
		m:          m,
		arena:      m.list.arena,
		boundary:   uint32(len(m.list.arena)),
		start:      start,
		descending: true,
	}
	if end != nil {
		it.end = ikeyLookupKey(nil, end, maxIKeySeq)
	}
	it.fillReverse()
	return it
}

// The skiplist links only forward. Seek to the last level-3 node below end
// and walk forward from there to collect a short run (about branching^3 nodes
// on average). Use its first internal key as the next exclusive end so even a
// run of versions spanning chunks is visited exactly once. Caller holds m.mu.
func (it *memtableSnapshotIterator) fillReverse() {
	list := it.m.list
	var prev [maxHeight]uint32
	stop := list.findGE(it.end, &prev)
	first := prev[3]
	if first == nilNode || first == list.head {
		first = list.first()
		it.m = nil
	} else {
		it.end = list.key(first)
	}
	it.offs = it.offs[:0]
	for n := first; n != stop; n = list.next(n, 0) {
		if bytes.Compare(ikeyUserKey(list.key(n)), it.start) < 0 {
			it.m = nil
			continue
		}
		if n < it.boundary {
			it.offs = append(it.offs, n)
		}
	}
	it.index = len(it.offs)
}

func (it *memtableSnapshotIterator) Next() bool {
	if it.descending {
		for it.index == 0 {
			if it.m == nil {
				return false
			}
			m := it.m
			m.mu.RLock()
			it.fillReverse()
			m.mu.RUnlock()
		}
		it.index--
		return true
	}
	it.index++
	for it.index >= len(it.offs) {
		if it.m == nil {
			return false
		}
		m := it.m
		m.mu.RLock()
		it.fill()
		m.mu.RUnlock()
		it.index = 0
	}
	return true
}

func (it *memtableSnapshotIterator) internalKey() []byte {
	return skiplistKeyAt(it.arena, it.offs[it.index])
}

func (it *memtableSnapshotIterator) Value() []byte {
	return skiplistValueAt(it.arena, it.offs[it.index])
}
func (it *memtableSnapshotIterator) Error() error { return nil }
