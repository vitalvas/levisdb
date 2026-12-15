package levisdb

import (
	"bytes"
	"time"
)

// IterOptions selects the entries a range iterator yields. The zero value is the
// whole keyspace.
type IterOptions struct {
	Start  []byte // inclusive; nil is unbounded
	End    []byte // exclusive; nil is unbounded, non-nil empty matches nothing
	Prefix []byte // only keys with this prefix, within Start and End
	// Delimiter rolls keys up into common prefixes, as S3 listing does: a key
	// whose remainder after Prefix contains Delimiter is reported once as the
	// common prefix through the first Delimiter, and the rest of that subtree is
	// skipped unread. Empty is off.
	Delimiter []byte
}

// bounds narrows Start and End to the keys with Prefix. Disjoint bounds give
// lo >= hi, which the engine iterators treat as empty.
func (o IterOptions) bounds() (lo, hi []byte) {
	lo = o.Start
	hi = o.End
	if len(o.Prefix) == 0 {
		return lo, hi
	}
	if bytes.Compare(o.Prefix, lo) > 0 {
		lo = o.Prefix
	}
	if s := succ(o.Prefix); s != nil && (hi == nil || bytes.Compare(s, hi) < 0) {
		hi = s
	}
	return lo, hi
}

// succ returns the smallest key above every key with prefix p, or nil when no
// such key exists (p is empty or all 0xff).
func succ(p []byte) []byte {
	for i := len(p) - 1; i >= 0; i-- {
		if p[i] != 0xff {
			s := bytes.Clone(p[:i+1])
			s[i]++
			return s
		}
	}
	return nil
}

// DBIterator is the Iterator returned by NewIterator, NewRangeIterator, and the
// snapshot iterators. Obtain one through those methods rather than constructing it
// directly. It wraps the engine iterator to manage the snapshot pin and iterator-
// time lifecycle and to hand out stable key/value copies. TTL is evaluated at
// iterator creation, so a long scan is internally consistent even if a value's
// deadline passes while it runs.
// engineIter is the method surface shared by the forward engineIterator and the
// reverseEngineIterator, so DBIterator wraps either direction without
// duplicating the pin/lifecycle management.
type engineIter interface {
	Next() bool
	Key() []byte
	Value() []byte
	valueExpiresAt() int64
	Error() error
	Close() error
}

type DBIterator struct {
	src         engineIter
	eng         *engineT
	reverse     bool
	lo          []byte
	hi          []byte
	prefixLen   int
	delimiter   []byte
	isPrefix    bool
	curK        []byte
	curV        []byte
	curExpiry   int64
	err         error
	snaps       *snapshots
	seq         uint64
	readTime    int64
	pinReleased bool
}

// newIterator returns an iterator over the entries opts selects at seq. The
// caller has acquired the snapshot pin on seq.
func (db *DB) newIterator(seq uint64, opts IterOptions, reverse bool) *DBIterator {
	readTime := time.Now().Unix()
	db.snaps.acquireIteratorTime(readTime)
	lo, hi := opts.bounds()
	it := &DBIterator{
		eng:       db.eng,
		reverse:   reverse,
		lo:        bytes.Clone(lo),
		hi:        bytes.Clone(hi),
		prefixLen: len(opts.Prefix),
		delimiter: bytes.Clone(opts.Delimiter),
		snaps:     db.snaps,
		seq:       seq,
		readTime:  readTime,
	}
	it.open(it.lo, it.hi)
	return it
}

// open starts an engine iterator over [start, end) in the iterator's direction.
// Every engine iterator of one DBIterator reads at the same seq and readTime,
// whose pins the DBIterator holds, so all of them see the same data.
func (it *DBIterator) open(start, end []byte) {
	if it.reverse {
		it.src = it.eng.newReverseRangeIteratorAt(it.seq, start, end, it.readTime)
		return
	}
	it.src = it.eng.newRangeIteratorAt(it.seq, start, end, it.readTime)
}

// Next advances to the next key or common prefix and reports whether one exists.
func (it *DBIterator) Next() bool {
	if it.err != nil || (it.isPrefix && !it.skipSubtree()) {
		it.releasePin()
		return false
	}
	if !it.src.Next() {
		if err := it.src.Error(); err != nil {
			it.err = err
		}
		it.releasePin()
		return false
	}
	k := it.src.Key()
	if n := it.commonPrefixLen(k); n > 0 {
		it.isPrefix = true
		it.curK = append(it.curK[:0], k[:n]...)
		it.curV = nil
		it.curExpiry = 0
		return true
	}
	it.isPrefix = false
	it.curK = append(it.curK[:0], k...)
	it.curV = append(it.curV[:0], it.src.Value()...)
	it.curExpiry = it.src.valueExpiresAt()
	return true
}

// commonPrefixLen returns the length of the common prefix k rolls up into, or 0
// when k is reported as itself. Every key in the bounds starts with Prefix.
func (it *DBIterator) commonPrefixLen(k []byte) int {
	if len(it.delimiter) == 0 {
		return 0
	}
	i := bytes.Index(k[it.prefixLen:], it.delimiter)
	if i < 0 {
		return 0
	}
	return it.prefixLen + i + len(it.delimiter)
}

// skipSubtree replaces the engine iterator with one that starts past the subtree
// of the common prefix in curK, so none of its keys is read. Every key of the
// subtree lies in [curK, succ(curK)). It reports false when no key can follow.
func (it *DBIterator) skipSubtree() bool {
	if err := it.src.Close(); err != nil {
		it.err = err
		return false
	}
	if it.reverse {
		// The memtable sources keep the bound, and curK is reused.
		it.open(it.lo, bytes.Clone(it.curK))
		return true
	}
	start := succ(it.curK)
	if start == nil {
		return false
	}
	it.open(start, it.hi)
	return true
}

func (it *DBIterator) Key() []byte      { return it.curK }
func (it *DBIterator) Value() []byte    { return it.curV }
func (it *DBIterator) ExpiresAt() int64 { return it.curExpiry }
func (it *DBIterator) IsPrefix() bool   { return it.isPrefix }
func (it *DBIterator) Error() error     { return it.err }
func (it *DBIterator) Close() error {
	if err := it.src.Close(); err != nil && it.err == nil {
		it.err = err
	}
	// A pending skip must not open a new engine iterator after Close.
	it.isPrefix = false
	it.releasePin()
	return it.err
}

func (it *DBIterator) releasePin() {
	if !it.pinReleased {
		it.pinReleased = true
		it.snaps.release(it.seq)
		it.snaps.releaseIteratorTime(it.readTime)
	}
}
