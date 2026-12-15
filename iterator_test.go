package levisdb

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"sort"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func openIterDB(t *testing.T) *DB {
	t.Helper()
	o := DefaultOptions(t.TempDir())
	o.MemtableSize = 512 // small, so some data still flushes to several tables
	// High tier ratio so those tables are not compacted away mid-test: iterators
	// then genuinely merge across several on-disk tables, and the test avoids the
	// compaction churn that dominated its runtime.
	o.TierRatio = 1000
	o.L0StopTables = -1 // keep read fixtures without backpressure
	o.FreshCodec = CodecNone
	o.BottomCodec = CodecNone
	o.NoSync = true // iterator tests exercise reads, not durability fsyncs
	db, err := Open(o)
	require.NoError(t, err)
	t.Cleanup(func() { db.Close() })
	return db
}

func drainDBIter(t *testing.T, it Iterator) (keys, vals []string) {
	t.Helper()
	for it.Next() {
		keys = append(keys, string(it.Key()))
		vals = append(vals, string(it.Value()))
	}
	require.NoError(t, it.Error())
	require.NoError(t, it.Close())
	return keys, vals
}

func TestDBIteratorSorted(t *testing.T) {
	t.Parallel()
	db := openIterDB(t)

	const n = 200
	want := make([]string, 0, n)
	for i := 0; i < n; i++ {
		k := fmt.Sprintf("key%03d", i)
		require.NoError(t, db.Put(PutOptions{Key: []byte(k), Value: []byte(fmt.Sprintf("v%d", i))}))
		want = append(want, k)
	}
	sort.Strings(want)

	it, err := db.NewIterator()
	require.NoError(t, err)
	keys, vals := drainDBIter(t, it)

	require.Equal(t, want, keys, "merged stream is globally ascending")
	for i, k := range keys {
		var idx int
		fmt.Sscanf(k, "key%03d", &idx)
		assert.Equal(t, fmt.Sprintf("v%d", idx), vals[i])
	}
}

func TestDBIteratorEmpty(t *testing.T) {
	t.Parallel()
	db := openIterDB(t)
	it, err := db.NewIterator()
	require.NoError(t, err)
	keys, _ := drainDBIter(t, it)
	assert.Empty(t, keys)
}

func TestDBIteratorReflectsDeletes(t *testing.T) {
	t.Parallel()
	db := openIterDB(t)
	for _, k := range []string{"a", "b", "c", "d"} {
		require.NoError(t, db.Put(PutOptions{Key: []byte(k), Value: []byte(k)}))
	}
	require.NoError(t, db.Delete([]byte("b")))

	it, err := db.NewIterator()
	require.NoError(t, err)
	keys, _ := drainDBIter(t, it)
	assert.Equal(t, []string{"a", "c", "d"}, keys, "deleted key absent from scan")
}

func TestDBIteratorExposesExpiresAt(t *testing.T) {
	t.Parallel()
	db := openIterDB(t)

	const future = 1 << 40 // far enough ahead to never expire during the test
	require.NoError(t, db.Put(PutOptions{Key: []byte("plain"), Value: []byte("v")}))
	require.NoError(t, db.Put(PutOptions{Key: []byte("ttl"), Value: []byte("v"), ExpiresAt: future}))

	it, err := db.NewIterator()
	require.NoError(t, err)
	t.Cleanup(func() { it.Close() })

	got := map[string]int64{}
	for it.Next() {
		got[string(it.Key())] = it.ExpiresAt()
	}
	require.NoError(t, it.Error())

	assert.Equal(t, int64(0), got["plain"], "a non-TTL entry reports 0")
	assert.Equal(t, int64(future), got["ttl"], "a TTL entry reports its exact stored deadline")
}

func TestDBRangeIteratorBoundsDistinguishNilAndEmpty(t *testing.T) {
	t.Parallel()
	db := openIterDB(t)
	for _, k := range []string{"a", "b", "c"} {
		require.NoError(t, db.Put(PutOptions{Key: []byte(k), Value: []byte(k)}))
	}

	// A non-nil empty end bound is an exclusive upper bound of "" and matches
	// nothing (no key sorts before the empty string). It must not be treated as
	// an unbounded (nil) end.
	it, err := db.NewRangeIterator(IterOptions{End: []byte{}})
	require.NoError(t, err)
	keys, _ := drainDBIter(t, it)
	assert.Empty(t, keys, "empty end bound yields an empty range, not the whole keyspace")

	// A nil end bound remains unbounded.
	it, err = db.NewRangeIterator(IterOptions{})
	require.NoError(t, err)
	keys, _ = drainDBIter(t, it)
	assert.Equal(t, []string{"a", "b", "c"}, keys, "nil end bound is unbounded")
}

func TestRangeIteratorPrefix(t *testing.T) {
	t.Parallel()
	db := openIterDB(t)
	for _, k := range []string{"a", "ab", "ab/1", "ab/2", "abc", "b", "\xff", "\xff\xff"} {
		require.NoError(t, db.Put(PutOptions{Key: []byte(k), Value: []byte(k)}))
	}
	snap, err := db.Snapshot()
	require.NoError(t, err)
	t.Cleanup(snap.Release)

	opens := []struct {
		name    string
		open    func(IterOptions) (Iterator, error)
		reverse bool
	}{
		{name: "db forward", open: db.NewRangeIterator},
		{name: "db reverse", open: db.NewReverseRangeIterator, reverse: true},
		{name: "snapshot forward", open: snap.NewRangeIterator},
		{name: "snapshot reverse", open: snap.NewReverseRangeIterator, reverse: true},
	}
	for _, tc := range []struct {
		name string
		opts IterOptions
		want []string
	}{
		{name: "prefix", opts: IterOptions{Prefix: []byte("ab")}, want: []string{"ab", "ab/1", "ab/2", "abc"}},
		{name: "start narrows prefix", opts: IterOptions{Start: []byte("ab/2"), Prefix: []byte("ab")}, want: []string{"ab/2", "abc"}},
		{name: "end narrows prefix", opts: IterOptions{End: []byte("ab/2"), Prefix: []byte("ab")}, want: []string{"ab", "ab/1"}},
		{name: "prefix narrows wide bounds", opts: IterOptions{Start: []byte("a"), End: []byte("z"), Prefix: []byte("ab/")}, want: []string{"ab/1", "ab/2"}},
		{name: "start past prefix", opts: IterOptions{Start: []byte("b"), Prefix: []byte("ab")}},
		{name: "end before prefix", opts: IterOptions{End: []byte("a"), Prefix: []byte("ab")}},
		{name: "all 0xff prefix is unbounded above", opts: IterOptions{Prefix: []byte("\xff")}, want: []string{"\xff", "\xff\xff"}},
		{name: "empty prefix is off", opts: IterOptions{Prefix: []byte{}}, want: []string{"a", "ab", "ab/1", "ab/2", "abc", "b", "\xff", "\xff\xff"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, o := range opens {
				it, err := o.open(tc.opts)
				require.NoError(t, err, o.name)
				keys, _ := drainDBIter(t, it)
				want := slices.Clone(tc.want)
				if o.reverse {
					slices.Reverse(want)
				}
				assert.Equal(t, want, keys, o.name)
			}
		})
	}
}

// drainListing drains it, writing a common prefix as "<key> (prefix)", and
// checks that a common prefix carries no value and no deadline.
func drainListing(t *testing.T, it Iterator) []string {
	t.Helper()
	var got []string
	for it.Next() {
		if it.IsPrefix() {
			assert.Nil(t, it.Value(), "prefix %q", it.Key())
			assert.Zero(t, it.ExpiresAt(), "prefix %q", it.Key())
			got = append(got, fmt.Sprintf("%s (prefix)", it.Key()))
			continue
		}
		got = append(got, string(it.Key()))
	}
	require.NoError(t, it.Error())
	require.NoError(t, it.Close())
	return got
}

func TestRangeIteratorDelimiter(t *testing.T) {
	t.Parallel()
	db := openIterDB(t)
	for _, k := range []string{"a/", "a/x", "a/b/", "a/b/1", "a/b/2", "a/c/9", "b", "c/2/3", "x::w", "x::y::z", "x::y::q"} {
		require.NoError(t, db.Put(PutOptions{Key: []byte(k), Value: []byte("v")}))
	}
	snap, err := db.Snapshot()
	require.NoError(t, err)
	t.Cleanup(snap.Release)

	opens := []struct {
		name    string
		open    func(IterOptions) (Iterator, error)
		reverse bool
	}{
		{name: "db forward", open: db.NewRangeIterator},
		{name: "db reverse", open: db.NewReverseRangeIterator, reverse: true},
		{name: "snapshot forward", open: snap.NewRangeIterator},
		{name: "snapshot reverse", open: snap.NewReverseRangeIterator, reverse: true},
	}
	for _, tc := range []struct {
		name string
		opts IterOptions
		want []string
	}{
		{
			name: "prefix and delimiter",
			opts: IterOptions{Prefix: []byte("a/"), Delimiter: []byte("/")},
			want: []string{"a/", "a/b/ (prefix)", "a/c/ (prefix)", "a/x"},
		},
		{
			name: "multi-byte delimiter",
			opts: IterOptions{Prefix: []byte("x::"), Delimiter: []byte("::")},
			want: []string{"x::w", "x::y:: (prefix)"},
		},
		{
			name: "delimiter without prefix",
			opts: IterOptions{End: []byte("x"), Delimiter: []byte("/")},
			want: []string{"a/ (prefix)", "b", "c/ (prefix)"},
		},
		{
			name: "start inside a subtree",
			opts: IterOptions{Start: []byte("a/b/2"), Prefix: []byte("a/"), Delimiter: []byte("/")},
			want: []string{"a/b/ (prefix)", "a/c/ (prefix)", "a/x"},
		},
		{
			name: "empty delimiter is off",
			opts: IterOptions{Prefix: []byte("a/c"), Delimiter: []byte{}},
			want: []string{"a/c/9"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, o := range opens {
				it, err := o.open(tc.opts)
				require.NoError(t, err, o.name)
				want := slices.Clone(tc.want)
				if o.reverse {
					slices.Reverse(want)
				}
				assert.Equal(t, want, drainListing(t, it), o.name)
			}
		})
	}
}

func TestRangeIteratorDelimiterSkipsSubtree(t *testing.T) {
	t.Parallel()
	db := openIterDB(t)
	for _, k := range []string{"a/b/1", "a/b/2", "a/c/1"} {
		require.NoError(t, db.Put(PutOptions{Key: []byte(k), Value: []byte("v")}))
	}
	opts := IterOptions{Prefix: []byte("a/"), Delimiter: []byte("/")}

	t.Run("returned key cannot redirect a skip", func(t *testing.T) {
		for _, open := range []func(IterOptions) (Iterator, error){db.NewRangeIterator, db.NewReverseRangeIterator} {
			it, err := open(opts)
			require.NoError(t, err)
			defer it.Close()
			require.True(t, it.Next())
			want := "a/c/"
			if string(it.Key()) == want {
				want = "a/b/"
			}
			copy(it.Key(), want)
			require.True(t, it.Next())
			require.Equal(t, want, string(it.Key()))
			require.False(t, it.Next())
			require.NoError(t, it.Error())
		}
	})

	t.Run("exhaustion is final", func(t *testing.T) {
		for _, open := range []func(IterOptions) (Iterator, error){db.NewRangeIterator, db.NewReverseRangeIterator} {
			it, err := open(opts)
			require.NoError(t, err)
			defer it.Close()
			require.True(t, it.Next())
			require.True(t, it.Next())
			require.False(t, it.Next())
			require.Zero(t, db.snaps.live())
			src := it.(*DBIterator).src
			require.False(t, it.Next())
			require.Same(t, src, it.(*DBIterator).src, "must not reopen without a pin")
			require.False(t, it.IsPrefix())
		}
	})

	t.Run("forward reopens past the subtree", func(t *testing.T) {
		it, err := db.NewRangeIterator(opts)
		require.NoError(t, err)
		defer it.Close()
		require.True(t, it.Next())
		require.Equal(t, "a/b/", string(it.Key()))
		require.True(t, it.Next())
		assert.Equal(t, []byte("a/b0"), it.(*DBIterator).src.(*engineIterator).start)
	})

	t.Run("reverse reopens below the subtree", func(t *testing.T) {
		it, err := db.NewReverseRangeIterator(opts)
		require.NoError(t, err)
		defer it.Close()
		require.True(t, it.Next())
		require.Equal(t, "a/c/", string(it.Key()))
		require.True(t, it.Next())
		assert.Equal(t, []byte("a/c/"), it.(*DBIterator).src.(*reverseEngineIterator).end)
	})

	t.Run("close with a pending skip", func(t *testing.T) {
		it, err := db.NewRangeIterator(opts)
		require.NoError(t, err)
		require.True(t, it.Next())
		require.NoError(t, it.Close())
		assert.False(t, it.Next())
	})

	t.Run("a failed close of the skipped iterator ends the scan", func(t *testing.T) {
		it, err := db.NewRangeIterator(opts)
		require.NoError(t, err)
		require.True(t, it.Next())
		dit := it.(*DBIterator)
		require.NoError(t, dit.src.Close())
		dit.src = failingCloseIter{}
		assert.False(t, it.Next())
		assert.ErrorIs(t, it.Error(), errFailingClose)
	})
}

func TestRangeIteratorDelimiterDBClose(t *testing.T) {
	t.Parallel()
	db := openIterDB(t)
	for _, key := range []string{"a/1", "b/2"} {
		require.NoError(t, db.Put(PutOptions{Key: []byte(key), Value: []byte("v")}))
	}
	require.NoError(t, db.eng.Flush())
	opts := IterOptions{Delimiter: []byte("/")}
	fwd, err := db.NewRangeIterator(opts)
	require.NoError(t, err)
	rev, err := db.NewReverseRangeIterator(opts)
	require.NoError(t, err)
	require.True(t, fwd.Next())
	require.True(t, rev.Next())
	require.NoError(t, db.Close())
	for _, it := range []Iterator{fwd, rev} {
		assert.False(t, it.Next())
		assert.ErrorIs(t, it.Error(), ErrClosed, "a missing table set must not look like EOF")
		assert.ErrorIs(t, it.Close(), ErrClosed)
	}
	assert.Zero(t, db.snaps.live())
}

func TestRangeIteratorDelimiterBinaryBounds(t *testing.T) {
	t.Parallel()
	db := openReverseIterDB(t)
	for _, key := range []string{"a\xff1", "a\xff2", "b", "c\xff1", "\xff", "\xff\xff"} {
		require.NoError(t, db.Put(PutOptions{Key: []byte(key), Value: []byte(key)}))
	}
	require.NoError(t, db.eng.Flush())
	require.NoError(t, db.DeleteRange([]byte("c"), []byte("d")))
	require.NoError(t, db.Put(PutOptions{Key: []byte("b\xff1"), Value: []byte("new")}))
	snap, err := db.Snapshot()
	require.NoError(t, err)
	defer snap.Release()
	require.NoError(t, db.Delete([]byte("b")))

	for _, tc := range []struct {
		start, end []byte
		want       []string
	}{
		{nil, nil, []string{"a\xff (prefix)", "b", "b\xff (prefix)", "\xff (prefix)"}},
		{[]byte("a\xff2"), []byte("b\xff2"), []string{"a\xff (prefix)", "b", "b\xff (prefix)"}},
		{[]byte("b"), []byte("b\xff"), []string{"b"}},
		{[]byte("c"), []byte("\xff"), nil},
	} {
		opts := IterOptions{Start: bytes.Clone(tc.start), End: bytes.Clone(tc.end), Delimiter: []byte{0xff}}
		fwd, err := snap.NewRangeIterator(opts)
		require.NoError(t, err)
		rev, err := snap.NewReverseRangeIterator(opts)
		require.NoError(t, err)
		clear(opts.Start)
		clear(opts.End)
		clear(opts.Delimiter)
		require.Equal(t, tc.want, drainListing(t, fwd))
		require.Equal(t, reverseOf(tc.want), drainListing(t, rev))
	}
}

func TestRangeIteratorDelimiterBlobValues(t *testing.T) {
	t.Parallel()
	db := openBlobDB(t)
	value := bytes.Repeat([]byte("v"), 256)
	for _, key := range []string{"dir/a", "dir/b", "leaf"} {
		require.NoError(t, db.Put(PutOptions{Key: []byte(key), Value: value, ExpiresAt: 1 << 40}))
	}
	require.NoError(t, db.eng.Flush())
	for _, open := range []func(IterOptions) (Iterator, error){db.NewRangeIterator, db.NewReverseRangeIterator} {
		it, err := open(IterOptions{Prefix: []byte("dir"), Delimiter: []byte("/")})
		require.NoError(t, err)
		require.Equal(t, []string{"dir/ (prefix)"}, drainListing(t, it))
		assert.Empty(t, db.eng.blobHandles, "a common prefix needs only the pointer's TTL")
	}
	it, err := db.NewRangeIterator(IterOptions{Delimiter: []byte("/")})
	require.NoError(t, err)
	defer it.Close()
	require.True(t, it.Next())
	require.True(t, it.IsPrefix())
	require.True(t, it.Next())
	assert.False(t, it.IsPrefix())
	assert.Equal(t, "leaf", string(it.Key()))
	assert.Equal(t, value, it.Value())
	assert.Equal(t, int64(1<<40), it.ExpiresAt())
}

func TestReverseListingStopsOnValueError(t *testing.T) {
	t.Parallel()
	db := openIterDB(t)
	require.NoError(t, db.Put(PutOptions{Key: []byte("a/1"), Value: []byte("ok")}))
	require.NoError(t, db.Put(PutOptions{Key: []byte("b/1"), Value: []byte("ok")}))
	db.eng.mem.add(db.LatestSeq(), ikeyKindSetTTL, []byte("c/1"), []byte("bad"))
	it, err := db.NewReverseRangeIterator(IterOptions{Delimiter: []byte("/")})
	require.NoError(t, err)
	defer it.Close()
	require.False(t, it.Next(), "must not emit another prefix after corrupt TTL metadata")
	require.ErrorContains(t, it.Error(), "truncated expiration metadata")
}

var errFailingClose = errors.New("close failed")

type failingCloseIter struct{}

func (failingCloseIter) Next() bool            { return false }
func (failingCloseIter) Key() []byte           { return nil }
func (failingCloseIter) Value() []byte         { return nil }
func (failingCloseIter) valueExpiresAt() int64 { return 0 }
func (failingCloseIter) Error() error          { return nil }
func (failingCloseIter) Close() error          { return errFailingClose }

func TestRangeIteratorDelimiterHidesEmptySubtrees(t *testing.T) {
	t.Parallel()
	db := openIterDB(t)
	expiry := time.Now().Truncate(time.Second).Add(2 * time.Second)
	for _, k := range []string{"a/b/1", "a/c/1", "a/c/2", "a/d/1", "a/e/1"} {
		po := PutOptions{Key: []byte(k), Value: []byte("v")}
		if k == "a/d/1" {
			po.ExpiresAt = expiry.Unix()
		}
		require.NoError(t, db.Put(po))
	}
	require.NoError(t, db.Delete([]byte("a/b/1")))
	require.NoError(t, db.DeleteRange([]byte("a/c/"), []byte("a/c0")))
	time.Sleep(time.Until(expiry) + 20*time.Millisecond)

	opts := IterOptions{Prefix: []byte("a/"), Delimiter: []byte("/")}
	it, err := db.NewRangeIterator(opts)
	require.NoError(t, err)
	assert.Equal(t, []string{"a/e/ (prefix)"}, drainListing(t, it))
	it, err = db.NewReverseRangeIterator(opts)
	require.NoError(t, err)
	assert.Equal(t, []string{"a/e/ (prefix)"}, drainListing(t, it))
}

func TestRangeIteratorDelimiterSnapshotAcrossSkips(t *testing.T) {
	t.Parallel()
	db := openIterDB(t)
	for _, k := range []string{"a/b/1", "a/c/1"} {
		require.NoError(t, db.Put(PutOptions{Key: []byte(k), Value: []byte("v")}))
	}
	opts := IterOptions{Prefix: []byte("a/"), Delimiter: []byte("/")}
	fwd, err := db.NewRangeIterator(opts)
	require.NoError(t, err)
	rev, err := db.NewReverseRangeIterator(opts)
	require.NoError(t, err)
	require.True(t, fwd.Next())
	require.True(t, rev.Next())

	// Written after both iterators opened, in subtrees each still has to reach,
	// then rewritten through a flush and a full compaction.
	for _, k := range []string{"a/a/1", "a/d/1"} {
		require.NoError(t, db.Put(PutOptions{Key: []byte(k), Value: []byte("v")}))
	}
	require.NoError(t, db.CompactRange(nil, nil))

	assert.Equal(t, []string{"a/c/ (prefix)"}, drainListing(t, fwd))
	assert.Equal(t, []string{"a/b/ (prefix)"}, drainListing(t, rev))
}

func BenchmarkRangeIteratorDelimiter(b *testing.B) {
	o := DefaultOptions(b.TempDir())
	o.NoSync = true
	db, err := Open(o)
	require.NoError(b, err)
	b.Cleanup(func() { db.Close() })
	for d := range 100 {
		for k := range 100 {
			require.NoError(b, db.Put(PutOptions{Key: []byte(fmt.Sprintf("dir%03d/%03d", d, k)), Value: []byte("v")}))
		}
	}
	opts := IterOptions{Delimiter: []byte("/")}
	b.ReportAllocs()
	for b.Loop() {
		it, err := db.NewRangeIterator(opts)
		require.NoError(b, err)
		n := 0
		for it.Next() {
			n++
		}
		require.NoError(b, it.Close())
		require.Equal(b, 100, n)
	}
}

func FuzzIterOptionsBounds(f *testing.F) {
	f.Add([]byte("ab"), []byte("ab/1"))
	f.Add([]byte("a\xff"), []byte("b"))
	f.Add([]byte("\xff\xff"), []byte("\xff\xff\x00"))
	f.Add([]byte{}, []byte("x"))
	f.Fuzz(func(t *testing.T, prefix, key []byte) {
		lo, hi := IterOptions{Prefix: prefix}.bounds()
		in := bytes.Compare(key, lo) >= 0 && (hi == nil || bytes.Compare(key, hi) < 0)
		assert.Equal(t, bytes.HasPrefix(key, prefix), in, "prefix %q key %q", prefix, key)
	})
}

// openReverseIterDB opens a DB whose data stays in the memtable (large memtable,
// no flush), so the public reverse plumbing is tested without depending on the
// descending table source wired in a later step.
func openReverseIterDB(t *testing.T) *DB {
	t.Helper()
	o := DefaultOptions(t.TempDir())
	o.MemtableSize = 1 << 30
	o.NoSync = true
	db, err := Open(o)
	require.NoError(t, err)
	t.Cleanup(func() { db.Close() })
	return db
}

func TestDBReverseIterator(t *testing.T) {
	t.Parallel()
	db := openReverseIterDB(t)
	for i := 0; i < 50; i++ {
		k := fmt.Sprintf("key%03d", i)
		require.NoError(t, db.Put(PutOptions{Key: []byte(k), Value: []byte(fmt.Sprintf("v%d", i))}))
	}

	t.Run("full descending scan", func(t *testing.T) {
		it, err := db.NewReverseIterator()
		require.NoError(t, err)
		keys, _ := drainDBIter(t, it)
		require.Len(t, keys, 50)
		assert.Equal(t, "key049", keys[0])
		assert.Equal(t, "key000", keys[49])
		for i := 1; i < len(keys); i++ {
			assert.Greater(t, keys[i-1], keys[i], "strictly descending")
		}
	})

	t.Run("latest N via reverse range", func(t *testing.T) {
		it, err := db.NewReverseRangeIterator(IterOptions{})
		require.NoError(t, err)
		defer it.Close()
		var latest []string
		for it.Next() && len(latest) < 5 {
			latest = append(latest, string(it.Key()))
		}
		require.NoError(t, it.Error())
		assert.Equal(t, []string{"key049", "key048", "key047", "key046", "key045"}, latest)
	})

	t.Run("reverse range is half-open descending", func(t *testing.T) {
		it, err := db.NewReverseRangeIterator(IterOptions{Start: []byte("key010"), End: []byte("key013")})
		require.NoError(t, err)
		keys, _ := drainDBIter(t, it)
		assert.Equal(t, []string{"key012", "key011", "key010"}, keys)
	})
}

func TestDBReverseIteratorLatestOfPrefix(t *testing.T) {
	t.Parallel()
	// The run/<zero-padded uint32> use case: the newest job has the largest id and
	// sorts last, so a reverse range over the prefix reads the latest jobs first.
	// openIterDB has a tiny memtable, so these 1000 rows span several on-disk tables.
	db := openIterDB(t)
	for i := 0; i < 1000; i++ {
		require.NoError(t, db.Put(PutOptions{Key: []byte(fmt.Sprintf("run/%010d", i)), Value: []byte(fmt.Sprintf("job%d", i))}))
	}

	it, err := db.NewReverseRangeIterator(IterOptions{Start: []byte("run/"), End: []byte("run/:")})
	require.NoError(t, err)
	defer it.Close()
	var keys, vals []string
	for it.Next() && len(keys) < 10 {
		keys = append(keys, string(it.Key()))
		vals = append(vals, string(it.Value()))
	}
	require.NoError(t, it.Error())

	want := make([]string, 10)
	wantVals := make([]string, 10)
	for n := 0; n < 10; n++ {
		id := 999 - n
		want[n] = fmt.Sprintf("run/%010d", id)
		wantVals[n] = fmt.Sprintf("job%d", id)
	}
	assert.Equal(t, want, keys, "the 10 newest jobs, highest id first")
	assert.Equal(t, wantVals, vals, "values resolved for the latest jobs")
}

func TestDBReverseIteratorClosedDB(t *testing.T) {
	t.Parallel()
	db := openReverseIterDB(t)
	require.NoError(t, db.Close())
	_, err := db.NewReverseIterator()
	assert.ErrorIs(t, err, ErrClosed)
}

func TestReverseIteratorOverBlobs(t *testing.T) {
	t.Parallel()
	db := openTestDB(t, func(o *Options) {
		o.ValueThreshold = 64
		o.BlobFileSize = 4 << 10
		o.MemtableSize = 1 << 30
		o.FreshCodec = CodecNone
		o.BottomCodec = CodecNone
	})

	big := func(k string) []byte { return []byte(fmt.Sprintf("%s-%s", k, string(bytes.Repeat([]byte("x"), 128)))) }
	keys := []string{"k1", "k2", "k3"}
	for _, k := range keys {
		require.NoError(t, db.Put(PutOptions{Key: []byte(k), Value: big(k)}))
	}
	// Flush so large values separate into blobs; the reverse iterator must resolve
	// each pointer through the blob file.
	require.NoError(t, db.eng.Flush())

	it, err := db.NewReverseIterator()
	require.NoError(t, err)
	var gotKeys []string
	var gotVals [][]byte
	for it.Next() {
		gotKeys = append(gotKeys, string(it.Key()))
		gotVals = append(gotVals, append([]byte(nil), it.Value()...))
	}
	require.NoError(t, it.Error())
	require.NoError(t, it.Close())
	assert.Equal(t, []string{"k3", "k2", "k1"}, gotKeys)
	assert.Equal(t, big("k3"), gotVals[0], "blob-backed value resolved in reverse scan")
	assert.Equal(t, big("k1"), gotVals[2])
}

func TestSnapshotReverseIterator(t *testing.T) {
	t.Parallel()
	db := openReverseIterDB(t)
	for i := 0; i < 10; i++ {
		require.NoError(t, db.Put(PutOptions{Key: []byte(fmt.Sprintf("k%d", i)), Value: []byte("v")}))
	}
	snap, err := db.Snapshot()
	require.NoError(t, err)
	defer snap.Release()

	require.NoError(t, db.Put(PutOptions{Key: []byte("k9zzz"), Value: []byte("late")}))

	it, err := snap.NewReverseIterator()
	require.NoError(t, err)
	keys, _ := drainDBIter(t, it)
	require.Len(t, keys, 10)
	assert.Equal(t, "k9", keys[0], "post-snapshot write not visible")
	assert.Equal(t, "k0", keys[9])
}
