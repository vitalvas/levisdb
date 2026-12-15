package levisdb

import (
	"encoding/binary"
	"fmt"
	"sort"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func benchKey(i int) []byte {
	var k [8]byte
	binary.BigEndian.PutUint64(k[:], uint64(i))
	return k[:]
}

func TestMemtable(t *testing.T) {
	t.Parallel()
	t.Run("empty", func(t *testing.T) {
		m := newMemtable(1)
		assert.True(t, m.empty())
		assert.Equal(t, int64(0), m.Size())
		v, found, deleted := m.get(100, []byte("missing"))
		assert.Nil(t, v)
		assert.False(t, found)
		assert.False(t, deleted)
	})

	t.Run("put_and_get", func(t *testing.T) {
		m := newMemtable(2)
		m.Put(1, []byte("a"), []byte("va"))
		assert.False(t, m.empty())
		assert.Greater(t, m.Size(), int64(0))

		v, found, deleted := m.get(1, []byte("a"))
		assert.Equal(t, []byte("va"), v)
		assert.True(t, found)
		assert.False(t, deleted)
	})

	t.Run("versions_newest_wins", func(t *testing.T) {
		m := newMemtable(3)
		m.Put(1, []byte("k"), []byte("v1"))
		m.Put(5, []byte("k"), []byte("v5"))

		v, found, _ := m.get(10, []byte("k"))
		assert.True(t, found)
		assert.Equal(t, []byte("v5"), v)
	})

	t.Run("snapshot_seq", func(t *testing.T) {
		m := newMemtable(4)
		m.Put(1, []byte("k"), []byte("v1"))
		m.Put(5, []byte("k"), []byte("v5"))

		// At seq 3 only v1 is visible.
		v, found, _ := m.get(3, []byte("k"))
		assert.True(t, found)
		assert.Equal(t, []byte("v1"), v)

		// At seq 0 no version is visible.
		v, found, _ = m.get(0, []byte("k"))
		assert.Nil(t, v)
		assert.False(t, found)
	})

	t.Run("tombstone", func(t *testing.T) {
		m := newMemtable(5)
		m.Put(1, []byte("k"), []byte("v1"))
		m.del(5, []byte("k"))

		v, found, deleted := m.get(10, []byte("k"))
		assert.Nil(t, v)
		assert.True(t, found)
		assert.True(t, deleted)

		// Older snapshot still sees the value.
		v, found, deleted = m.get(3, []byte("k"))
		assert.Equal(t, []byte("v1"), v)
		assert.True(t, found)
		assert.False(t, deleted)
	})

	// note: the `nseq > seq` branch in get is unreachable via the public API.
	// seek returns the first node with internal key >= the lookup key, and
	// internal keys sort newest-seq-first; any node with nseq > seq sorts before
	// the lookup key (seq, kindSet) and is skipped, so a matching user key found
	// by seek always has nseq <= seq. The check is a defensive guard.
}

func TestMemtableIterator(t *testing.T) {
	t.Parallel()
	m := newMemtable(6)
	m.Put(1, []byte("b"), []byte("vb"))
	m.Put(1, []byte("a"), []byte("va"))
	m.Put(2, []byte("a"), []byte("va2"))
	m.del(1, []byte("c"))

	it := m.newIterator()
	var userKeys []string
	count := 0
	for it.Next() {
		require.NotNil(t, it.internalKey())
		userKeys = append(userKeys, string(ikeyUserKey(it.internalKey())))
		count++
	}
	assert.Equal(t, 4, count)
	// User keys ascending; within "a", seq descending (2 before 1).
	assert.Equal(t, []string{"a", "a", "b", "c"}, userKeys)

	// Value of first entry (a@2) is va2.
	it2 := m.newIterator()
	require.True(t, it2.Next())
	assert.Equal(t, []byte("va2"), it2.Value())
}

// TestMemtableSnapshotIteratorStable verifies the offset-snapshot iterator: a
// snapshot taken before later writes must (1) see exactly the keys present at
// creation and none added after (the boundary guard), and (2) keep reading valid
// bytes even after those writes grow and reallocate the arena (the pinned backing
// array). This is the safety contract that lets the scan run lock-free without
// copying every key/value.
func TestMemtableSnapshotIteratorStable(t *testing.T) {
	t.Parallel()
	m := newMemtable(4)
	const before = 200
	for i := 0; i < before; i++ {
		m.Put(uint64(i+1), []byte(fmt.Sprintf("key%05d", i)), []byte("v"))
	}

	// Take the snapshot, then write many more keys, forcing arena growth/realloc.
	it := m.newSnapshotIterator(nil, nil)
	for i := before; i < before+5000; i++ {
		m.Put(uint64(i+1), []byte(fmt.Sprintf("key%05d", i)), []byte("v"))
	}

	// The snapshot must yield exactly the `before` keys, in order, with intact
	// values read from the pinned (now-detached) arena.
	var keys []string
	for it.Next() {
		keys = append(keys, string(ikeyUserKey(it.internalKey())))
		assert.Equal(t, []byte("v"), it.Value(), "value bytes stay valid after arena realloc")
	}
	require.Len(t, keys, before, "snapshot excludes keys written after it was taken")
	for i := 0; i < before; i++ {
		assert.Equal(t, fmt.Sprintf("key%05d", i), keys[i])
	}
	require.NoError(t, it.Error())
}

func TestMemtableSnapshotIteratorRange(t *testing.T) {
	t.Parallel()
	m := newMemtable(5)
	seq := uint64(0)
	for i := 0; i < 10; i++ {
		seq++
		m.Put(seq, []byte(fmt.Sprintf("k%d", i)), []byte("old"))
		seq++
		m.del(seq, []byte(fmt.Sprintf("k%d", i)))
	}

	collect := func(it *memtableSnapshotIterator) []string {
		var got []string
		for it.Next() {
			seq, _ := ikeySeqKind(it.internalKey())
			got = append(got, fmt.Sprintf("%s@%d", ikeyUserKey(it.internalKey()), seq))
		}
		return got
	}

	for _, tc := range []struct {
		name       string
		start, end []byte
		want       []string
	}{
		{"bounded keeps every version", []byte("k3"), []byte("k5"), []string{"k3@8", "k3@7", "k4@10", "k4@9"}},
		{"start between keys", []byte("k35"), []byte("k5"), []string{"k4@10", "k4@9"}},
		{"nil start", nil, []byte("k1"), []string{"k0@2", "k0@1"}},
		{"nil end", []byte("k9"), nil, []string{"k9@20", "k9@19"}},
		{"empty range", []byte("k5"), []byte("k5"), nil},
		{"empty non-nil end matches nothing", nil, []byte{}, nil},
		{"past every key", []byte("z"), nil, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.want, collect(m.newSnapshotIterator(tc.start, tc.end)))

			reversed := collect(m.newReverseSnapshotIterator(tc.start, tc.end))
			for i, j := 0, len(reversed)-1; i < j; i, j = i+1, j-1 {
				reversed[i], reversed[j] = reversed[j], reversed[i]
			}
			assert.Equal(t, tc.want, reversed)
		})
	}

	assert.Len(t, collect(m.newSnapshotIterator(nil, nil)), 20)
}

// The forward iterator captures offsets a chunk at a time; writes landing
// inside the range between chunks must stay invisible to it.
func TestMemtableSnapshotIteratorChunks(t *testing.T) {
	t.Parallel()
	m := newMemtable(6)
	const n = 5 * memtableIterChunk
	for i := range n {
		m.Put(uint64(i+1), fmt.Appendf(nil, "key%05d", i), []byte("v"))
	}
	start := []byte("key00010")
	end := fmt.Appendf(nil, "key%05d", n-10)
	want := n - 20

	it := m.newSnapshotIterator(start, end)
	var got []string
	for it.Next() {
		got = append(got, string(ikeyUserKey(it.internalKey())))
		if len(got) == 1 {
			// Keys inside, before, and after the remaining range.
			for i := range n {
				m.Put(uint64(n+i+1), fmt.Appendf(nil, "key%05dx", i), []byte("new"))
			}
		}
		assert.Equal(t, []byte("v"), it.Value())
	}
	require.Len(t, got, want)
	for i, k := range got {
		assert.Equal(t, fmt.Sprintf("key%05d", i+10), k)
	}

	// Taken after the writes, the reverse snapshot sees them, but excludes
	// subsequent inserts even when they fall in a chunk yet to be read.
	reversed := m.newReverseSnapshotIterator(start, end)
	require.Less(t, len(reversed.offs), want, "a reverse seek must not gather the entire range")
	var back []string
	for reversed.Next() {
		back = append(back, string(ikeyUserKey(reversed.internalKey())))
		if len(back) == 1 {
			for i := range n {
				m.Put(uint64(2*n+i+1), fmt.Appendf(nil, "key%05dy", i), []byte("later"))
			}
		}
	}
	require.Len(t, back, 2*want)
	assert.True(t, sort.IsSorted(sort.Reverse(sort.StringSlice(back))))
	assert.Equal(t, fmt.Sprintf("key%05dx", n-11), back[0])
	assert.Equal(t, "key00010", back[len(back)-1])
}

func TestMemtableSnapshotIteratorConcurrentWrites(t *testing.T) {
	t.Parallel()
	m := newMemtable(7)
	const n = 4 * memtableIterChunk
	for i := range n {
		m.Put(uint64(i+1), fmt.Appendf(nil, "key%05d", i), []byte("v"))
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := range 20 * n {
			m.Put(uint64(n+i+1), fmt.Appendf(nil, "key%05dx%d", i%n, i), []byte("new"))
		}
	}()
	for range 20 {
		it := m.newSnapshotIterator(nil, nil)
		prev := ""
		for it.Next() {
			k := string(ikeyUserKey(it.internalKey()))
			assert.Greater(t, k, prev)
			prev = k
		}
		rev := m.newReverseSnapshotIterator(nil, nil)
		prev = "z"
		for rev.Next() {
			k := string(ikeyUserKey(rev.internalKey()))
			assert.Less(t, k, prev)
			prev = k
		}
	}
	<-done
}

func BenchmarkMemtableNarrowRangeIterator(b *testing.B) {
	m := newMemtable(1)
	val := make([]byte, 100)
	const n = 100000
	for i := 0; i < n; i++ {
		m.Put(uint64(i+1), benchKey(i), val)
	}
	start := benchKey(n / 2)
	end := benchKey(n/2 + 10)
	b.ReportAllocs()
	for b.Loop() {
		it := m.newSnapshotIterator(start, end)
		for it.Next() {
		}
	}
}

func BenchmarkMemtablePut(b *testing.B) {
	m := newMemtable(1)
	val := make([]byte, 100)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		m.Put(uint64(i+1), benchKey(i), val)
	}
}

func BenchmarkMemtableGet(b *testing.B) {
	m := newMemtable(1)
	val := make([]byte, 100)
	const n = 100000
	for i := 0; i < n; i++ {
		m.Put(uint64(i+1), benchKey(i), val)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		m.get(uint64(n+1), benchKey(i%n))
	}
}

func FuzzMemtableOps(f *testing.F) {
	f.Add([]byte{0x00, 0x09, 0x11, 0x1a})
	f.Add([]byte{})
	f.Add([]byte{0xff, 0xfe, 0xfd, 0x08, 0x10})
	f.Fuzz(func(t *testing.T, script []byte) {
		m := newMemtable(1)
		model := make(map[string][]byte) // nil value = deleted/absent
		var seq uint64
		const largeSeq = uint64(1) << 40

		for _, b := range script {
			key := []byte{b % 8}
			sk := string(key)
			switch (b >> 3) % 3 {
			case 0: // put
				seq++
				val := []byte{b}
				m.Put(seq, key, val)
				model[sk] = val
			case 1: // delete
				seq++
				m.del(seq, key)
				model[sk] = nil
			default: // get
			}

			v, found, deleted := m.get(largeSeq, key)
			want, seen := model[sk]
			switch {
			case !seen || want == nil:
				// Never written, or last op was a delete: absent or tombstoned.
				assert.Nil(t, v)
				if found {
					assert.True(t, deleted)
				}
			default:
				assert.True(t, found)
				assert.False(t, deleted)
				assert.Equal(t, want, v)
			}
		}
	})
}

func TestMemtableConcurrentReadersWhileWriting(t *testing.T) {
	t.Parallel()
	m := newMemtable(1)
	// Seed so readers have something to find while the writer grows the arena.
	const seed = 500
	for i := 0; i < seed; i++ {
		m.Put(uint64(i+1), []byte(fmt.Sprintf("key%05d", i)), []byte("v"))
	}

	var wg sync.WaitGroup
	// One writer keeps appending (growing the arena under the write lock).
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := seed; i < seed+3000; i++ {
			m.Put(uint64(i+1), []byte(fmt.Sprintf("key%05d", i)), []byte("v"))
		}
	}()
	// Many readers seek concurrently; the RWMutex serializes them against the
	// writer, so the arena is never read while it is being reallocated.
	for r := 0; r < 6; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < seed; i++ {
				v, found, _ := m.get(1<<30, []byte(fmt.Sprintf("key%05d", i)))
				if found {
					assert.Equal(t, []byte("v"), v)
				}
			}
		}()
	}
	wg.Wait()

	// Every seeded and written key is retrievable afterward.
	v, found, _ := m.get(1<<30, []byte(fmt.Sprintf("key%05d", seed+2999)))
	require.True(t, found)
	assert.Equal(t, []byte("v"), v)
}
