package document

import (
	"bytes"
	"cmp"
	"math"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIntID(t *testing.T) {
	t.Parallel()

	t.Run("exact strings", func(t *testing.T) {
		assert.Equal(t, "n9223372036854775807", IntID(-1))
		assert.Equal(t, "p0000000000000000000", IntID(0))
		assert.Equal(t, "p0000000000000000042", IntID(42))
		assert.Equal(t, "n0000000000000000000", IntID(math.MinInt64))
		assert.Equal(t, "p9223372036854775807", IntID(math.MaxInt64))
	})

	t.Run("round trips", func(t *testing.T) {
		for _, n := range []int64{math.MinInt64, -1, 0, 1, math.MaxInt64} {
			got, err := ParseIntID(IntID(n))
			require.NoError(t, err)
			assert.Equal(t, n, got)
		}
	})

	t.Run("malformed", func(t *testing.T) {
		for _, id := range []string{
			"",
			"p",
			"p000000000000000004",
			"p00000000000000000042",
			"x0000000000000000042",
			"P0000000000000000042",
			"p000000000000000004a",
			"p+000000000000000042",
			"p9223372036854775808",
			"n9223372036854775808",
			"p9999999999999999999",
		} {
			_, err := ParseIntID(id)
			assert.ErrorIs(t, err, ErrInvalidID, id)
		}
	})
}

func enc(t *testing.T, k kind, v any) []byte {
	t.Helper()
	b, ok := appendValue(nil, k, reflect.ValueOf(v))
	require.True(t, ok)
	return b
}

func TestAppendValue(t *testing.T) {
	t.Parallel()

	t.Run("kinds", func(t *testing.T) {
		assert.Equal(t, kindString, kindOf(reflect.TypeFor[string]()))
		assert.Equal(t, kindInt, kindOf(reflect.TypeFor[int8]()))
		assert.Equal(t, kindUint, kindOf(reflect.TypeFor[uint]()))
		assert.Equal(t, kindFloat, kindOf(reflect.TypeFor[float32]()))
		assert.Equal(t, kindBool, kindOf(reflect.TypeFor[bool]()))
		assert.Equal(t, kindTime, kindOf(reflect.TypeFor[time.Time]()))
		assert.Equal(t, kindNone, kindOf(reflect.TypeFor[[]string]()))
		assert.Equal(t, kindNone, kindOf(reflect.TypeFor[struct{}]()))
		assert.Equal(t, kindNone, kindOf(reflect.TypeFor[uintptr]()))
		k, s := fieldKind(reflect.TypeFor[[]time.Time]())
		assert.Equal(t, kindTime, k)
		assert.Equal(t, shapeSlice, s)
		k, s = fieldKind(reflect.TypeFor[[]byte]())
		assert.Equal(t, kindNone, k)
		assert.Equal(t, shapeScalar, s)
		k, s = fieldKind(reflect.TypeFor[map[string]uint16]())
		assert.Equal(t, kindUint, k)
		assert.Equal(t, shapeMap, s)
		k, s = fieldKind(reflect.TypeFor[map[int]string]())
		assert.Equal(t, kindNone, k)
		assert.Equal(t, shapeScalar, s)
	})

	t.Run("strings escape NUL and stay ordered", func(t *testing.T) {
		assert.Equal(t, []byte{'a', 0, 0xff, 'b', 0, 1}, enc(t, kindString, "a\x00b"))
		assert.Negative(t, bytes.Compare(enc(t, kindString, "a"), enc(t, kindString, "a\x00")))
		assert.Negative(t, bytes.Compare(enc(t, kindString, "a\x00"), enc(t, kindString, "a\x01")))
	})

	t.Run("negative zero equals zero", func(t *testing.T) {
		assert.Equal(t, enc(t, kindFloat, 0.0), enc(t, kindFloat, math.Copysign(0, -1)))
	})

	t.Run("NaN and unqueryable kinds are rejected", func(t *testing.T) {
		_, ok := appendValue(nil, kindFloat, reflect.ValueOf(math.NaN()))
		assert.False(t, ok)
		_, ok = appendValue(nil, kindNone, reflect.ValueOf(1))
		assert.False(t, ok)
	})

	t.Run("bool", func(t *testing.T) {
		assert.Equal(t, []byte{0}, enc(t, kindBool, false))
		assert.Equal(t, []byte{1}, enc(t, kindBool, true))
	})
}

func TestValueLen(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		k kind
		v any
	}{
		{k: kindString, v: "a\x00\x01b\x00"},
		{k: kindString, v: ""},
		{k: kindInt, v: -1},
		{k: kindUint, v: uint(1)},
		{k: kindFloat, v: 1.5},
		{k: kindBool, v: true},
		{k: kindTime, v: time.Unix(1, 2)},
	} {
		e := enc(t, tc.k, tc.v)
		assert.Equal(t, len(e), valueLen(tc.k, append(e, "\x00\x01id"...)), "%v", tc.v)
		assert.Equal(t, len(e)-1, valueLen(tc.k, e[:len(e)-1]), "truncated %v", tc.v)
	}
}

func TestSucc(t *testing.T) {
	t.Parallel()
	assert.Equal(t, []byte("ab"), succ([]byte("aa")))
	assert.Equal(t, []byte("b"), succ([]byte("a\xff\xff")))
	assert.Nil(t, succ([]byte("\xff")))
	assert.Nil(t, succ(nil))
}

func TestQueryValue(t *testing.T) {
	t.Parallel()
	type name string
	at := time.Unix(10, 5)
	for _, tc := range []struct {
		k    kind
		in   any
		want any
	}{
		{k: kindString, in: name("x"), want: "x"},
		{k: kindInt, in: uint8(7), want: int64(7)},
		{k: kindInt, in: int16(-7), want: int64(-7)},
		{k: kindUint, in: 7, want: uint64(7)},
		{k: kindFloat, in: 2, want: 2.0},
		{k: kindFloat, in: uint(2), want: 2.0},
		{k: kindFloat, in: float32(0.5), want: 0.5},
		{k: kindBool, in: true, want: true},
		{k: kindTime, in: at, want: at},
	} {
		v, ok := queryValue(tc.k, tc.in)
		require.True(t, ok, "%v %v", tc.k, tc.in)
		assert.Equal(t, enc(t, tc.k, tc.want), enc(t, tc.k, v.Interface()), "%v %v", tc.k, tc.in)
	}
	for _, tc := range []struct {
		k  kind
		in any
	}{
		{k: kindString, in: 1},
		{k: kindString, in: nil},
		{k: kindInt, in: uint64(math.MaxUint64)},
		{k: kindInt, in: 1.0},
		{k: kindUint, in: -1},
		{k: kindFloat, in: math.NaN()},
		{k: kindFloat, in: "1"},
		{k: kindBool, in: 1},
		{k: kindTime, in: 1},
		{k: kindNone, in: 1},
	} {
		_, ok := queryValue(tc.k, tc.in)
		assert.False(t, ok, "%v %v", tc.k, tc.in)
	}
}

func FuzzAppendValueOrder(f *testing.F) {
	f.Add(int64(-1), int64(1), uint64(0), uint64(1), 0.5, -0.5, "a", "a\x00", true, int64(0), uint32(1))
	f.Add(int64(math.MinInt64), int64(math.MaxInt64), uint64(math.MaxUint64), uint64(0), math.Inf(-1), math.Inf(1), "", "\xff", false, int64(-1), uint32(999999999))
	f.Fuzz(func(t *testing.T, i1, i2 int64, u1, u2 uint64, f1, f2 float64, s1, s2 string, b bool, sec int64, nsec uint32) {
		if math.IsNaN(f1) || math.IsNaN(f2) {
			return
		}
		// A suffix must not change the order of distinct values: index keys
		// append the document ID after the value.
		order := func(k kind, a, b any) int {
			return bytes.Compare(append(enc(t, k, a), 0xff), append(enc(t, k, b), 0))
		}
		same := func(want int, k kind, a, b any) {
			if want != 0 {
				assert.Equal(t, want, order(k, a, b), "%v %v", a, b)
			}
		}
		same(cmp.Compare(i1, i2), kindInt, i1, i2)
		same(cmp.Compare(u1, u2), kindUint, u1, u2)
		same(cmp.Compare(f1, f2), kindFloat, f1, f2)
		same(strings.Compare(s1, s2), kindString, s1, s2)
		t1, t2 := time.Unix(sec, int64(nsec%1e9)), time.Unix(i1, int64(nsec%7))
		same(t1.Compare(t2), kindTime, t1, t2)
		same(cmp.Compare(boolInt(b), boolInt(!b)), kindBool, b, !b)
	})
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

func BenchmarkIntID(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		if _, err := ParseIntID(IntID(-123456789)); err != nil {
			b.Fatal(err)
		}
	}
}

func FuzzIntID(f *testing.F) {
	f.Add(int64(0), int64(-1))
	f.Add(int64(math.MinInt64), int64(math.MaxInt64))
	f.Add(int64(9), int64(10))
	f.Fuzz(func(t *testing.T, a, b int64) {
		assert.Equal(t, cmp.Compare(a, b), strings.Compare(IntID(a), IntID(b)))
		got, err := ParseIntID(IntID(a))
		require.NoError(t, err)
		assert.Equal(t, a, got)
	})
}

func FuzzParseIntID(f *testing.F) {
	f.Add("p0000000000000000042")
	f.Add("n9223372036854775807")
	f.Add("p9223372036854775808")
	f.Fuzz(func(t *testing.T, id string) {
		n, err := ParseIntID(id)
		if err != nil {
			assert.ErrorIs(t, err, ErrInvalidID)
			return
		}
		assert.Equal(t, id, IntID(n), "only the canonical form parses")
	})
}
