package document

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"reflect"
	"slices"
	"strconv"
	"time"
)

var ErrInvalidID = errors.New("document: invalid id")

// kind is the encoding class of a queryable value.
type kind uint8

const (
	kindNone kind = iota
	kindString
	kindInt
	kindUint
	kindFloat
	kindBool
	kindTime
)

var timeType = reflect.TypeFor[time.Time]()

func kindOf(t reflect.Type) kind {
	switch t.Kind() {
	case reflect.String:
		return kindString
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return kindInt
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return kindUint
	case reflect.Float32, reflect.Float64:
		return kindFloat
	case reflect.Bool:
		return kindBool
	}
	if t == timeType {
		return kindTime
	}
	return kindNone
}

// shape is how a field holds its values.
type shape uint8

const (
	shapeScalar shape = iota
	shapeSlice        // every element is a value
	shapeMap          // each entry is the value of the path name.key
)

// fieldKind returns the kind and shape of a field's values. A []byte is a
// blob, not a slice of numbers.
func fieldKind(t reflect.Type) (kind, shape) {
	switch {
	case t.Kind() == reflect.Slice && t.Elem().Kind() != reflect.Uint8:
		return kindOf(t.Elem()), shapeSlice
	case t.Kind() == reflect.Map && t.Key().Kind() == reflect.String:
		return kindOf(t.Elem()), shapeMap
	}
	return kindOf(t), shapeScalar
}

// appendString appends s with each NUL escaped as NUL 0xff and a NUL 0x01
// terminator, so the encoding sorts as s does and no encoding prefixes another.
func appendString(dst []byte, s string) []byte {
	return append(appendStringPrefix(dst, s), 0, 1)
}

func appendStringPrefix(dst []byte, s string) []byte {
	for i := range len(s) {
		dst = append(dst, s[i])
		if s[i] == 0 {
			dst = append(dst, 0xff)
		}
	}
	return dst
}

// appendValue appends the order-preserving encoding of v, whose type has kind k.
// It reports false for NaN, which has no place in the order.
func appendValue(dst []byte, k kind, v reflect.Value) ([]byte, bool) {
	switch k {
	case kindString:
		return appendString(dst, v.String()), true
	case kindInt:
		return binary.BigEndian.AppendUint64(dst, uint64(v.Int())^(1<<63)), true
	case kindUint:
		return binary.BigEndian.AppendUint64(dst, v.Uint()), true
	case kindFloat:
		f := v.Float()
		if math.IsNaN(f) {
			return dst, false
		}
		bits := math.Float64bits(f + 0) // -0 + 0 is +0
		if bits>>63 == 1 {
			bits = ^bits
		} else {
			bits ^= 1 << 63
		}
		return binary.BigEndian.AppendUint64(dst, bits), true
	case kindBool:
		if v.Bool() {
			return append(dst, 1), true
		}
		return append(dst, 0), true
	case kindTime:
		t := v.Interface().(time.Time)
		dst = binary.BigEndian.AppendUint64(dst, uint64(t.Unix())^(1<<63))
		return binary.BigEndian.AppendUint32(dst, uint32(t.Nanosecond())), true
	}
	return dst, false
}

// valueLen returns the length of the value of kind k encoded at the start of b.
func valueLen(k kind, b []byte) int {
	n := 8
	switch k {
	case kindString:
		n = len(b)
		for i := 0; i+1 < len(b); i++ {
			if b[i] == 0 {
				if b[i+1] == 1 {
					return i + 2
				}
				i++ // skip the escape byte
			}
		}
	case kindBool:
		n = 1
	case kindTime:
		n = 12
	}
	return min(n, len(b))
}

// succ returns the smallest key above every key with prefix p, or nil when no
// such key exists.
func succ(p []byte) []byte {
	for i := len(p) - 1; i >= 0; i-- {
		if p[i] != 0xff {
			s := slices.Clone(p[:i+1])
			s[i]++
			return s
		}
	}
	return nil
}

// queryValue converts a query value for a field of kind k into a value
// appendValue accepts. Integers convert between sizes and signedness when the
// value fits; float fields also accept integers.
func queryValue(k kind, q any) (reflect.Value, bool) {
	v := reflect.ValueOf(q)
	switch {
	case !v.IsValid():
		return v, false
	case k == kindString && v.Kind() == reflect.String,
		k == kindBool && v.Kind() == reflect.Bool,
		k == kindTime && v.Type() == timeType,
		k == kindFloat && v.CanFloat() && !math.IsNaN(v.Float()):
		return v, true
	case k == kindInt && v.CanInt():
		return v, true
	case k == kindInt && v.CanUint() && v.Uint() <= math.MaxInt64:
		return reflect.ValueOf(int64(v.Uint())), true
	case k == kindUint && v.CanUint():
		return v, true
	case k == kindUint && v.CanInt() && v.Int() >= 0:
		return reflect.ValueOf(uint64(v.Int())), true
	case k == kindFloat && v.CanInt():
		return reflect.ValueOf(float64(v.Int())), true
	case k == kindFloat && v.CanUint():
		return reflect.ValueOf(float64(v.Uint())), true
	}
	return v, false
}

// IntID formats n as a 20-byte ID whose byte order matches numeric order:
// "n" + n+2^63 as 19 digits for negatives, "p" + n as 19 digits otherwise.
func IntID(n int64) string {
	if n < 0 {
		return fmt.Sprintf("n%019d", uint64(n)^(1<<63))
	}
	return fmt.Sprintf("p%019d", n)
}

// ParseIntID returns the number IntID formatted as id, or ErrInvalidID for any
// other string.
func ParseIntID(id string) (int64, error) {
	if len(id) != 20 || (id[0] != 'n' && id[0] != 'p') {
		return 0, fmt.Errorf("%w: %q", ErrInvalidID, id)
	}
	v, err := strconv.ParseUint(id[1:], 10, 64)
	if err != nil || v > math.MaxInt64 {
		return 0, fmt.Errorf("%w: %q", ErrInvalidID, id)
	}
	if id[0] == 'n' {
		return int64(v ^ (1 << 63)), nil
	}
	return int64(v), nil
}
