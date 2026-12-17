package document

import (
	"bytes"
	"cmp"
	"encoding/base64"
	"fmt"
	"iter"
	"reflect"
	"slices"
	"strings"

	"go.vitalvas.com/levisdb"
)

// Query selects documents. Each Args entry maps a tag name to a value the field
// must equal, or to a map of operators ($gt, $gte, $lt, $lte, $in); all
// conditions must hold. A query without a condition on an indexed field reads
// every document in ID order and needs AllowScan.
type Query struct {
	Args map[string]any
	// Sort orders the result by an indexed field, descending with a "-" prefix.
	Sort string
	// Limit caps the number of documents returned; zero is no limit.
	Limit int
	// After resumes the query after the cursor of an earlier Page.Next.
	After     string
	AllowScan bool
}

// Page is one result of Find. Next is the cursor of the following page, empty
// when no more documents match.
type Page[T any] struct {
	Docs []T
	Next string
}

type op uint8

const (
	opEq op = iota
	opIn
	opGt
	opGte
	opLt
	opLte
)

var operators = map[string]op{
	"$gt":  opGt,
	"$gte": opGte,
	"$lt":  opLt,
	"$lte": opLte,
	"$in":  opIn,
}

// cond is one parsed condition on a field.
type cond struct {
	f    *field
	op   op
	vals [][]byte // the encoded operand; for $in the distinct operands in order
}

// rank orders conditions for driving a scan: unique equality, equality, $in,
// then any range.
func (cd *cond) rank() int {
	switch {
	case cd.op == opEq && cd.f.unique():
		return 0
	case cd.op == opEq:
		return 1
	case cd.op == opIn:
		return 2
	}
	return 3
}

// holds reports whether the encoded field value v satisfies the condition.
func (cd *cond) holds(v []byte) bool {
	switch cd.op {
	case opIn:
		_, found := slices.BinarySearchFunc(cd.vals, v, bytes.Compare)
		return found
	case opGt:
		return bytes.Compare(v, cd.vals[0]) > 0
	case opGte:
		return bytes.Compare(v, cd.vals[0]) >= 0
	case opLt:
		return bytes.Compare(v, cd.vals[0]) < 0
	case opLte:
		return bytes.Compare(v, cd.vals[0]) <= 0
	}
	return bytes.Equal(v, cd.vals[0])
}

// plan is a parsed query: its conditions and the key ranges to read, each a
// [Start, End) pair, in scan order.
type plan struct {
	conds   []cond
	driver  *field // the index read; nil reads documents by ID
	ranges  []levisdb.IterOptions
	full    []levisdb.IterOptions // ranges before the cursor narrowed them
	reverse bool
}

func (c *Collection[T]) plan(q Query) (*plan, error) {
	if q.Limit < 0 {
		return nil, fmt.Errorf("%w: negative Limit", ErrInvalidQuery)
	}
	p := &plan{}
	if err := c.parseArgs(p, q.Args); err != nil {
		return nil, err
	}
	var sort *field
	if q.Sort != "" {
		name, desc := strings.CutPrefix(q.Sort, "-")
		var err error
		if sort, err = c.lookup(name); err != nil {
			return nil, err
		}
		switch {
		case sort.multi():
			return nil, fmt.Errorf("%w: sort field %q is a slice", ErrInvalidQuery, name)
		case sort.prefix == nil:
			return nil, fmt.Errorf("%w: sort field %q has no index", ErrNotIndexed, name)
		}
		p.reverse = desc
	}
	p.pickDriver(sort)
	if p.driver == nil {
		if !q.AllowScan {
			return nil, fmt.Errorf("%w: no condition on an indexed field", ErrNotIndexed)
		}
		p.ranges = []levisdb.IterOptions{{Start: c.docPrefix, End: succ(c.docPrefix)}}
	}
	if p.reverse {
		slices.Reverse(p.ranges)
	}
	p.full = slices.Clone(p.ranges)
	if q.After != "" {
		if err := p.resume(q.After); err != nil {
			return nil, err
		}
	}
	return p, nil
}

// resume drops the part of the ranges up to and including the cursor key.
func (p *plan) resume(after string) error {
	cur, err := base64.RawURLEncoding.DecodeString(after)
	if err != nil {
		return fmt.Errorf("%w: cursor: %w", ErrInvalidQuery, err)
	}
	for i, r := range p.ranges {
		if bytes.Compare(cur, r.Start) < 0 || bytes.Compare(cur, r.End) >= 0 {
			continue
		}
		p.ranges = p.ranges[i:]
		if p.reverse {
			p.ranges[0].End = cur
		} else {
			p.ranges[0].Start = slices.Concat(cur, []byte{0})
		}
		return nil
	}
	return fmt.Errorf("%w: cursor outside the query", ErrInvalidQuery)
}

// lookup resolves a query name: a tagged field, or name.key for the entry key
// of a map field.
func (c *Collection[T]) lookup(name string) (*field, error) {
	base, key, isPath := strings.Cut(name, ".")
	i, ok := c.byName[base]
	if !ok {
		return nil, fmt.Errorf("%w: unknown field %q", ErrInvalidQuery, name)
	}
	f := &c.fields[i]
	switch {
	case isPath && f.shape == shapeMap:
		return c.path(f, key), nil
	case isPath:
		return nil, fmt.Errorf("%w: field %q is not a map", ErrInvalidQuery, base)
	case f.shape == shapeMap:
		return nil, fmt.Errorf("%w: map field %q needs a key: %s.<key>", ErrInvalidQuery, name, name)
	}
	return f, nil
}

// parseArgs adds the conditions of args to p.
func (c *Collection[T]) parseArgs(p *plan, args map[string]any) error {
	for name, arg := range args {
		f, err := c.lookup(name)
		if err != nil {
			return err
		}
		m, isOps := arg.(map[string]any)
		if !isOps {
			cd, err := f.cond(opEq, arg)
			if err != nil {
				return err
			}
			p.conds = append(p.conds, cd)
			continue
		}
		if len(m) == 0 {
			return fmt.Errorf("%w: no operators for field %q", ErrInvalidQuery, name)
		}
		for key, operand := range m {
			o, ok := operators[key]
			if !ok {
				return fmt.Errorf("%w: unknown operator %q", ErrInvalidQuery, key)
			}
			cd, err := f.cond(o, operand)
			if err != nil {
				return err
			}
			p.conds = append(p.conds, cd)
		}
	}
	return nil
}

// cond parses one condition with operator o on f.
func (f *field) cond(o op, operand any) (cond, error) {
	if f.kind == kindNone {
		return cond{}, fmt.Errorf("%w: field %q cannot be queried", ErrInvalidQuery, f.name)
	}
	if o != opIn {
		val, err := f.encode(operand)
		return cond{
			f:    f,
			op:   o,
			vals: [][]byte{val},
		}, err
	}
	v := reflect.ValueOf(operand)
	if !v.IsValid() || (v.Kind() != reflect.Slice && v.Kind() != reflect.Array) {
		return cond{}, fmt.Errorf("%w: $in on field %q needs a slice", ErrInvalidQuery, f.name)
	}
	vals := make([][]byte, 0, v.Len())
	for i := range v.Len() {
		val, err := f.encode(v.Index(i).Interface())
		if err != nil {
			return cond{}, err
		}
		vals = append(vals, val)
	}
	slices.SortFunc(vals, bytes.Compare)
	return cond{
		f:    f,
		op:   opIn,
		vals: slices.CompactFunc(vals, bytes.Equal),
	}, nil
}

// encode converts a query operand to the encoding of f's values.
func (f *field) encode(operand any) ([]byte, error) {
	v, ok := queryValue(f.kind, operand)
	if ok {
		switch f.kind {
		case kindInt:
			ok = !f.typ.OverflowInt(v.Int())
		case kindUint:
			ok = !f.typ.OverflowUint(v.Uint())
		case kindFloat:
			ok = !f.typ.OverflowFloat(v.Float())
			v = v.Convert(f.typ)
		}
	}
	if !ok {
		return nil, fmt.Errorf("%w: operand of type %T does not match field %q", ErrInvalidQuery, operand, f.name)
	}
	val, ok := appendValue(nil, f.kind, v)
	if !ok {
		return nil, fmt.Errorf("%w: value %v cannot be compared on field %q", ErrInvalidQuery, operand, f.name)
	}
	return val, nil
}

// pickDriver chooses the index to read and sets the key ranges in ascending
// order. A sort field drives; otherwise equality wins over $in over a range,
// and the first declared field over later ones.
func (p *plan) pickDriver(sort *field) {
	var best *cond
	for i := range p.conds {
		cd := &p.conds[i]
		if cd.f.prefix == nil || (sort != nil && cd.f.name != sort.name) {
			continue
		}
		if best == nil || cmp.Or(
			cmp.Compare(cd.rank(), best.rank()),
			cmp.Compare(cd.f.num, best.f.num),
			strings.Compare(cd.f.name, best.f.name), // paths of one map
		) < 0 {
			best = cd
		}
	}
	if best == nil {
		if sort != nil {
			p.driver = sort
			p.ranges = []levisdb.IterOptions{{Start: sort.prefix, End: succ(sort.prefix)}}
		}
		return
	}
	p.driver = best.f
	if best.op == opEq || best.op == opIn {
		for _, v := range best.vals {
			k := slices.Concat(best.f.prefix, v)
			p.ranges = append(p.ranges, levisdb.IterOptions{Start: k, End: succ(k)})
		}
		return
	}
	// Narrow the field's index by every range condition on the field.
	r := levisdb.IterOptions{Start: best.f.prefix, End: succ(best.f.prefix)}
	for _, cd := range p.conds {
		if cd.f != best.f {
			continue
		}
		k := slices.Concat(cd.f.prefix, cd.vals[0])
		switch cd.op {
		case opGt, opGte:
			if cd.op == opGt {
				k = succ(k)
			}
			if bytes.Compare(k, r.Start) > 0 {
				r.Start = k
			}
		case opLt, opLte:
			if cd.op == opLte {
				k = succ(k)
			}
			if bytes.Compare(k, r.End) < 0 {
				r.End = k
			}
		}
	}
	p.ranges = []levisdb.IterOptions{r}
}

// match reports whether doc satisfies every condition. The conditions of one
// field are adjacent and must all hold for one value of the field.
func (p *plan) match(doc reflect.Value) bool {
	for i := 0; i < len(p.conds); {
		j := i + 1
		for j < len(p.conds) && p.conds[j].f == p.conds[i].f {
			j++
		}
		if !anyHolds(doc, p.conds[i:j]) {
			return false
		}
		i = j
	}
	return true
}

// anyHolds reports whether one value of the field of conds satisfies them all.
func anyHolds(doc reflect.Value, conds []cond) bool {
	f := conds[0].f
	var buf []byte
	for v := range f.values(doc) {
		var ok bool
		if buf, ok = appendValue(buf[:0], f.kind, v); ok && allHold(conds, buf) {
			return true
		}
	}
	return false
}

func allHold(conds []cond, v []byte) bool {
	for i := range conds {
		if !conds[i].holds(v) {
			return false
		}
	}
	return true
}

// firstKey reports whether key is the first key of doc, in scan order, that
// lies in the plan's ranges and whose value satisfies the driver's conditions,
// so a multikey document is emitted once. Multikey fields cannot be sorted, so
// their scans are ascending.
func (p *plan) firstKey(doc reflect.Value, key []byte, id string) bool {
	f := p.driver
	var conds []cond
	for _, cd := range p.conds {
		if cd.f == f {
			conds = append(conds, cd)
		}
	}
	var first []byte
	for v := range f.values(doc) {
		k, ok := appendValue(slices.Clip(f.prefix), f.kind, v)
		if !ok || !allHold(conds, k[len(f.prefix):]) {
			continue
		}
		k = append(k, id...)
		if p.inRanges(k) && (first == nil || bytes.Compare(k, first) < 0) {
			first = k
		}
	}
	return bytes.Equal(first, key)
}

// inRanges reports whether k lies in the ranges the plan had before a cursor
// narrowed them.
func (p *plan) inRanges(k []byte) bool {
	return slices.ContainsFunc(p.full, func(r levisdb.IterOptions) bool {
		return bytes.Compare(k, r.Start) >= 0 && bytes.Compare(k, r.End) < 0
	})
}

// scan calls fn with each document matching q and the key that produced it, in
// the order of the driving index, read from one snapshot, until fn returns
// false. The key is valid only during the call.
func (c *Collection[T]) scan(q Query, fn func(key []byte, doc *T) bool) error {
	p, err := c.plan(q)
	if err != nil {
		return err
	}
	snap, err := c.db.Snapshot()
	if err != nil {
		return fmt.Errorf("document: snapshot: %w", err)
	}
	defer snap.Release()
	for _, r := range p.ranges {
		more, err := c.scanRange(snap, p, r, fn)
		if err != nil || !more {
			return err
		}
	}
	return nil
}

// scanRange scans one key range and reports whether fn wants more documents.
func (c *Collection[T]) scanRange(snap *levisdb.Snapshot, p *plan, r levisdb.IterOptions, fn func(key []byte, doc *T) bool) (more bool, err error) {
	newIter := snap.NewRangeIterator
	if p.reverse {
		newIter = snap.NewReverseRangeIterator
	}
	it, err := newIter(r)
	if err != nil {
		return false, fmt.Errorf("document: scan: %w", err)
	}
	defer func() {
		if cerr := it.Close(); cerr != nil && err == nil {
			more, err = false, fmt.Errorf("document: close scan: %w", cerr)
		}
	}()
	for it.Next() {
		var doc T
		var id string
		ok := true
		switch {
		case p.driver == nil:
			id = string(it.Key()[len(c.docPrefix):])
			doc, err = c.decode(id, it.Value())
		case p.driver.unique():
			id = string(it.Value()) // a claim holds the owning ID
			doc, ok, err = c.load(snap, id)
		default:
			rest := it.Key()[len(p.driver.prefix):]
			id = string(rest[valueLen(p.driver.kind, rest):])
			doc, ok, err = c.load(snap, id)
		}
		if err != nil {
			return false, err
		}
		rv := reflect.ValueOf(&doc).Elem()
		if !ok || !p.match(rv) || (p.driver != nil && p.driver.multi() && !p.firstKey(rv, it.Key(), id)) {
			continue
		}
		if !fn(it.Key(), &doc) {
			return false, nil
		}
	}
	if err := it.Error(); err != nil {
		return false, fmt.Errorf("document: scan: %w", err)
	}
	return true, nil
}

// Find returns the documents matching q, read from one snapshot. When Limit
// stops it early and another document matches, Page.Next resumes after the last
// returned document.
func (c *Collection[T]) Find(q Query) (Page[T], error) {
	var page Page[T]
	var last []byte
	err := c.scan(q, func(key []byte, doc *T) bool {
		if len(page.Docs) == q.Limit && q.Limit > 0 {
			page.Next = base64.RawURLEncoding.EncodeToString(last)
			return false
		}
		page.Docs = append(page.Docs, *doc)
		last = append(last[:0], key...)
		return true
	})
	if err != nil {
		return Page[T]{}, err
	}
	return page, nil
}

// FindOne returns the first document matching q, or ErrNotFound.
func (c *Collection[T]) FindOne(q Query) (T, error) {
	var first T
	found := false
	err := c.scan(q, func(_ []byte, doc *T) bool {
		first, found = *doc, true
		return false
	})
	if err == nil && !found {
		err = fmt.Errorf("%w: no document matches", ErrNotFound)
	}
	return first, err
}

// Count returns the number of documents matching q, at most Limit when it is
// positive.
func (c *Collection[T]) Count(q Query) (int, error) {
	n := 0
	err := c.scan(q, func([]byte, *T) bool {
		n++
		return n != q.Limit
	})
	if err != nil {
		return 0, err
	}
	return n, nil
}

// Iter yields the documents matching q, read from one snapshot, at most Limit
// when it is positive. An error ends the sequence as its last pair.
func (c *Collection[T]) Iter(q Query) iter.Seq2[T, error] {
	return func(yield func(T, error) bool) {
		n := 0
		stopped := false
		err := c.scan(q, func(_ []byte, doc *T) bool {
			n++
			stopped = !yield(*doc, nil)
			return !stopped && n != q.Limit
		})
		if err != nil && !stopped {
			var zero T
			yield(zero, err)
		}
	}
}
