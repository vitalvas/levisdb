// Package document is a typed document store on levisdb. Documents are structs
// stored as JSON under a string primary key.
package document

import (
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"reflect"
	"slices"
	"strings"
	"sync"
	"unicode/utf8"
	"uuid"

	"go.vitalvas.com/levisdb"
)

var (
	ErrNotFound        = errors.New("document: not found")
	ErrDuplicate       = errors.New("document: duplicate unique value")
	ErrNotIndexed      = errors.New("document: no usable index")
	ErrInvalidQuery    = errors.New("document: invalid query")
	ErrInvalidType     = errors.New("document: invalid type")
	ErrInvalidDocument = errors.New("document: invalid document")
	ErrInvalidOptions  = errors.New("document: invalid options")
)

// Options places a collection in the database.
type Options struct {
	// Prefix is prepended to every key of the collection. It must not contain NUL.
	Prefix string
	// Namespace names the collection. It must be non-empty and must not contain NUL.
	Namespace string
}

// key is Prefix + NUL + family + "/" + Namespace. Neither part holds a NUL, so
// two collections never share a key.
func (o Options) key(family byte) []byte {
	return slices.Concat([]byte(o.Prefix), []byte{0, family, '/'}, []byte(o.Namespace))
}

// field describes one struct field carrying a doc tag.
type field struct {
	name   string // tag name used in queries
	num    int    // struct field index
	opt    string // tag option: "", "primary", "index" or "unique"
	kind   kind
	shape  shape
	typ    reflect.Type  // scalar or element type for operand conversion
	key    reflect.Value // set for a map path: the key of the entry it reads
	prefix []byte        // index entry or claim prefix, set for indexed fields
}

func (f *field) unique() bool { return f.opt == "unique" }
func (f *field) multi() bool  { return f.shape == shapeSlice }

// values yields the values of f in doc: each element of a slice, the entry of
// a map path if present, or the field itself.
func (f *field) values(doc reflect.Value) iter.Seq[reflect.Value] {
	return func(yield func(reflect.Value) bool) {
		v := doc.Field(f.num)
		switch {
		case f.key.IsValid():
			if e := v.MapIndex(f.key); e.IsValid() {
				yield(e)
			}
		case f.multi():
			for i := range v.Len() {
				if !yield(v.Index(i)) {
					return
				}
			}
		default:
			yield(v)
		}
	}
}

// Collection stores documents of type T. It is safe for concurrent use.
type Collection[T any] struct {
	db          *levisdb.DB
	fields      []field
	byName      map[string]int // tag name to index into fields
	primary     int            // index into fields
	docPrefix   []byte
	idxPrefix   []byte
	claimPrefix []byte
	metaKey     []byte // the stored index set

	mu sync.Mutex // serializes writes
}

// path returns the field for entry key of map field f, named f.name + "." + key.
func (c *Collection[T]) path(f *field, key string) *field {
	p := *f
	p.name = strings.Join([]string{f.name, key}, ".")
	p.key = reflect.ValueOf(key).Convert(reflect.TypeFor[T]().Field(f.num).Type.Key())
	if f.opt == "index" {
		p.prefix = appendString(slices.Clip(c.idxPrefix), p.name)
	}
	return &p
}

// indexed returns the indexed fields of doc, each entry of an indexed map as
// its own path.
func (c *Collection[T]) indexed(doc reflect.Value) []*field {
	var out []*field
	for i := range c.fields {
		f := &c.fields[i]
		switch {
		case f.shape == shapeMap && f.opt == "index":
			for _, k := range doc.Field(f.num).MapKeys() {
				out = append(out, c.path(f, k.String()))
			}
		case f.prefix != nil:
			out = append(out, f)
		}
	}
	return out
}

// NewCollection opens the collection opts names. T must be a struct with exactly
// one string field tagged `doc:"name,primary"`.
func NewCollection[T any](db *levisdb.DB, opts Options) (*Collection[T], error) {
	switch {
	case opts.Namespace == "":
		return nil, fmt.Errorf("%w: Namespace must not be empty", ErrInvalidOptions)
	case strings.IndexByte(opts.Namespace, 0) >= 0:
		return nil, fmt.Errorf("%w: Namespace must not contain NUL", ErrInvalidOptions)
	case strings.IndexByte(opts.Prefix, 0) >= 0:
		return nil, fmt.Errorf("%w: Prefix must not contain NUL", ErrInvalidOptions)
	}
	fields, primary, err := parseTags(reflect.TypeFor[T]())
	if err != nil {
		return nil, err
	}
	idx := append(opts.key('i'), 0)
	claims := append(opts.key('u'), 0)
	byName := make(map[string]int, len(fields))
	for i := range fields {
		f := &fields[i]
		byName[f.name] = i
		switch {
		case f.shape == shapeMap:
			// Each map entry is indexed under its own path.
		case f.opt == "index":
			f.prefix = appendString(slices.Clip(idx), f.name)
		case f.opt == "unique":
			f.prefix = appendString(slices.Clip(claims), f.name)
		}
	}
	c := &Collection[T]{
		db:          db,
		fields:      fields,
		byName:      byName,
		primary:     primary,
		docPrefix:   append(opts.key('d'), 0),
		idxPrefix:   idx,
		claimPrefix: claims,
		metaKey:     opts.key('m'),
	}
	if err := c.rebuild(); err != nil {
		return nil, err
	}
	return c, nil
}

// spec describes one index as stored in the index set; a change rebuilds it.
type spec struct {
	Name  string `json:"name"`
	Opt   string `json:"opt"`
	Kind  kind   `json:"kind"`
	Shape shape  `json:"shape"`
}

func (c *Collection[T]) specs() []spec {
	var out []spec
	for _, f := range c.fields {
		if f.opt == "index" || f.opt == "unique" {
			out = append(out, spec{
				Name:  f.name,
				Opt:   f.opt,
				Kind:  f.kind,
				Shape: f.shape,
			})
		}
	}
	return out
}

// specPrefix returns the key prefix of every entry of s: the encoded name, or
// the escaped "name." that starts every path of a map.
func (c *Collection[T]) specPrefix(s spec) []byte {
	switch {
	case s.Opt == "unique":
		return appendString(slices.Clip(c.claimPrefix), s.Name)
	case s.Shape == shapeMap:
		return append(appendStringPrefix(slices.Clip(c.idxPrefix), s.Name), '.')
	}
	return appendString(slices.Clip(c.idxPrefix), s.Name)
}

// rebuild brings the index entries in line with the tags. The stored index set
// only ever lists complete indexes: stale entries are dropped and the set
// narrowed before the backfill, and the full set is written after it.
func (c *Collection[T]) rebuild() error {
	var stored []spec
	res, err := c.db.Get(c.metaKey)
	switch {
	case errors.Is(err, levisdb.ErrNotFound):
	case err != nil:
		return fmt.Errorf("document: read index set: %w", err)
	default:
		if err := json.Unmarshal(res.Value, &stored); err != nil {
			return fmt.Errorf("document: decode index set: %w", err)
		}
	}
	current := c.specs()
	var kept, stale, added []spec
	for _, s := range stored {
		if slices.Contains(current, s) {
			kept = append(kept, s)
		} else {
			stale = append(stale, s)
		}
	}
	for _, s := range current {
		if !slices.Contains(stored, s) {
			added = append(added, s)
		}
	}
	if len(stale) == 0 && len(added) == 0 {
		return nil
	}
	if err := c.putSpecs(kept, slices.Concat(stale, added)); err != nil || len(added) == 0 {
		return err
	}
	if err := c.backfill(added); err != nil {
		return errors.Join(err, c.putSpecs(kept, added))
	}
	return c.putSpecs(current, nil)
}

// Commit deletions and metadata together so an interrupted rebuild cannot
// leave a dropped index listed as complete.
func (c *Collection[T]) putSpecs(specs, drop []spec) error {
	var b levisdb.Batch
	for _, s := range drop {
		p := c.specPrefix(s)
		b.DeleteRange(p, succ(p))
	}
	data, err := json.Marshal(specs)
	if err != nil {
		return fmt.Errorf("document: encode index set: %w", err)
	}
	b.Put(levisdb.PutOptions{Key: c.metaKey, Value: data})
	if err := c.db.Write(&b); err != nil {
		return fmt.Errorf("document: write index set: %w", err)
	}
	return nil
}

// backfill writes the entries of specs for every stored document, a batch per
// 256 documents, failing with ErrDuplicate when two documents claim one unique
// value.
func (c *Collection[T]) backfill(specs []spec) (err error) {
	build := make(map[string]bool, len(specs))
	for _, s := range specs {
		build[s.Name] = true
	}
	snap, err := c.db.Snapshot()
	if err != nil {
		return fmt.Errorf("document: snapshot: %w", err)
	}
	defer snap.Release()
	it, err := snap.NewRangeIterator(levisdb.IterOptions{Prefix: c.docPrefix})
	if err != nil {
		return fmt.Errorf("document: scan: %w", err)
	}
	defer func() {
		if cerr := it.Close(); cerr != nil && err == nil {
			err = fmt.Errorf("document: close scan: %w", cerr)
		}
	}()
	w := newWriter(c.db)
	for it.Next() {
		id := string(it.Key()[len(c.docPrefix):])
		doc, err := c.decode(id, it.Value())
		if err != nil {
			return err
		}
		keys, err := c.indexKeys(&doc, id)
		if err != nil {
			return err
		}
		for _, e := range keys {
			base, _, _ := strings.Cut(e.f.name, ".")
			switch {
			case !build[base]:
			case !e.f.unique():
				w.b.Put(levisdb.PutOptions{Key: e.key})
			default:
				o, err := w.owner(e.key)
				if err != nil {
					return err
				}
				if o != "" {
					return fmt.Errorf("%w: field %s value is owned by %q", ErrDuplicate, e.f.name, o)
				}
				w.b.Put(levisdb.PutOptions{Key: e.key, Value: []byte(id)})
				w.claims[string(e.key)] = id
			}
		}
		if w.staged++; w.staged == 256 {
			if err := w.flush(); err != nil {
				return err
			}
		}
	}
	if err := it.Error(); err != nil {
		return fmt.Errorf("document: scan: %w", err)
	}
	return w.flush()
}

// parseTags reads the doc tags of typ and returns the tagged fields in
// declaration order with the position of the primary among them.
func parseTags(typ reflect.Type) ([]field, int, error) {
	if typ.Kind() != reflect.Struct {
		return nil, 0, fmt.Errorf("%w: %s is not a struct", ErrInvalidType, typ)
	}
	var fields []field
	primary := -1
	seen := make(map[string]bool)
	for i := range typ.NumField() {
		sf := typ.Field(i)
		tag, ok := sf.Tag.Lookup("doc")
		if !ok {
			continue
		}
		name, opt, _ := strings.Cut(tag, ",")
		k, s := fieldKind(sf.Type)
		switch {
		case !sf.IsExported():
			return nil, 0, fmt.Errorf("%w: field %s is unexported", ErrInvalidType, sf.Name)
		case name == "" || strings.Contains(name, ".") || !utf8.ValidString(name):
			return nil, 0, fmt.Errorf("%w: field %s has invalid name %q", ErrInvalidType, sf.Name, name)
		case opt != "" && sf.Tag.Get("json") == "-":
			return nil, 0, fmt.Errorf("%w: key field %s is excluded from JSON", ErrInvalidType, sf.Name)
		case seen[name]:
			return nil, 0, fmt.Errorf("%w: duplicate name %q", ErrInvalidType, name)
		case opt != "" && opt != "primary" && opt != "index" && opt != "unique":
			return nil, 0, fmt.Errorf("%w: field %s has unknown option %q", ErrInvalidType, sf.Name, opt)
		case (opt == "index" || opt == "unique") && k == kindNone:
			return nil, 0, fmt.Errorf("%w: field %s of type %s is not indexable", ErrInvalidType, sf.Name, sf.Type)
		case opt == "unique" && s != shapeScalar:
			return nil, 0, fmt.Errorf("%w: field %s is a slice or map and cannot be unique", ErrInvalidType, sf.Name)
		}
		seen[name] = true
		if opt == "primary" {
			if primary >= 0 {
				return nil, 0, fmt.Errorf("%w: more than one primary field", ErrInvalidType)
			}
			if sf.Type.Kind() != reflect.String {
				return nil, 0, fmt.Errorf("%w: primary field %s is not a string", ErrInvalidType, sf.Name)
			}
			primary = len(fields)
		}
		typ := sf.Type
		if s != shapeScalar {
			typ = typ.Elem()
		}
		fields = append(fields, field{
			name:  name,
			num:   i,
			opt:   opt,
			kind:  k,
			shape: s,
			typ:   typ,
		})
	}
	if primary < 0 {
		return nil, 0, fmt.Errorf("%w: no primary field", ErrInvalidType)
	}
	return fields, primary, nil
}

func (c *Collection[T]) docKey(id string) []byte {
	return slices.Concat(c.docPrefix, []byte(id))
}

// reader is the read surface shared by levisdb.DB and levisdb.Snapshot.
type reader interface {
	Get(key []byte) (levisdb.GetResult, error)
}

// load reads the document with id from r and reports whether it exists.
func (c *Collection[T]) load(r reader, id string) (T, bool, error) {
	var doc T
	res, err := r.Get(c.docKey(id))
	if errors.Is(err, levisdb.ErrNotFound) {
		return doc, false, nil
	}
	if err != nil {
		return doc, false, fmt.Errorf("document: get %q: %w", id, err)
	}
	doc, err = c.decode(id, res.Value)
	return doc, err == nil, err
}

func (c *Collection[T]) decode(id string, data []byte) (T, error) {
	var doc T
	if err := json.Unmarshal(data, &doc); err != nil {
		var zero T
		return zero, fmt.Errorf("%w: decode %q: %w", ErrInvalidDocument, id, err)
	}
	if id == "" || c.idOf(&doc) != id {
		var zero T
		return zero, fmt.Errorf("%w: primary key does not match stored key %q", ErrInvalidDocument, id)
	}
	return doc, nil
}

// indexKeys returns the index entries of doc stored under id.
func (c *Collection[T]) indexKeys(doc *T, id string) ([]entry, error) {
	// JSON replaces invalid UTF-8, which would change the keys on the next read.
	if !utf8.ValidString(id) {
		return nil, fmt.Errorf("%w: invalid UTF-8 in primary key", ErrInvalidDocument)
	}
	rv := reflect.ValueOf(doc).Elem()
	var keys []entry
	seen := make(map[string]bool)
	for _, f := range c.indexed(rv) {
		for v := range f.values(rv) {
			if (f.key.IsValid() && !utf8.ValidString(f.key.String())) || (f.kind == kindString && !utf8.ValidString(v.String())) {
				return nil, fmt.Errorf("%w: invalid UTF-8 in field %q", ErrInvalidDocument, f.name)
			}
			k, ok := appendValue(slices.Clip(f.prefix), f.kind, v)
			if !ok {
				return nil, fmt.Errorf("%w: field %s is NaN", ErrInvalidDocument, f.name)
			}
			if !f.unique() {
				k = append(k, id...)
			}
			if !seen[string(k)] {
				seen[string(k)] = true
				keys = append(keys, entry{key: k, f: f})
			}
		}
	}
	return keys, nil
}

// entry is an index entry, or a unique claim whose value is the owning ID.
type entry struct {
	key []byte
	f   *field
}

// storedKeys returns the index entries of the stored version of id and whether
// that version exists. The caller holds c.mu.
func (c *Collection[T]) storedKeys(id string) ([]entry, bool, error) {
	old, ok, err := c.load(c.db, id)
	if !ok || err != nil {
		return nil, false, err
	}
	keys, err := c.indexKeys(&old, id)
	return keys, err == nil, err
}

func keySet(entries []entry) map[string]bool {
	set := make(map[string]bool, len(entries))
	for _, e := range entries {
		set[string(e.key)] = true
	}
	return set
}

// writer stages document writes into one batch. claims maps each unique claim
// the unwritten batch takes to its new owner, or to "" when it releases it,
// since the database does not show those changes yet.
type writer struct {
	db     *levisdb.DB
	b      levisdb.Batch
	claims map[string]string
	staged int // documents in b
}

func newWriter(db *levisdb.DB) *writer {
	return &writer{db: db, claims: make(map[string]string)}
}

// owner returns the ID owning claim key k, or "" when it is free.
func (w *writer) owner(k []byte) (string, error) {
	if o, ok := w.claims[string(k)]; ok {
		return o, nil
	}
	res, err := w.db.Get(k)
	if errors.Is(err, levisdb.ErrNotFound) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("document: read claim: %w", err)
	}
	return string(res.Value), nil
}

// flush writes the batch and starts an empty one, also when the write fails.
func (w *writer) flush() error {
	defer func() {
		w.b.Reset()
		clear(w.claims)
		w.staged = 0
	}()
	if w.b.Len() == 0 {
		return nil
	}
	if err := w.db.Write(&w.b); err != nil {
		return fmt.Errorf("document: write: %w", err)
	}
	return nil
}

func (c *Collection[T]) idOf(doc *T) string {
	return reflect.ValueOf(doc).Elem().Field(c.fields[c.primary].num).String()
}

// stage adds to w the writes that store doc under id over the version whose
// entries are old. Every claim is checked before anything is staged, so a
// failure leaves w unchanged.
func (c *Collection[T]) stage(w *writer, doc *T, id string, old []entry) error {
	data, err := json.Marshal(doc)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidDocument, err)
	}
	keys, err := c.indexKeys(doc, id)
	if err != nil {
		return err
	}
	oldSet, newSet := keySet(old), keySet(keys)
	for _, e := range keys {
		if !e.f.unique() || oldSet[string(e.key)] {
			continue
		}
		o, err := w.owner(e.key)
		if err != nil {
			return err
		}
		if o != "" && o != id {
			return fmt.Errorf("%w: field %s value is owned by %q", ErrDuplicate, e.f.name, o)
		}
	}
	for _, e := range keys {
		switch {
		case oldSet[string(e.key)]:
		case e.f.unique():
			w.b.Put(levisdb.PutOptions{Key: e.key, Value: []byte(id)})
			w.claims[string(e.key)] = id
		default:
			w.b.Put(levisdb.PutOptions{Key: e.key})
		}
	}
	for _, e := range old {
		if !newSet[string(e.key)] {
			c.release(w, e)
		}
	}
	w.b.Put(levisdb.PutOptions{Key: c.docKey(id), Value: data})
	w.staged++
	return nil
}

// unstage adds to w the deletion of document id whose entries are old.
func (c *Collection[T]) unstage(w *writer, id string, old []entry) {
	for _, e := range old {
		c.release(w, e)
	}
	w.b.Delete(c.docKey(id))
	w.staged++
}

func (c *Collection[T]) release(w *writer, e entry) {
	w.b.Delete(e.key)
	if e.f.unique() {
		w.claims[string(e.key)] = ""
	}
}

// Put stores doc, replacing any document with the same ID, and updates its
// index entries in the same batch. An empty ID is filled with a new UUID v7,
// which is cleared again if Put fails.
func (c *Collection[T]) Put(doc *T) (err error) {
	if doc == nil {
		return fmt.Errorf("%w: nil document", ErrInvalidDocument)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	idv := reflect.ValueOf(doc).Elem().Field(c.fields[c.primary].num)
	if idv.String() == "" {
		idv.SetString(uuid.NewV7().String())
		defer func() {
			if err != nil {
				idv.SetString("")
			}
		}()
	}
	id := idv.String()
	old, _, err := c.storedKeys(id)
	if err != nil {
		return err
	}
	w := newWriter(c.db)
	if err := c.stage(w, doc, id, old); err != nil {
		return err
	}
	return w.flush()
}

// Get returns the document with id, or ErrNotFound.
func (c *Collection[T]) Get(id string) (T, error) {
	doc, ok, err := c.load(c.db, id)
	if err == nil && !ok {
		err = fmt.Errorf("%w: %q", ErrNotFound, id)
	}
	return doc, err
}

// Delete removes the document with id and its index entries. Deleting a missing
// ID is a no-op.
func (c *Collection[T]) Delete(id string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	keys, ok, err := c.storedKeys(id)
	if !ok || err != nil {
		return err
	}
	w := newWriter(c.db)
	c.unstage(w, id, keys)
	return w.flush()
}

// DeleteMany deletes the documents matching q and returns how many it deleted.
func (c *Collection[T]) DeleteMany(q Query) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.writeMany(q, func(w *writer, id string, _ *T, old []entry) error {
		c.unstage(w, id, old)
		return nil
	})
}

// UpdateMany calls fn on each document matching q and stores the result. It
// stops at the first error of fn, at a changed ID (ErrInvalidDocument) or at a
// duplicate unique value, and returns how many documents it stored.
func (c *Collection[T]) UpdateMany(q Query, fn func(doc *T) error) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.writeMany(q, func(w *writer, id string, doc *T, old []entry) error {
		if err := fn(doc); err != nil {
			return err
		}
		if c.idOf(doc) != id {
			return fmt.Errorf("%w: update changed the id of %q", ErrInvalidDocument, id)
		}
		return c.stage(w, doc, id, old)
	})
}

// writeMany calls stage for each document matching q, read from a snapshot
// taken under the lock the caller holds, so a document is visited once even if
// its write moves it further along the scan. It writes a batch every 256
// documents and returns how many it wrote; documents staged before an error are
// still written.
func (c *Collection[T]) writeMany(q Query, stage func(w *writer, id string, doc *T, old []entry) error) (int, error) {
	w := newWriter(c.db)
	done := 0
	flush := func() error {
		n := w.staged
		if err := w.flush(); err != nil {
			return err
		}
		done += n
		return nil
	}
	var stop error
	err := c.scan(q, func(_ []byte, doc *T) bool {
		id := c.idOf(doc)
		old, err := c.indexKeys(doc, id)
		if err == nil {
			err = stage(w, id, doc, old)
		}
		if err == nil && w.staged == 256 {
			err = flush()
		}
		stop = err
		return err == nil && done+w.staged != q.Limit
	})
	err = errors.Join(err, stop, flush())
	return done, err
}
