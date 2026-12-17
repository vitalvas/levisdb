# document

`go.vitalvas.com/levisdb/extensions/document` stores Go structs as JSON
documents in an open `*levisdb.DB` and queries them with MongoDB-style
conditions and secondary indexes. A `Collection[T]` holds documents of one
struct type. Struct tags say which fields are the primary key, which are
indexed, and which must be unique. Every query reads one levisdb snapshot.

## Usage

```go
type Post struct {
	ID       string            `doc:"id,primary"`
	Category string            `doc:"category,index"`
	Slug     string            `doc:"slug,unique"`
	Tags     []string          `doc:"tags,index"`
	Views    int               `doc:"views,index"`
	Meta     map[string]string `doc:"meta,index"`
	Created  time.Time         `doc:"created,index"`
	Body     string
}

db, err := levisdb.Open(levisdb.DefaultOptions("./data"))
if err != nil {
	log.Fatal(err)
}
defer db.Close()

posts, err := document.NewCollection[Post](db, document.Options{Namespace: "posts"})
if err != nil {
	log.Fatal(err)
}

p := Post{Category: "news", Slug: "hello", Tags: []string{"go"}}
if err := posts.Put(&p); err != nil { // p.ID is now a UUID v7
	log.Fatal(err)
}

page, err := posts.Find(document.Query{
	Args:  map[string]any{"category": "news", "views": map[string]any{"$gte": 100}},
	Sort:  "-created",
	Limit: 20,
})
if err != nil {
	log.Fatal(err)
}
for _, post := range page.Docs {
	fmt.Println(post.ID, post.Slug)
}
// Pass page.Next as Query.After to read the next page.
```

## Tags

A field joins queries through a `doc:"name[,option]"` tag. The name is what
queries and sorts use. It must be unique in the struct, must not be empty, and
must not contain a `.`. The options are:

| Option | Meaning |
| --- | --- |
| `primary` | The document ID. Exactly one field has it, and it must be a string. |
| `index` | Keep a secondary index on the field. |
| `unique` | Keep an index in which each value belongs to at most one document. |
| (none) | The field can be filtered under `AllowScan` but has no index. |

Fields without a `doc` tag are still stored in the JSON document; they just
can't be queried. Tagged fields must be exported.

Values of these kinds are comparable, and so can be indexed and queried:
strings, signed and unsigned integers, floats, `bool` and `time.Time`. On top
of those scalars, a field can be:

- A slice of a scalar kind, such as `[]string`. Each element is a value of the
  field, and `index` adds one entry per distinct element. A `[]byte` is a blob,
  not a slice of numbers, and can't be queried.
- A map with string keys and a scalar value kind, such as `map[string]int`.
  Each entry is its own path `field.key`, and `index` adds one entry per map
  entry.

`unique` works only on scalar fields. A tag that breaks these rules fails
`NewCollection` with `ErrInvalidType`. A float `NaN` has no place in the order,
so `Put` rejects it with `ErrInvalidDocument`.

## Queries

`Query.Args` maps a field name to a condition, and every condition must hold. A
plain value means equality. A `map[string]any` holds operators:

| Operator | Matches values |
| --- | --- |
| `$gt`, `$gte` | Greater than, or greater than or equal to, the operand. |
| `$lt`, `$lte` | Less than, or less than or equal to, the operand. |
| `$in` | Equal to any element of the operand, which must be a slice. |

An operand must match the field's kind. Integers convert between sizes and
signedness when the value fits, and float fields also accept integers. A
string field takes any string kind, including named string types. Anything
else, such as an unknown field or operator, fails with `ErrInvalidQuery`.

A plain value on a slice field matches when any element equals it, so
`{"tags": "go"}` finds every document tagged `go`. An operator map must be
satisfied by a single element: `{"nums": {"$gt": 1, "$lt": 5}}` needs one
element between 1 and 5, as `$elemMatch` does in MongoDB.

A map entry is addressed as `field.key`. The name splits at the first `.`, so
keys may contain dots. A document without the key has no value at that path
and never matches a condition on it. A bare map field name isn't a valid query
name.

### Choosing an index

Each query reads one index and checks every condition on each document it
reads. The index comes from the first rule that applies:

1. The `Sort` field.
2. Equality on a unique field.
3. Equality on an indexed field.
4. `$in` on an indexed field.
5. A range on an indexed field.

Ties go to the field declared first in the struct. The primary key has no
secondary index; use `Get` to read one document by ID. When no condition is on
an indexed field, the query reads every document in ID order, but only when
`AllowScan` is set. Without it the query fails with `ErrNotIndexed`, so a full
scan is never an accident. Conditions on fields without an index need no flag
as long as another condition picks an index.

A slice index can list a document under several values. The document is still
returned once, at the first of its values the query reads.

### Sorting and paging

`Sort` names an indexed field, with a `-` prefix for descending order. That
field's index drives the query, and its conditions narrow the range read.
Documents with equal values come in ID order, reversed when descending. A slice
field can't be sorted
(`ErrInvalidQuery`), and a field without an index fails with `ErrNotIndexed`,
even with `AllowScan`. Without `Sort`, results come in the order of the chosen
index, or in ID order for a full scan.

`Limit` caps the number of documents. When it stops a query early and more
documents match, `Page.Next` holds an opaque cursor. Passing it back as
`Query.After`, with the same query, resumes right after the last document
returned. `Next` is empty on the last page. Because the cursor is a position in
the index rather than an offset, documents written behind it don't shift later
pages. A cursor from another query fails with `ErrInvalidQuery`.

### Reading

| Method | Returns |
| --- | --- |
| `Get(id)` | The document with that ID, or `ErrNotFound`. |
| `Find(q)` | A `Page` of matching documents. |
| `FindOne(q)` | The first match, or `ErrNotFound`. |
| `Count(q)` | The number of matches, at most `Limit` when it's set. |
| `Iter(q)` | An `iter.Seq2[T, error]` over the matches; an error arrives as the last pair. |

## Writes

`Put(&doc)` stores a document, replacing any document with the same ID, and
updates its index entries in one atomic batch. An empty ID gets a new UUID v7,
which `Put` clears again if it fails. `Delete(id)` removes a document and its
entries; deleting a missing ID does nothing.

A unique value belongs to one document. `Put` fails with `ErrDuplicate`, and
writes nothing, when another document holds one of its unique values. A
changed or deleted document frees its old values. Zero values count too, so two
documents with an empty unique string conflict.

`DeleteMany(q)` deletes the matching documents. `UpdateMany(q, fn)` calls `fn`
on each match and stores the result. Both hold the collection's write lock for
the whole call, read the matches from a snapshot taken under it, and write a
batch every 256 documents, so an update that moves a document further along the
index never visits it twice. `UpdateMany` stops when `fn` returns an error,
when `fn` changes the ID (`ErrInvalidDocument`), or at a duplicate unique
value. Both return how many documents they wrote, including those written
before the error.

A collection serializes its writes with one lock, since levisdb has no
transactions. Reads don't take it. Open one `Collection` per namespace in a
database: two would hold separate locks, so concurrent writes through them
could both take one unique value.

## Index changes

`NewCollection` compares the indexes the tags describe with the set stored in
the database. When a field gains or loses `index` or `unique`, or changes kind
or shape, the collection drops the old entries and builds the new ones from
the stored documents before it returns. A new unique index that finds two
documents with one value fails the open with `ErrDuplicate` and leaves no
partial entries behind. A later open rebuilds whatever is missing. An open with
unchanged tags reads nothing but the stored set.

## Sorted integer IDs

`IntID(n)` turns an `int64` into a 20-character ID whose byte order matches
numeric order, negative numbers included: `IntID(-1)` is
`"n9223372036854775807"`, `IntID(42)` is `"p0000000000000000042"`. Use it for
the primary key when documents should come back in numeric order from a full
scan. `ParseIntID` reverses it and rejects every other string with
`ErrInvalidID`.

## Options

| Option | Purpose |
| --- | --- |
| `Prefix` | Key prefix for the collection's keys; must not contain a NUL byte. |
| `Namespace` | The collection's name in the database; required, must not contain a NUL byte. |

Collections with different prefixes or namespaces never see each other's keys.

## Errors

The sentinel errors, all matchable with `errors.Is`:

| Error | Returned when |
| --- | --- |
| `ErrNotFound` | `Get` or `FindOne` finds no document. |
| `ErrDuplicate` | A write or a new unique index meets a value another document holds. |
| `ErrNotIndexed` | A query has no condition on an indexed field and no `AllowScan`, or sorts on a field without an index. |
| `ErrInvalidQuery` | A query names an unknown field or operator, has an operand of the wrong kind, a negative `Limit`, a bad cursor, or sorts on a slice. |
| `ErrInvalidType` | `T` is not a struct or its tags break the rules in [Tags](#tags). |
| `ErrInvalidDocument` | `Put` gets a nil document or one that can't be encoded, a stored document can't be decoded, or `UpdateMany` changes an ID. |
| `ErrInvalidID` | `ParseIntID` gets a string `IntID` did not produce. |
| `ErrInvalidOptions` | `Options` breaks the rules in [Options](#options). |

The collection wraps database errors such as `levisdb.ErrClosed` and passes
them through.
