package document

import (
	"bytes"
	"fmt"
	"math"
	"reflect"
	"testing"
	"time"
	"uuid"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"go.vitalvas.com/levisdb"
)

type post struct {
	ID    string `doc:"id,primary"`
	Title string `doc:"title"`
	Body  string
}

func openTestDB(tb testing.TB) *levisdb.DB {
	tb.Helper()
	return openDir(tb, tb.TempDir(), false)
}

func openDir(tb testing.TB, dir string, readOnly bool) *levisdb.DB {
	tb.Helper()
	o := levisdb.DefaultOptions(dir)
	o.ReadOnly = readOnly
	o.NoSync = true
	o.FreshCodec = levisdb.CodecNone
	o.BottomCodec = levisdb.CodecNone
	db, err := levisdb.Open(o)
	require.NoError(tb, err)
	tb.Cleanup(func() { assert.NoError(tb, db.Close()) })
	return db
}

func newPosts(tb testing.TB, db *levisdb.DB) *Collection[post] {
	tb.Helper()
	c, err := NewCollection[post](db, Options{Prefix: "doc/", Namespace: "posts"})
	require.NoError(tb, err)
	return c
}

func TestNewCollectionOptions(t *testing.T) {
	t.Parallel()
	db := openTestDB(t)
	for _, opts := range []Options{
		{Namespace: ""},
		{Namespace: "a\x00b"},
		{Prefix: "p\x00", Namespace: "posts"},
	} {
		_, err := NewCollection[post](db, opts)
		assert.ErrorIs(t, err, ErrInvalidOptions, "%+v", opts)
	}
}

func TestNewCollectionTypes(t *testing.T) {
	t.Parallel()
	db := openTestDB(t)
	opts := Options{Namespace: "x"}
	check := func(t *testing.T, err error) {
		t.Helper()
		assert.ErrorIs(t, err, ErrInvalidType)
	}

	t.Run("not a struct", func(t *testing.T) {
		_, err := NewCollection[int](db, opts)
		check(t, err)
	})
	t.Run("no primary", func(t *testing.T) {
		_, err := NewCollection[struct {
			ID string `doc:"id"`
		}](db, opts)
		check(t, err)
	})
	t.Run("two primaries", func(t *testing.T) {
		_, err := NewCollection[struct {
			A string `doc:"a,primary"`
			B string `doc:"b,primary"`
		}](db, opts)
		check(t, err)
	})
	t.Run("non-string primary", func(t *testing.T) {
		_, err := NewCollection[struct {
			ID int `doc:"id,primary"`
		}](db, opts)
		check(t, err)
	})
	t.Run("primary excluded from JSON", func(t *testing.T) {
		_, err := NewCollection[struct {
			ID string `doc:"id,primary" json:"-"`
		}](db, opts)
		check(t, err)
	})
	t.Run("index excluded from JSON", func(t *testing.T) {
		_, err := NewCollection[struct {
			ID string `doc:"id,primary"`
			N  int    `doc:"n,index" json:"-"`
		}](db, opts)
		check(t, err)
	})
	t.Run("invalid UTF-8 in index name", func(t *testing.T) {
		_, err := NewCollection[struct {
			ID string `doc:"id,primary"`
			N  int    `doc:"\xff,index"`
		}](db, opts)
		check(t, err)
	})
	t.Run("unexported tagged field", func(t *testing.T) {
		_, err := NewCollection[struct {
			ID   string `doc:"id,primary"`
			name string `doc:"name"`
		}](db, opts)
		check(t, err)
	})
	t.Run("empty name", func(t *testing.T) {
		_, err := NewCollection[struct {
			ID string `doc:",primary"`
		}](db, opts)
		check(t, err)
	})
	t.Run("dotted name", func(t *testing.T) {
		_, err := NewCollection[struct {
			ID string `doc:"a.b,primary"`
		}](db, opts)
		check(t, err)
	})
	t.Run("duplicate name", func(t *testing.T) {
		_, err := NewCollection[struct {
			ID    string `doc:"id,primary"`
			Other string `doc:"id"`
		}](db, opts)
		check(t, err)
	})
	t.Run("index on a non-scalar", func(t *testing.T) {
		_, err := NewCollection[struct {
			ID    string   `doc:"id,primary"`
			Inner struct{} `doc:"inner,index"`
		}](db, opts)
		check(t, err)
	})
	t.Run("unknown option", func(t *testing.T) {
		_, err := NewCollection[struct {
			ID string `doc:"id,primary,extra"`
		}](db, opts)
		check(t, err)
	})
}

func TestCollectionCRUD(t *testing.T) {
	t.Parallel()
	db := openTestDB(t)
	posts := newPosts(t, db)

	t.Run("put fills an empty id with a uuid v7", func(t *testing.T) {
		p := post{Title: "hello"}
		require.NoError(t, posts.Put(&p))
		u, err := uuid.Parse(p.ID)
		require.NoError(t, err)
		assert.Equal(t, byte(7), u[6]>>4)
		got, err := posts.Get(p.ID)
		require.NoError(t, err)
		assert.Equal(t, p, got)
	})

	t.Run("put upserts by id", func(t *testing.T) {
		require.NoError(t, posts.Put(&post{ID: "a", Title: "one", Body: "x"}))
		require.NoError(t, posts.Put(&post{ID: "a", Title: "two"}))
		got, err := posts.Get("a")
		require.NoError(t, err)
		assert.Equal(t, post{ID: "a", Title: "two"}, got)
	})

	t.Run("delete removes", func(t *testing.T) {
		require.NoError(t, posts.Put(&post{ID: "gone"}))
		require.NoError(t, posts.Delete("gone"))
		_, err := posts.Get("gone")
		assert.ErrorIs(t, err, ErrNotFound)
		assert.NoError(t, posts.Delete("gone"), "deleting a missing id is a no-op")
	})

	t.Run("nil document", func(t *testing.T) {
		assert.ErrorIs(t, posts.Put(nil), ErrInvalidDocument)
	})

	t.Run("collections do not share documents", func(t *testing.T) {
		other, err := NewCollection[post](db, Options{Prefix: "doc2/", Namespace: "posts"})
		require.NoError(t, err)
		require.NoError(t, posts.Put(&post{ID: "shared"}))
		_, err = other.Get("shared")
		assert.ErrorIs(t, err, ErrNotFound)
	})

	t.Run("a closed database fails every call", func(t *testing.T) {
		closed := openTestDB(t)
		c := newPosts(t, closed)
		require.NoError(t, closed.Close())
		assert.ErrorIs(t, c.Put(&post{ID: "a"}), levisdb.ErrClosed)
		_, err := c.Get("a")
		assert.ErrorIs(t, err, levisdb.ErrClosed)
		assert.ErrorIs(t, c.Delete("a"), levisdb.ErrClosed)
	})

	t.Run("an undecodable document", func(t *testing.T) {
		require.NoError(t, db.Put(levisdb.PutOptions{Key: posts.docKey("bad"), Value: []byte("{")}))
		_, err := posts.Get("bad")
		assert.Error(t, err)
		assert.NotErrorIs(t, err, ErrNotFound)
	})

	t.Run("a stored ID cannot redirect a bulk delete", func(t *testing.T) {
		c := newPosts(t, openTestDB(t))
		require.NoError(t, c.db.Put(levisdb.PutOptions{Key: c.docKey(""), Value: []byte("{}")}))
		_, err := c.Get("")
		assert.ErrorIs(t, err, ErrInvalidDocument)
		require.NoError(t, c.db.Delete(c.docKey("")))
		require.NoError(t, c.Put(&post{ID: "b"}))
		for _, data := range []string{"null", `{"ID":"b"}`} {
			require.NoError(t, c.db.Put(levisdb.PutOptions{Key: c.docKey("a"), Value: []byte(data)}))
			n, err := c.DeleteMany(Query{AllowScan: true, Limit: 1})
			assert.ErrorIs(t, err, ErrInvalidDocument)
			assert.Zero(t, n)
			_, err = c.Get("b")
			require.NoError(t, err)
		}
	})

	t.Run("an unencodable document", func(t *testing.T) {
		c, err := NewCollection[struct {
			ID string `doc:"id,primary"`
			F  func()
		}](db, Options{Namespace: "funcs"})
		require.NoError(t, err)
		assert.Error(t, c.Put(&struct {
			ID string `doc:"id,primary"`
			F  func()
		}{ID: "a", F: func() {}}))
	})
}

// rawKeys returns every key under prefix.
func rawKeys(t *testing.T, db *levisdb.DB, prefix []byte) []string {
	t.Helper()
	it, err := db.NewRangeIterator(levisdb.IterOptions{Prefix: prefix})
	require.NoError(t, err)
	keys := []string{}
	for it.Next() {
		keys = append(keys, string(it.Key()))
	}
	require.NoError(t, it.Error())
	require.NoError(t, it.Close())
	return keys
}

func TestIndexMaintenance(t *testing.T) {
	t.Parallel()
	db := openTestDB(t)
	items := newItems(t, db)
	prefix := append(Options{Namespace: "items"}.key('i'), 0)
	entry := func(name string, kind kind, v any, id string) string {
		k := appendString(bytes.Clone(prefix), name)
		k, ok := appendValue(k, kind, reflect.ValueOf(v))
		require.True(t, ok)
		return string(append(k, id...))
	}
	at := time.Unix(100, 0)

	require.NoError(t, items.Put(&item{ID: "a", Cat: "x", N: 1, At: at}))
	assert.ElementsMatch(t, []string{
		entry("cat", kindString, "x", "a"),
		entry("n", kindInt, 1, "a"),
		entry("u", kindUint, uint8(0), "a"),
		entry("price", kindFloat, 0.0, "a"),
		entry("ok", kindBool, false, "a"),
		entry("at", kindTime, at, "a"),
	}, rawKeys(t, db, prefix))

	require.NoError(t, items.Put(&item{ID: "a", Cat: "y", N: 1, At: at}))
	keys := rawKeys(t, db, prefix)
	assert.Len(t, keys, 6)
	assert.Contains(t, keys, entry("cat", kindString, "y", "a"))
	assert.NotContains(t, keys, entry("cat", kindString, "x", "a"))

	require.NoError(t, items.Delete("a"))
	assert.Empty(t, rawKeys(t, db, prefix))
	assert.Empty(t, rawKeys(t, db, items.docKey("")))

	t.Run("a NaN value is rejected and the id stays empty", func(t *testing.T) {
		it := item{Price: math.NaN()}
		assert.ErrorIs(t, items.Put(&it), ErrInvalidDocument)
		assert.Empty(t, it.ID)
		assert.Empty(t, rawKeys(t, db, prefix))
		_, err := items.indexKeys(&it, "x")
		assert.ErrorIs(t, err, ErrInvalidDocument)
	})

	t.Run("an undecodable stored version fails writes", func(t *testing.T) {
		require.NoError(t, db.Put(levisdb.PutOptions{Key: items.docKey("bad"), Value: []byte("{")}))
		assert.Error(t, items.Put(&item{ID: "bad"}))
		assert.Error(t, items.Delete("bad"))
	})
}

type user struct {
	ID    string `doc:"id,primary"`
	Email string `doc:"email,unique"`
	Login int    `doc:"login,unique"`
	Age   int    `doc:"age,index"`
}

func newUsers(tb testing.TB, db *levisdb.DB) *Collection[user] {
	tb.Helper()
	c, err := NewCollection[user](db, Options{Namespace: "users"})
	require.NoError(tb, err)
	return c
}

func TestUnique(t *testing.T) {
	t.Parallel()
	db := openTestDB(t)
	users := newUsers(t, db)
	claims := append(Options{Namespace: "users"}.key('u'), 0)
	require.NoError(t, users.Put(&user{ID: "a", Email: "a@x", Login: 1, Age: 30}))

	t.Run("JSON must preserve key bytes", func(t *testing.T) {
		for _, u := range []user{{Email: "\xff"}, {ID: "\xff"}} {
			assert.ErrorIs(t, users.Put(&u), ErrInvalidDocument)
		}
		assert.Len(t, rawKeys(t, db, claims), 2)
	})

	t.Run("a duplicate fails without writing", func(t *testing.T) {
		before := rawKeys(t, db, nil)
		u := user{Email: "a@x", Login: 2, Age: 40}
		assert.ErrorIs(t, users.Put(&u), ErrDuplicate)
		assert.Empty(t, u.ID)
		assert.ErrorIs(t, users.Put(&user{ID: "b", Email: "b@x", Login: 1}), ErrDuplicate)
		assert.Equal(t, before, rawKeys(t, db, nil))
	})

	t.Run("an update keeping its own value succeeds", func(t *testing.T) {
		require.NoError(t, users.Put(&user{ID: "a", Email: "a@x", Login: 1, Age: 31}))
		assert.Len(t, rawKeys(t, db, claims), 2)
	})

	t.Run("changing a value frees the old one", func(t *testing.T) {
		require.NoError(t, users.Put(&user{ID: "a", Email: "a2@x", Login: 1}))
		require.NoError(t, users.Put(&user{ID: "b", Email: "a@x", Login: 2}))
		assert.Len(t, rawKeys(t, db, claims), 4)
	})

	t.Run("deleting frees the values", func(t *testing.T) {
		require.NoError(t, users.Delete("b"))
		assert.Len(t, rawKeys(t, db, claims), 2)
		require.NoError(t, users.Put(&user{ID: "c", Email: "a@x", Login: 2}))
	})

	t.Run("unique on a non-scalar", func(t *testing.T) {
		_, err := NewCollection[struct {
			ID   string   `doc:"id,primary"`
			Tags []string `doc:"tags,unique"`
		}](db, Options{Namespace: "x"})
		assert.ErrorIs(t, err, ErrInvalidType)
	})
}

// Three versions of one document type whose tags change between opens.
type (
	docV1 struct {
		ID   string            `doc:"id,primary"`
		Cat  string            `doc:"cat,index"`
		N    int               `doc:"n"`
		Mail string            `doc:"mail"`
		Tags map[string]string `doc:"tags"`
	}
	docV2 struct {
		ID   string            `doc:"id,primary"`
		Cat  string            `doc:"cat"`
		N    int               `doc:"n,index"`
		Mail string            `doc:"mail,unique"`
		Tags map[string]string `doc:"tags,index"`
	}
	docV3 struct {
		ID   string            `doc:"id,primary"`
		Cat  string            `doc:"cat"`
		N    uint              `doc:"n,index"`
		Mail string            `doc:"mail,unique"`
		Tags map[string]string `doc:"tags,index"`
	}
)

func TestRebuildOnOpen(t *testing.T) {
	t.Parallel()
	db := openTestDB(t)
	t.Run("reject mismatched IDs before updating or rebuilding indexes", func(t *testing.T) {
		opts := Options{Namespace: "mismatch"}
		c, err := NewCollection[docV1](db, opts)
		require.NoError(t, err)
		require.NoError(t, c.Put(&docV1{ID: "a", Cat: "x"}))
		require.NoError(t, db.Put(levisdb.PutOptions{Key: c.docKey("a"), Value: []byte(`{"ID":"b","Cat":"x"}`)}))
		n, err := c.UpdateMany(Query{Args: ops{"cat": "x"}}, func(*docV1) error {
			t.Fatal("callback received a document with the wrong ID")
			return nil
		})
		assert.ErrorIs(t, err, ErrInvalidDocument)
		assert.Zero(t, n)
		_, err = NewCollection[docV2](db, opts)
		assert.ErrorIs(t, err, ErrInvalidDocument)
		assert.Zero(t, entryCount(t, db, opts.Namespace))
	})

	t.Run("drop an escaped map name and its metadata atomically", func(t *testing.T) {
		type indexed struct {
			ID string         `doc:"id,primary"`
			M  map[string]int `doc:"a\x00b,index"`
		}
		opts := Options{Namespace: "escaped"}
		c, err := NewCollection[indexed](db, opts)
		require.NoError(t, err)
		require.NoError(t, c.Put(&indexed{ID: "x", M: map[string]int{"k": 1}}))
		seq := db.LatestSeq()
		_, err = NewCollection[post](db, opts)
		require.NoError(t, err)
		assert.Empty(t, rawKeys(t, db, c.idxPrefix))
		updates, err := db.GetUpdatesSince(seq)
		require.NoError(t, err)
		defer updates.Close()
		require.True(t, updates.Next())
		batch := updates.Batch()
		require.Len(t, batch, 2)
		assert.Equal(t, levisdb.EntryDeleteRange, batch[0].Kind)
		assert.Equal(t, c.metaKey, batch[1].Key)
	})

	opts := Options{Namespace: "docs"}
	idx := append(opts.key('i'), 0)
	count := func(t *testing.T, prefix []byte) int {
		t.Helper()
		return len(rawKeys(t, db, prefix))
	}
	catKeys := appendString(bytes.Clone(idx), "cat")
	nKeys := appendString(bytes.Clone(idx), "n")
	tagKeys := append(bytes.Clone(idx), "tags."...)
	claims := append(opts.key('u'), 0)

	v1, err := NewCollection[docV1](db, opts)
	require.NoError(t, err)
	const docs = 300 // more than one backfill batch
	for i := range docs {
		require.NoError(t, v1.Put(&docV1{
			ID:   IntID(int64(i)),
			Cat:  fmt.Sprint(i % 3),
			N:    i,
			Mail: fmt.Sprintf("m%d", i),
			Tags: map[string]string{"k": fmt.Sprint(i % 2)},
		}))
	}
	require.Equal(t, docs, count(t, catKeys))

	t.Run("added, removed and unique specs are rebuilt", func(t *testing.T) {
		v2, err := NewCollection[docV2](db, opts)
		require.NoError(t, err)
		assert.Zero(t, count(t, catKeys))
		assert.Equal(t, docs, count(t, nKeys))
		assert.Equal(t, docs, count(t, tagKeys))
		assert.Equal(t, docs, count(t, claims))
		page, err := v2.Find(Query{Args: ops{"n": ops{"$gte": 298}}})
		require.NoError(t, err)
		assert.Len(t, page.Docs, 2)
		page, err = v2.Find(Query{Args: ops{"tags.k": "1"}})
		require.NoError(t, err)
		assert.Len(t, page.Docs, docs/2)
		assert.ErrorIs(t, v2.Put(&docV2{ID: "new", Mail: "m7"}), ErrDuplicate)
	})

	t.Run("an unchanged reopen does not rebuild", func(t *testing.T) {
		stale := rawKeys(t, db, nKeys)[0]
		require.NoError(t, db.Delete([]byte(stale)))
		_, err := NewCollection[docV2](db, opts)
		require.NoError(t, err)
		assert.Equal(t, docs-1, count(t, nKeys))
	})

	t.Run("a changed kind is rebuilt", func(t *testing.T) {
		v3, err := NewCollection[docV3](db, opts)
		require.NoError(t, err)
		assert.Equal(t, docs, count(t, nKeys))
		page, err := v3.Find(Query{Args: ops{"n": ops{"$lt": uint(2)}}})
		require.NoError(t, err)
		assert.Len(t, page.Docs, 2)
	})

	t.Run("a duplicate in a new unique field fails the open", func(t *testing.T) {
		dups := Options{Namespace: "dups"}
		d1, err := NewCollection[docV1](db, dups)
		require.NoError(t, err)
		require.NoError(t, d1.Put(&docV1{ID: "a", Mail: "same"}))
		require.NoError(t, d1.Put(&docV1{ID: "b", Mail: "same"}))

		_, err = NewCollection[docV2](db, dups)
		assert.ErrorIs(t, err, ErrDuplicate)
		assert.Empty(t, rawKeys(t, db, append(dups.key('u'), 0)))
		assert.Empty(t, rawKeys(t, db, append(dups.key('i'), 0)))

		// The stored index set no longer lists the removed cat index, so the
		// old tags rebuild it.
		d1, err = NewCollection[docV1](db, dups)
		require.NoError(t, err)
		page, err := d1.Find(Query{Args: ops{"cat": ""}})
		require.NoError(t, err)
		assert.Len(t, page.Docs, 2)
	})

	t.Run("a late duplicate clears the first backfill batch", func(t *testing.T) {
		opts := Options{Namespace: "late-duplicate"}
		c, err := NewCollection[docV1](db, opts)
		require.NoError(t, err)
		for i := range 257 {
			require.NoError(t, c.Put(&docV1{ID: IntID(int64(i)), Mail: fmt.Sprint(i % 256)}))
		}
		_, err = NewCollection[docV2](db, opts)
		require.ErrorIs(t, err, ErrDuplicate)
		assert.Zero(t, entryCount(t, db, opts.Namespace))
		c, err = NewCollection[docV1](db, opts)
		require.NoError(t, err)
		n, err := c.Count(Query{Sort: "cat"})
		require.NoError(t, err)
		assert.Equal(t, 257, n)
	})

	t.Run("removing every index drops all entries", func(t *testing.T) {
		_, err := NewCollection[struct {
			ID   string            `doc:"id,primary"`
			Cat  string            `doc:"cat"`
			N    uint              `doc:"n"`
			Mail string            `doc:"mail"`
			Tags map[string]string `doc:"tags"`
		}](db, opts)
		require.NoError(t, err)
		assert.Empty(t, rawKeys(t, db, idx))
		assert.Empty(t, rawKeys(t, db, claims))
	})

	t.Run("bad stored data fails the open", func(t *testing.T) {
		bad := Options{Namespace: "bad"}
		require.NoError(t, db.Put(levisdb.PutOptions{Key: bad.key('m'), Value: []byte("{")}))
		_, err := NewCollection[docV1](db, bad)
		assert.Error(t, err)

		worse := Options{Namespace: "worse"}
		w, err := NewCollection[docV1](db, worse)
		require.NoError(t, err)
		require.NoError(t, db.Put(levisdb.PutOptions{Key: w.docKey("x"), Value: []byte("{")}))
		_, err = NewCollection[docV2](db, worse)
		assert.ErrorIs(t, err, ErrInvalidDocument)
	})

	t.Run("a closed database fails the open", func(t *testing.T) {
		closed := openTestDB(t)
		require.NoError(t, closed.Close())
		_, err := NewCollection[docV1](closed, opts)
		assert.ErrorIs(t, err, levisdb.ErrClosed)
	})
}

func TestReadOnly(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	rw := openDir(t, dir, false)
	users := newUsers(t, rw)
	require.NoError(t, users.Put(&user{ID: "a", Email: "a@x", Login: 1, Age: 30}))
	require.NoError(t, rw.Close())

	ro := openDir(t, dir, true)
	users = newUsers(t, ro)

	t.Run("reads work", func(t *testing.T) {
		got, err := users.Get("a")
		require.NoError(t, err)
		assert.Equal(t, "a@x", got.Email)
		page, err := users.Find(Query{Args: ops{"age": 30}})
		require.NoError(t, err)
		assert.Len(t, page.Docs, 1)
	})

	t.Run("writes fail", func(t *testing.T) {
		u := user{Email: "b@x", Login: 2}
		assert.ErrorIs(t, users.Put(&u), levisdb.ErrReadOnly)
		assert.Empty(t, u.ID)
		assert.ErrorIs(t, users.Delete("a"), levisdb.ErrReadOnly)
		_, err := users.DeleteMany(Query{Args: ops{"age": 30}})
		assert.ErrorIs(t, err, levisdb.ErrReadOnly)
		_, err = users.UpdateMany(Query{Args: ops{"age": 30}}, func(u *user) error {
			u.Age++
			return nil
		})
		assert.ErrorIs(t, err, levisdb.ErrReadOnly)
	})

	t.Run("changed tags fail the open", func(t *testing.T) {
		_, err := NewCollection[struct {
			ID    string `doc:"id,primary"`
			Email string `doc:"email,unique"`
			Login int    `doc:"login,unique"`
			Age   int    `doc:"age"`
		}](ro, Options{Namespace: "users"})
		assert.ErrorIs(t, err, levisdb.ErrReadOnly)
	})

	t.Run("a never-opened collection with indexes fails the open", func(t *testing.T) {
		_, err := NewCollection[user](ro, Options{Namespace: "fresh"})
		assert.ErrorIs(t, err, levisdb.ErrReadOnly)
	})
}

func TestWriteManyClosedDB(t *testing.T) {
	t.Parallel()
	open := func(t *testing.T) (*levisdb.DB, *Collection[user]) {
		t.Helper()
		db := openTestDB(t)
		users := newUsers(t, db)
		for i := range 300 {
			require.NoError(t, users.Put(&user{ID: IntID(int64(i)), Email: fmt.Sprint(i), Login: i}))
		}
		return db, users
	}

	t.Run("a claim check fails", func(t *testing.T) {
		db, users := open(t)
		n, err := users.UpdateMany(Query{Sort: "login"}, func(u *user) error {
			require.NoError(t, db.Close())
			u.Email = "new"
			return nil
		})
		assert.ErrorIs(t, err, levisdb.ErrClosed)
		assert.Zero(t, n)
	})

	t.Run("a batch write fails", func(t *testing.T) {
		db, users := open(t)
		calls := 0
		n, err := users.UpdateMany(Query{Sort: "login"}, func(u *user) error {
			if calls++; calls == 256 {
				require.NoError(t, db.Close())
			}
			u.Age = 1
			return nil
		})
		assert.ErrorIs(t, err, levisdb.ErrClosed)
		assert.Zero(t, n)
	})
}

func BenchmarkCollectionPutGet(b *testing.B) {
	posts := newPosts(b, openTestDB(b))
	p := post{Title: "hello", Body: "body"}
	b.ReportAllocs()
	i := 0
	for b.Loop() {
		p.ID = fmt.Sprint(i)
		require.NoError(b, posts.Put(&p))
		_, err := posts.Get(p.ID)
		require.NoError(b, err)
		i++
	}
}

func FuzzParseTags(f *testing.F) {
	f.Add("id,primary", "title")
	f.Add("id", "id,primary")
	f.Add("a.b,primary", "")
	f.Add(",primary", "x,unique")
	f.Fuzz(func(t *testing.T, first, second string) {
		typ := reflect.StructOf([]reflect.StructField{
			{Name: "A", Type: reflect.TypeFor[string](), Tag: reflect.StructTag(fmt.Sprintf("doc:%q", first))},
			{Name: "B", Type: reflect.TypeFor[time.Time](), Tag: reflect.StructTag(fmt.Sprintf("doc:%q", second))},
		})
		fields, primary, err := parseTags(typ)
		if err != nil {
			assert.ErrorIs(t, err, ErrInvalidType)
			return
		}
		assert.Equal(t, 0, fields[primary].num, "only A can be the string primary")
	})
}
