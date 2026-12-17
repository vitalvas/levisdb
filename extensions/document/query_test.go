package document

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"go.vitalvas.com/levisdb"
)

type item struct {
	ID    string    `doc:"id,primary"`
	Cat   string    `doc:"cat,index"`
	N     int       `doc:"n,index"`
	U     uint8     `doc:"u,index"`
	Price float64   `doc:"price,index"`
	OK    bool      `doc:"ok,index"`
	At    time.Time `doc:"at,index"`
	Note  string    `doc:"note"`
	Raw   []byte    `doc:"raw"`
}

func newItems(tb testing.TB, db *levisdb.DB) *Collection[item] {
	tb.Helper()
	c, err := NewCollection[item](db, Options{Namespace: "items"})
	require.NoError(tb, err)
	return c
}

func ids(docs []item) []string {
	out := make([]string, 0, len(docs))
	for _, d := range docs {
		out = append(out, d.ID)
	}
	return out
}

func TestFindEquality(t *testing.T) {
	t.Parallel()
	items := newItems(t, openTestDB(t))
	at := time.Date(2026, 1, 2, 3, 4, 5, 6, time.UTC)
	for _, it := range []item{
		{
			ID:    "a",
			Cat:   "news",
			N:     -1,
			U:     1,
			Price: 1.5,
			OK:    true,
			At:    at,
			Note:  "x",
		},
		{
			ID:   "b",
			Cat:  "news",
			N:    2,
			U:    1,
			Note: "y",
		},
		{
			ID:    "c",
			Cat:   "blog",
			N:     2,
			U:     2,
			Price: -1.5,
			OK:    true,
			At:    at,
		},
		{ID: "d", Cat: "news\x00", N: 3},
	} {
		require.NoError(t, items.Put(&it))
	}
	find := func(t *testing.T, q Query) []string {
		t.Helper()
		page, err := items.Find(q)
		require.NoError(t, err)
		assert.Empty(t, page.Next)
		return ids(page.Docs)
	}

	for _, tc := range []struct {
		name string
		args map[string]any
		want []string
	}{
		{name: "string", args: map[string]any{"cat": "news"}, want: []string{"a", "b"}},
		{name: "string with NUL", args: map[string]any{"cat": "news\x00"}, want: []string{"d"}},
		{name: "negative int", args: map[string]any{"n": -1}, want: []string{"a"}},
		{name: "int from uint", args: map[string]any{"n": uint(2)}, want: []string{"b", "c"}},
		{name: "uint from int", args: map[string]any{"u": 2}, want: []string{"c"}},
		{name: "float from int", args: map[string]any{"price": 0}, want: []string{"b", "d"}},
		{name: "negative float", args: map[string]any{"price": -1.5}, want: []string{"c"}},
		{name: "bool", args: map[string]any{"ok": true}, want: []string{"a", "c"}},
		{name: "time", args: map[string]any{"at": at.In(time.FixedZone("x", 3600))}, want: []string{"a", "c"}},
		{name: "two indexed", args: map[string]any{"cat": "news", "n": 2}, want: []string{"b"}},
		{name: "extra unindexed", args: map[string]any{"cat": "news", "note": "x"}, want: []string{"a"}},
		{name: "no match", args: map[string]any{"cat": "none"}, want: []string{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, find(t, Query{Args: tc.args}))
		})
	}

	t.Run("limit", func(t *testing.T) {
		page, err := items.Find(Query{Args: map[string]any{"cat": "news"}, Limit: 1})
		require.NoError(t, err)
		assert.Equal(t, []string{"a"}, ids(page.Docs))
		assert.NotEmpty(t, page.Next)
	})

	t.Run("invalid", func(t *testing.T) {
		for _, tc := range []struct {
			q    Query
			want error
		}{
			{q: Query{}, want: ErrNotIndexed},
			{q: Query{Args: map[string]any{"note": "x"}}, want: ErrNotIndexed},
			{q: Query{Args: map[string]any{"missing": "x"}}, want: ErrInvalidQuery},
			{q: Query{Args: map[string]any{"cat": 1}}, want: ErrInvalidQuery},
			{q: Query{Args: map[string]any{"cat": nil}}, want: ErrInvalidQuery},
			{q: Query{Args: map[string]any{"raw": []byte("x"), "cat": "news"}}, want: ErrInvalidQuery},
			{q: Query{Args: ops{"raw": ops{"$in": []any{}}, "cat": "news"}}, want: ErrInvalidQuery},
			{q: Query{Args: ops{"u": 256}}, want: ErrInvalidQuery},
			{q: Query{Args: map[string]any{"cat": "news"}, Limit: -1}, want: ErrInvalidQuery},
		} {
			_, err := items.Find(tc.q)
			assert.ErrorIs(t, err, tc.want, "%+v", tc.q)
		}
	})
}

type ops = map[string]any

func TestNumericOperands(t *testing.T) {
	t.Parallel()
	type record struct {
		ID string             `doc:"id,primary"`
		N  []int8             `doc:"n,index"`
		F  map[string]float32 `doc:"f,index"`
	}
	c, err := NewCollection[record](openTestDB(t), Options{Namespace: "numbers"})
	require.NoError(t, err)
	require.NoError(t, c.Put(&record{ID: "a", N: []int8{127}, F: map[string]float32{"k": 0.1}}))
	for _, args := range []ops{{"n": ops{"$in": []uint{128}}}, {"n": ops{"$gt": -129}}, {"f.k": 1e100}} {
		_, err := c.Count(Query{Args: args})
		assert.ErrorIs(t, err, ErrInvalidQuery)
	}
	for _, args := range []ops{
		{"n": uint16(127)},
		{"f.k": 0.1},
		{"f.k": ops{"$lte": 0.1, "$gte": float32(0.1)}},
	} {
		n, err := c.Count(Query{Args: args})
		require.NoError(t, err)
		assert.Equal(t, 1, n, "%v", args)
	}
}

// seed stores five items whose ID order (a..e) differs from their n order
// (e, b, c, d, a) and price order (a..e). Item at is t0 plus n seconds.
func seed(t *testing.T, items *Collection[item]) (t0 time.Time) {
	t.Helper()
	t0 = time.Unix(1000, 0).UTC()
	for _, d := range []struct {
		id, cat, note string
		n             int
		price         float64
	}{
		{id: "a", cat: "news", note: "x", n: 10, price: -2.5},
		{id: "b", cat: "news", n: 0, price: 0},
		{id: "c", cat: "blog", note: "x", n: 3, price: 1.5},
		{id: "d", cat: "news", n: 3, price: 2},
		{id: "e", cat: "blog", n: -5, price: 100},
	} {
		require.NoError(t, items.Put(&item{
			ID:    d.id,
			Cat:   d.cat,
			N:     d.n,
			Price: d.price,
			At:    t0.Add(time.Duration(d.n) * time.Second),
			Note:  d.note,
		}))
	}
	return t0
}

func TestFindOperators(t *testing.T) {
	t.Parallel()
	db := openTestDB(t)
	items := newItems(t, db)
	t0 := seed(t, items)

	for _, tc := range []struct {
		name string
		q    Query
		want []string
	}{
		{name: "gt", q: Query{Args: ops{"n": ops{"$gt": 0}}}, want: []string{"c", "d", "a"}},
		{name: "gte", q: Query{Args: ops{"n": ops{"$gte": 3}}}, want: []string{"c", "d", "a"}},
		{name: "lt", q: Query{Args: ops{"n": ops{"$lt": 3}}}, want: []string{"e", "b"}},
		{name: "lte", q: Query{Args: ops{"n": ops{"$lte": 3}}}, want: []string{"e", "b", "c", "d"}},
		{name: "between", q: Query{Args: ops{"n": ops{"$gt": -5, "$lt": 10}}}, want: []string{"b", "c", "d"}},
		{name: "empty range", q: Query{Args: ops{"n": ops{"$gt": 3, "$lt": 3}}}, want: []string{}},
		{name: "float", q: Query{Args: ops{"price": ops{"$lt": 0}}}, want: []string{"a"}},
		{name: "float from int", q: Query{Args: ops{"price": ops{"$gte": 1.5, "$lte": 2}}}, want: []string{"c", "d"}},
		{name: "string", q: Query{Args: ops{"cat": ops{"$gt": "blog"}}}, want: []string{"a", "b", "d"}},
		{name: "time", q: Query{Args: ops{"at": ops{"$gte": t0.Add(3 * time.Second)}}}, want: []string{"c", "d", "a"}},
		{name: "in", q: Query{Args: ops{"cat": ops{"$in": []string{"news", "blog", "news"}}}}, want: []string{"c", "e", "a", "b", "d"}},
		{name: "in ints", q: Query{Args: ops{"n": ops{"$in": []any{10, -5, int8(10)}}}}, want: []string{"e", "a"}},
		{name: "in empty", q: Query{Args: ops{"n": ops{"$in": []int{}}}}, want: []string{}},
		{name: "in with range", q: Query{Args: ops{"n": ops{"$in": []int{3, 10}, "$lt": 10}}}, want: []string{"c", "d"}},
		{name: "equality drives over range", q: Query{Args: ops{"n": ops{"$gte": -10}, "cat": "news"}}, want: []string{"a", "b", "d"}},
		{name: "in drives over range", q: Query{Args: ops{"n": ops{"$gte": -10}, "cat": ops{"$in": []string{"news"}}}}, want: []string{"a", "b", "d"}},
		{name: "equality drives over in", q: Query{Args: ops{"n": ops{"$in": []int{3, 10}}, "cat": "news"}}, want: []string{"a", "d"}},
		{name: "first declared range drives", q: Query{Args: ops{"price": ops{"$gte": -100}, "n": ops{"$gte": -10}}}, want: []string{"e", "b", "c", "d", "a"}},
		{name: "scan", q: Query{AllowScan: true}, want: []string{"a", "b", "c", "d", "e"}},
		{name: "scan unindexed", q: Query{Args: ops{"note": "x"}, AllowScan: true}, want: []string{"a", "c"}},
		{name: "scan unindexed range", q: Query{Args: ops{"note": ops{"$gte": "x"}}, AllowScan: true}, want: []string{"a", "c"}},
		{name: "scan primary", q: Query{Args: ops{"id": ops{"$gt": "c"}}, AllowScan: true}, want: []string{"d", "e"}},
		{name: "scan limit", q: Query{AllowScan: true, Limit: 2}, want: []string{"a", "b"}},
		{name: "index with AllowScan", q: Query{Args: ops{"cat": "blog"}, AllowScan: true}, want: []string{"c", "e"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			page, err := items.Find(tc.q)
			require.NoError(t, err)
			assert.Equal(t, tc.want, ids(page.Docs))
		})
	}

	t.Run("invalid", func(t *testing.T) {
		for _, tc := range []struct {
			q    Query
			want error
		}{
			{q: Query{Args: ops{"note": "x"}}, want: ErrNotIndexed},
			{q: Query{Args: ops{"n": ops{"$foo": 1}}}, want: ErrInvalidQuery},
			{q: Query{Args: ops{"n": ops{}}}, want: ErrInvalidQuery},
			{q: Query{Args: ops{"n": ops{"$in": 1}}}, want: ErrInvalidQuery},
			{q: Query{Args: ops{"n": ops{"$in": []any{1, "x"}}}}, want: ErrInvalidQuery},
			{q: Query{Args: ops{"n": ops{"$gt": "x"}}}, want: ErrInvalidQuery},
			{q: Query{Args: ops{"n": ops{"$gt": nil}}}, want: ErrInvalidQuery},
			{q: Query{Args: ops{"n": map[string]int{"$gt": 1}}}, want: ErrInvalidQuery},
		} {
			_, err := items.Find(tc.q)
			assert.ErrorIs(t, err, tc.want, "%+v", tc.q)
		}
	})

	t.Run("a scanned undecodable document fails the query", func(t *testing.T) {
		require.NoError(t, db.Put(levisdb.PutOptions{Key: items.docKey("zz"), Value: []byte("{")}))
		_, err := items.Find(Query{AllowScan: true})
		assert.ErrorIs(t, err, ErrInvalidDocument)
	})
}

func TestFindSort(t *testing.T) {
	t.Parallel()
	items := newItems(t, openTestDB(t))
	seed(t, items)

	for _, tc := range []struct {
		name string
		q    Query
		want []string
	}{
		{name: "asc", q: Query{Sort: "n"}, want: []string{"e", "b", "c", "d", "a"}},
		{name: "desc", q: Query{Sort: "-n"}, want: []string{"a", "d", "c", "b", "e"}},
		{name: "other condition", q: Query{Sort: "n", Args: ops{"cat": "news"}}, want: []string{"b", "d", "a"}},
		{name: "range asc", q: Query{Sort: "n", Args: ops{"n": ops{"$gte": 3}}}, want: []string{"c", "d", "a"}},
		{name: "range desc", q: Query{Sort: "-n", Args: ops{"n": ops{"$lt": 10}}}, want: []string{"d", "c", "b", "e"}},
		{name: "in asc", q: Query{Sort: "n", Args: ops{"n": ops{"$in": []int{10, -5}}}}, want: []string{"e", "a"}},
		{name: "in desc", q: Query{Sort: "-n", Args: ops{"n": ops{"$in": []int{10, -5}}}}, want: []string{"a", "e"}},
		{name: "equality desc", q: Query{Sort: "-n", Args: ops{"n": 3}}, want: []string{"d", "c"}},
		{name: "string desc", q: Query{Sort: "-cat"}, want: []string{"d", "b", "a", "e", "c"}},
		{name: "limit desc", q: Query{Sort: "-price", Limit: 2}, want: []string{"e", "d"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			page, err := items.Find(tc.q)
			require.NoError(t, err)
			assert.Equal(t, tc.want, ids(page.Docs))
		})
	}

	t.Run("invalid", func(t *testing.T) {
		for _, tc := range []struct {
			q    Query
			want error
		}{
			{q: Query{Sort: "missing"}, want: ErrInvalidQuery},
			{q: Query{Sort: "-"}, want: ErrInvalidQuery},
			{q: Query{Sort: "note", AllowScan: true}, want: ErrNotIndexed},
			{q: Query{Sort: "id", AllowScan: true}, want: ErrNotIndexed},
		} {
			_, err := items.Find(tc.q)
			assert.ErrorIs(t, err, tc.want, "%+v", tc.q)
		}
	})
}

func TestFindPaging(t *testing.T) {
	t.Parallel()
	db := openTestDB(t)
	items := newItems(t, db)
	seed(t, items)

	// pages collects every page of q and checks the last page has no cursor.
	pages := func(t *testing.T, q Query) []string {
		t.Helper()
		got := []string{}
		for range 10 {
			page, err := items.Find(q)
			require.NoError(t, err)
			got = append(got, ids(page.Docs)...)
			if page.Next == "" {
				return got
			}
			require.Len(t, page.Docs, q.Limit, "only the last page may be short")
			q.After = page.Next
		}
		require.Fail(t, "paging did not end")
		return nil
	}

	for _, q := range []Query{
		{Args: ops{"cat": "news"}},
		{Args: ops{"cat": ops{"$in": []string{"news", "blog"}}}},
		{Args: ops{"n": ops{"$gt": -5}}},
		{Sort: "n"},
		{Sort: "-n"},
		{Sort: "-n", Args: ops{"n": ops{"$in": []int{3, 10, -5}}}},
		{AllowScan: true},
		{AllowScan: true, Args: ops{"note": "x"}},
	} {
		page, err := items.Find(q)
		require.NoError(t, err)
		want := ids(page.Docs)
		for limit := 1; limit <= len(want)+1; limit++ {
			q.Limit = limit
			assert.Equal(t, want, pages(t, q), "%+v", q)
		}
	}

	t.Run("an exactly full last page has no cursor", func(t *testing.T) {
		page, err := items.Find(Query{Sort: "n", Limit: 5})
		require.NoError(t, err)
		assert.Len(t, page.Docs, 5)
		assert.Empty(t, page.Next)
	})

	t.Run("writes behind the cursor do not shift pages", func(t *testing.T) {
		c := newItems(t, openTestDB(t))
		seed(t, c)
		first, err := c.Find(Query{Sort: "n", Limit: 2})
		require.NoError(t, err)
		require.Equal(t, []string{"e", "b"}, ids(first.Docs))
		require.NoError(t, c.Put(&item{ID: "f", N: -100}))
		require.NoError(t, c.Put(&item{ID: "g", N: 5}))
		next, err := c.Find(Query{Sort: "n", Limit: 10, After: first.Next})
		require.NoError(t, err)
		assert.Equal(t, []string{"c", "d", "g", "a"}, ids(next.Docs))
	})

	t.Run("invalid cursors", func(t *testing.T) {
		news, err := items.Find(Query{Args: ops{"cat": "news"}, Limit: 1})
		require.NoError(t, err)
		require.NotEmpty(t, news.Next)
		for _, q := range []Query{
			{Args: ops{"cat": "news"}, After: "!"},
			{Args: ops{"cat": "blog"}, After: news.Next},
			{Sort: "n", After: news.Next},
			{AllowScan: true, After: news.Next},
		} {
			_, err := items.Find(q)
			assert.ErrorIs(t, err, ErrInvalidQuery, "%+v", q)
		}
	})
}

func TestFindUnique(t *testing.T) {
	t.Parallel()
	users := newUsers(t, openTestDB(t))
	for _, u := range []user{
		{ID: "a", Email: "c@x", Login: 3, Age: 20},
		{ID: "b", Email: "a@x", Login: 1, Age: 20},
		{ID: "c", Email: "b@x", Login: 2, Age: 30},
	} {
		require.NoError(t, users.Put(&u))
	}
	find := func(t *testing.T, q Query) []string {
		t.Helper()
		page, err := users.Find(q)
		require.NoError(t, err)
		out := make([]string, 0, len(page.Docs))
		for _, u := range page.Docs {
			out = append(out, u.ID)
		}
		return out
	}

	assert.Equal(t, []string{"c"}, find(t, Query{Args: ops{"email": "b@x"}}))
	assert.Equal(t, []string{}, find(t, Query{Args: ops{"email": "z@x"}}))
	assert.Equal(t, []string{"b"}, find(t, Query{Args: ops{"email": "a@x", "age": 20}}))
	assert.Equal(t, []string{"c", "a"}, find(t, Query{Args: ops{"login": ops{"$gt": 1}}}))
	assert.Equal(t, []string{"a", "b"}, find(t, Query{Args: ops{"email": ops{"$in": []string{"c@x", "a@x"}}, "age": 20}, Sort: "-email"}))
	assert.Equal(t, []string{"a", "c", "b"}, find(t, Query{Sort: "-login"}))

	page, err := users.Find(Query{Sort: "email", Limit: 2})
	require.NoError(t, err)
	require.NotEmpty(t, page.Next)
	assert.Equal(t, []string{"a"}, find(t, Query{Sort: "email", After: page.Next}))

	t.Run("unique equality drives", func(t *testing.T) {
		p, err := users.plan(Query{Args: ops{"age": 20, "email": "a@x"}})
		require.NoError(t, err)
		assert.Equal(t, "email", p.driver.name)
		p, err = users.plan(Query{Args: ops{"age": 20, "email": ops{"$in": []string{"a@x"}}}})
		require.NoError(t, err)
		assert.Equal(t, "age", p.driver.name)
	})
}

type tagged struct {
	ID   string   `doc:"id,primary"`
	Tags []string `doc:"tags,index"`
	Nums []int    `doc:"nums,index"`
	Refs []string `doc:"refs"`
}

func TestFindMultikey(t *testing.T) {
	t.Parallel()
	db := openTestDB(t)
	c, err := NewCollection[tagged](db, Options{Namespace: "tagged"})
	require.NoError(t, err)
	for _, d := range []tagged{
		{ID: "a", Tags: []string{"go", "db"}, Nums: []int{5, 1, 5}, Refs: []string{"x"}},
		{ID: "b", Tags: []string{"db"}, Nums: []int{3}},
		{ID: "c", Nums: []int{10, 2}, Refs: []string{"y", "x"}},
		{ID: "d", Tags: []string{"go", "go"}},
	} {
		require.NoError(t, c.Put(&d))
	}
	find := func(t *testing.T, q Query) []string {
		t.Helper()
		page, err := c.Find(q)
		require.NoError(t, err)
		out := make([]string, 0, len(page.Docs))
		for _, d := range page.Docs {
			out = append(out, d.ID)
		}
		return out
	}

	queries := []struct {
		name string
		q    Query
		want []string
	}{
		{name: "contains", q: Query{Args: ops{"tags": "go"}}, want: []string{"a", "d"}},
		{name: "in once each", q: Query{Args: ops{"tags": ops{"$in": []string{"go", "db"}}}}, want: []string{"a", "b", "d"}},
		{name: "range once each", q: Query{Args: ops{"nums": ops{"$gte": 2}}}, want: []string{"c", "b", "a"}},
		{name: "range needs one element", q: Query{Args: ops{"nums": ops{"$gt": 1, "$lt": 5}}}, want: []string{"c", "b"}},
		{name: "in and range on one element", q: Query{Args: ops{"nums": ops{"$in": []int{1, 3, 10}, "$gt": 1}}}, want: []string{"b", "c"}},
		{name: "two fields", q: Query{Args: ops{"tags": "db", "nums": 5}}, want: []string{"a"}},
		{name: "unindexed slice", q: Query{Args: ops{"refs": "x"}, AllowScan: true}, want: []string{"a", "c"}},
		{name: "empty slice never matches", q: Query{Args: ops{"tags": ops{"$gte": ""}}}, want: []string{"a", "b", "d"}},
	}
	for _, tc := range queries {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, find(t, tc.q))
		})
	}

	t.Run("paging", func(t *testing.T) {
		for _, tc := range queries {
			q := tc.q
			q.Limit = 1
			got := []string{}
			for range 10 {
				page, err := c.Find(q)
				require.NoError(t, err)
				for _, d := range page.Docs {
					got = append(got, d.ID)
				}
				if page.Next == "" {
					break
				}
				q.After = page.Next
			}
			assert.Equal(t, tc.want, got, tc.name)
		}
	})

	t.Run("invalid", func(t *testing.T) {
		for _, q := range []Query{
			{Sort: "tags"},
			{Args: ops{"tags": []string{"go"}}},
			{Args: ops{"nums": "1"}},
		} {
			_, err := c.Find(q)
			assert.ErrorIs(t, err, ErrInvalidQuery, "%+v", q)
		}
	})

	t.Run("entries follow element changes", func(t *testing.T) {
		prefix := append(Options{Namespace: "tagged"}.key('i'), 0)
		before := len(rawKeys(t, db, prefix))
		require.NoError(t, c.Put(&tagged{ID: "a", Tags: []string{"rust"}, Nums: []int{1}}))
		assert.Equal(t, before-2, len(rawKeys(t, db, prefix)))
		assert.Equal(t, []string{"d"}, find(t, Query{Args: ops{"tags": "go"}}))
		assert.Equal(t, []string{"a"}, find(t, Query{Args: ops{"tags": "rust"}}))
		require.NoError(t, c.Delete("a"))
		assert.Equal(t, before-4, len(rawKeys(t, db, prefix)))
	})
}

func TestMultikeyTypes(t *testing.T) {
	t.Parallel()
	db := openTestDB(t)
	_, err := NewCollection[struct {
		ID   string   `doc:"id,primary"`
		Tags []string `doc:"tags,unique"`
	}](db, Options{Namespace: "x"})
	assert.ErrorIs(t, err, ErrInvalidType)
	_, err = NewCollection[struct {
		ID  string `doc:"id,primary"`
		Raw []byte `doc:"raw,index"`
	}](db, Options{Namespace: "x"})
	assert.ErrorIs(t, err, ErrInvalidType)
	_, err = NewCollection[struct {
		ID   string     `doc:"id,primary"`
		Deep [][]string `doc:"deep,index"`
	}](db, Options{Namespace: "x"})
	assert.ErrorIs(t, err, ErrInvalidType)
}

type profile struct {
	ID    string            `doc:"id,primary"`
	Attrs map[string]string `doc:"attrs,index"`
	Score map[string]int    `doc:"score,index"`
	Meta  map[string]bool   `doc:"meta"`
}

func TestFindMaps(t *testing.T) {
	t.Parallel()
	db := openTestDB(t)
	c, err := NewCollection[profile](db, Options{Namespace: "profiles"})
	require.NoError(t, err)
	t.Run("invalid UTF-8 cannot change map index keys", func(t *testing.T) {
		for _, d := range []profile{
			{Score: map[string]int{"\xff": 1}},
			{Attrs: map[string]string{"color": "\xff"}},
		} {
			assert.ErrorIs(t, c.Put(&d), ErrInvalidDocument)
			assert.Empty(t, d.ID)
		}
		assert.Empty(t, rawKeys(t, db, c.idxPrefix))
		assert.Empty(t, rawKeys(t, db, c.docPrefix))
	})
	for _, d := range []profile{
		{
			ID:    "a",
			Attrs: map[string]string{"color": "red", "size": "L"},
			Score: map[string]int{"math": 90, "art": 50},
			Meta:  map[string]bool{"vip": true},
		},
		{ID: "b", Attrs: map[string]string{"color": "blue", "a.b\x00": "v"}, Score: map[string]int{"math": 70}},
		{ID: "c", Attrs: map[string]string{"size": "S"}, Score: map[string]int{"art": 80}},
	} {
		require.NoError(t, c.Put(&d))
	}
	find := func(t *testing.T, q Query) []string {
		t.Helper()
		page, err := c.Find(q)
		require.NoError(t, err)
		out := make([]string, 0, len(page.Docs))
		for _, d := range page.Docs {
			out = append(out, d.ID)
		}
		return out
	}

	for _, tc := range []struct {
		name string
		q    Query
		want []string
	}{
		{name: "equality", q: Query{Args: ops{"attrs.color": "red"}}, want: []string{"a"}},
		{name: "in", q: Query{Args: ops{"attrs.color": ops{"$in": []string{"red", "blue"}}}}, want: []string{"b", "a"}},
		{name: "range", q: Query{Args: ops{"score.math": ops{"$gte": 70}}}, want: []string{"b", "a"}},
		{name: "sort desc", q: Query{Sort: "-score.math"}, want: []string{"a", "b"}},
		{name: "sort with condition", q: Query{Sort: "score.art", Args: ops{"score.art": ops{"$lt": 100}}}, want: []string{"a", "c"}},
		{name: "sort and filter on another path", q: Query{Sort: "score.art", Args: ops{"attrs.size": "S"}}, want: []string{"c"}},
		{name: "missing key", q: Query{Args: ops{"attrs.missing": "x"}}, want: []string{}},
		{name: "key with dot and NUL", q: Query{Args: ops{"attrs.a.b\x00": "v"}}, want: []string{"b"}},
		{name: "unindexed map", q: Query{Args: ops{"meta.vip": true}, AllowScan: true}, want: []string{"a"}},
		{name: "first path name drives a tie", q: Query{Args: ops{"score.math": ops{"$gt": 0}, "score.art": ops{"$gt": 0}}}, want: []string{"a"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, find(t, tc.q))
		})
	}

	t.Run("invalid", func(t *testing.T) {
		for _, tc := range []struct {
			q    Query
			want error
		}{
			{q: Query{Args: ops{"attrs": "x"}}, want: ErrInvalidQuery},
			{q: Query{Args: ops{"id.x": "x"}}, want: ErrInvalidQuery},
			{q: Query{Args: ops{"nope.x": "x"}}, want: ErrInvalidQuery},
			{q: Query{Args: ops{"score.math": "x"}}, want: ErrInvalidQuery},
			{q: Query{Sort: "attrs"}, want: ErrInvalidQuery},
			{q: Query{Sort: "meta.vip", AllowScan: true}, want: ErrNotIndexed},
			{q: Query{Args: ops{"meta.vip": true}}, want: ErrNotIndexed},
		} {
			_, err := c.Find(tc.q)
			assert.ErrorIs(t, err, tc.want, "%+v", tc.q)
		}
	})

	t.Run("entries follow map changes", func(t *testing.T) {
		prefix := append(Options{Namespace: "profiles"}.key('i'), 0)
		before := len(rawKeys(t, db, prefix))
		require.NoError(t, c.Put(&profile{ID: "a", Attrs: map[string]string{"color": "green"}}))
		assert.Equal(t, before-3, len(rawKeys(t, db, prefix)))
		assert.Equal(t, []string{"a"}, find(t, Query{Args: ops{"attrs.color": "green"}}))
		assert.Equal(t, []string{"c"}, find(t, Query{Args: ops{"attrs.size": ops{"$gte": ""}}}))
		require.NoError(t, c.Delete("a"))
		assert.Equal(t, before-4, len(rawKeys(t, db, prefix)))
	})
}

func TestMapTypes(t *testing.T) {
	t.Parallel()
	db := openTestDB(t)
	opts := Options{Namespace: "x"}
	_, err := NewCollection[struct {
		ID string            `doc:"id,primary"`
		M  map[string]string `doc:"m,unique"`
	}](db, opts)
	assert.ErrorIs(t, err, ErrInvalidType)
	_, err = NewCollection[struct {
		ID string         `doc:"id,primary"`
		M  map[int]string `doc:"m,index"`
	}](db, opts)
	assert.ErrorIs(t, err, ErrInvalidType)
	_, err = NewCollection[struct {
		ID string              `doc:"id,primary"`
		M  map[string][]string `doc:"m,index"`
	}](db, opts)
	assert.ErrorIs(t, err, ErrInvalidType)

	type label string
	c, err := NewCollection[struct {
		ID string            `doc:"id,primary"`
		M  map[label]float64 `doc:"m,index"`
	}](db, opts)
	require.NoError(t, err)
	page, err := c.Find(Query{Args: ops{"m.k": 1}})
	require.NoError(t, err)
	assert.Empty(t, page.Docs)
}

func TestFindOneCountIter(t *testing.T) {
	t.Parallel()
	items := newItems(t, openTestDB(t))
	seed(t, items)

	t.Run("FindOne", func(t *testing.T) {
		got, err := items.FindOne(Query{Sort: "-n"})
		require.NoError(t, err)
		assert.Equal(t, "a", got.ID)
		got, err = items.FindOne(Query{Args: ops{"cat": "blog"}})
		require.NoError(t, err)
		assert.Equal(t, "c", got.ID)
		_, err = items.FindOne(Query{Args: ops{"cat": "none"}})
		assert.ErrorIs(t, err, ErrNotFound)
		_, err = items.FindOne(Query{Args: ops{"note": "x"}})
		assert.ErrorIs(t, err, ErrNotIndexed)
	})

	t.Run("Count", func(t *testing.T) {
		first, err := items.Find(Query{Sort: "n", Limit: 2})
		require.NoError(t, err)
		for _, tc := range []struct {
			q    Query
			want int
		}{
			{q: Query{AllowScan: true}, want: 5},
			{q: Query{Args: ops{"cat": "news"}}, want: 3},
			{q: Query{Args: ops{"cat": "news"}, Limit: 2}, want: 2},
			{q: Query{Sort: "n", After: first.Next}, want: 3},
			{q: Query{Args: ops{"cat": "none"}}, want: 0},
		} {
			n, err := items.Count(tc.q)
			require.NoError(t, err)
			assert.Equal(t, tc.want, n, "%+v", tc.q)
		}
		_, err = items.Count(Query{Sort: "nope"})
		assert.ErrorIs(t, err, ErrInvalidQuery)
	})

	t.Run("Iter", func(t *testing.T) {
		var got []string
		for doc, err := range items.Iter(Query{Sort: "n"}) {
			require.NoError(t, err)
			got = append(got, doc.ID)
		}
		assert.Equal(t, []string{"e", "b", "c", "d", "a"}, got)

		got = nil
		for doc, err := range items.Iter(Query{Sort: "n", Limit: 3}) {
			require.NoError(t, err)
			got = append(got, doc.ID)
		}
		assert.Equal(t, []string{"e", "b", "c"}, got)

		got = nil
		for doc, err := range items.Iter(Query{Sort: "n"}) {
			require.NoError(t, err)
			got = append(got, doc.ID)
			if len(got) == 2 {
				break
			}
		}
		assert.Equal(t, []string{"e", "b"}, got)

		var errs []error
		for _, err := range items.Iter(Query{Args: ops{"nope": 1}}) {
			errs = append(errs, err)
		}
		require.Len(t, errs, 1)
		assert.ErrorIs(t, errs[0], ErrInvalidQuery)
	})

	t.Run("Iter stops when the database closes between ranges", func(t *testing.T) {
		db := openTestDB(t)
		c := newItems(t, db)
		seed(t, c)
		var got []string
		var last error
		for doc, err := range c.Iter(Query{Args: ops{"cat": ops{"$in": []string{"blog", "news"}}}, Limit: 0}) {
			if err != nil {
				last = err
				continue
			}
			got = append(got, doc.ID)
			if doc.ID == "e" {
				require.NoError(t, db.Close())
			}
		}
		assert.Equal(t, []string{"c", "e"}, got)
		assert.ErrorIs(t, last, levisdb.ErrClosed)
	})

	t.Run("Iter reads one snapshot", func(t *testing.T) {
		c := newItems(t, openTestDB(t))
		seed(t, c)
		n := 0
		for doc, err := range c.Iter(Query{Args: ops{"cat": "news"}}) {
			require.NoError(t, err)
			require.NoError(t, c.Put(&item{ID: fmt.Sprintf("new%d", n), Cat: "news"}))
			require.NoError(t, c.Delete("d"))
			assert.NotEqual(t, "new0", doc.ID)
			n++
		}
		assert.Equal(t, 3, n)
	})
}

// entryCount returns the number of index entries and claims of namespace ns.
func entryCount(t *testing.T, db *levisdb.DB, ns string) int {
	t.Helper()
	o := Options{Namespace: ns}
	return len(rawKeys(t, db, append(o.key('i'), 0))) + len(rawKeys(t, db, append(o.key('u'), 0)))
}

func TestDeleteMany(t *testing.T) {
	t.Parallel()
	db := openTestDB(t)
	items := newItems(t, db)
	seed(t, items)

	n, err := items.DeleteMany(Query{Args: ops{"cat": "news"}, Limit: 2})
	require.NoError(t, err)
	assert.Equal(t, 2, n)
	n, err = items.DeleteMany(Query{Args: ops{"cat": "news"}})
	require.NoError(t, err)
	assert.Equal(t, 1, n)
	left, err := items.Find(Query{AllowScan: true})
	require.NoError(t, err)
	assert.Equal(t, []string{"c", "e"}, ids(left.Docs))
	assert.Equal(t, 2*6, entryCount(t, db, "items"))

	_, err = items.DeleteMany(Query{Args: ops{"note": "x"}})
	assert.ErrorIs(t, err, ErrNotIndexed)

	t.Run("past one batch, freeing claims", func(t *testing.T) {
		users := newUsers(t, db)
		for i := range 600 {
			require.NoError(t, users.Put(&user{ID: IntID(int64(i)), Email: fmt.Sprint(i), Login: i, Age: i % 2}))
		}
		n, err := users.DeleteMany(Query{Args: ops{"age": 1}})
		require.NoError(t, err)
		assert.Equal(t, 300, n)
		assert.Equal(t, 300*3, entryCount(t, db, "users"))
		require.NoError(t, users.Put(&user{ID: "again", Email: "1", Login: 1}))
	})
}

func TestUpdateMany(t *testing.T) {
	t.Parallel()

	t.Run("rewrites matches and their entries", func(t *testing.T) {
		db := openTestDB(t)
		items := newItems(t, db)
		seed(t, items)
		n, err := items.UpdateMany(Query{Args: ops{"cat": "news"}}, func(d *item) error {
			d.Cat = "x"
			return nil
		})
		require.NoError(t, err)
		assert.Equal(t, 3, n)
		count, err := items.Count(Query{Args: ops{"cat": "x"}})
		require.NoError(t, err)
		assert.Equal(t, 3, count)
		assert.Equal(t, 5*6, entryCount(t, db, "items"))
	})

	t.Run("a document moved ahead is updated once", func(t *testing.T) {
		items := newItems(t, openTestDB(t))
		seed(t, items)
		n, err := items.UpdateMany(Query{Args: ops{"n": ops{"$gte": 0}}}, func(d *item) error {
			d.N += 100
			return nil
		})
		require.NoError(t, err)
		assert.Equal(t, 4, n)
		page, err := items.Find(Query{Sort: "n"})
		require.NoError(t, err)
		got := make([]int, 0, len(page.Docs))
		for _, d := range page.Docs {
			got = append(got, d.N)
		}
		assert.Equal(t, []int{-5, 100, 103, 103, 110}, got)
	})

	t.Run("stops return the written count", func(t *testing.T) {
		db := openTestDB(t)
		items := newItems(t, db)
		seed(t, items)
		calls := 0
		n, err := items.UpdateMany(Query{Sort: "n"}, func(d *item) error {
			if calls++; calls == 3 {
				d.ID = "changed"
			}
			d.Note = "seen"
			return nil
		})
		assert.ErrorIs(t, err, ErrInvalidDocument)
		assert.Equal(t, 2, n)
		count, err := items.Count(Query{Args: ops{"note": "seen"}, AllowScan: true})
		require.NoError(t, err)
		assert.Equal(t, 2, count)
		_, err = items.Get("changed")
		assert.ErrorIs(t, err, ErrNotFound)

		boom := errors.New("boom")
		n, err = items.UpdateMany(Query{Sort: "-n"}, func(d *item) error {
			if d.ID == "c" {
				return boom
			}
			return nil
		})
		assert.ErrorIs(t, err, boom)
		assert.Equal(t, 2, n)

		_, err = items.UpdateMany(Query{Args: ops{"nope": 1}}, func(*item) error { return nil })
		assert.ErrorIs(t, err, ErrInvalidQuery)
		assert.Equal(t, 5*6, entryCount(t, db, "items"))
	})

	t.Run("claims within one batch", func(t *testing.T) {
		db := openTestDB(t)
		users := newUsers(t, db)
		require.NoError(t, users.Put(&user{ID: "a", Email: "x", Login: 1}))
		require.NoError(t, users.Put(&user{ID: "b", Email: "y", Login: 2}))
		require.NoError(t, users.Put(&user{ID: "c", Email: "w", Login: 3}))

		// a releases x before b takes it.
		next := map[string]string{"a": "z", "b": "x"}
		n, err := users.UpdateMany(Query{Sort: "login", Args: ops{"login": ops{"$lt": 3}}}, func(u *user) error {
			u.Email = next[u.ID]
			return nil
		})
		require.NoError(t, err)
		assert.Equal(t, 2, n)
		b, err := users.FindOne(Query{Args: ops{"email": "x"}})
		require.NoError(t, err)
		assert.Equal(t, "b", b.ID)

		// Two documents of one batch cannot take one value.
		n, err = users.UpdateMany(Query{Sort: "login"}, func(u *user) error {
			u.Email = "same"
			return nil
		})
		assert.ErrorIs(t, err, ErrDuplicate)
		assert.Equal(t, 1, n)
		assert.Equal(t, 3*2, len(rawKeys(t, db, append(Options{Namespace: "users"}.key('u'), 0))))
	})

	t.Run("past one batch", func(t *testing.T) {
		db := openTestDB(t)
		users := newUsers(t, db)
		for i := range 600 {
			require.NoError(t, users.Put(&user{ID: IntID(int64(i)), Email: fmt.Sprint(i), Login: i}))
		}
		n, err := users.UpdateMany(Query{Sort: "login"}, func(u *user) error {
			u.Email = fmt.Sprintf("new%d", u.Login)
			u.Login += 600
			return nil
		})
		require.NoError(t, err)
		assert.Equal(t, 600, n)
		assert.Equal(t, 600*3, entryCount(t, db, "users"))
		got, err := users.FindOne(Query{Args: ops{"email": "new599"}})
		require.NoError(t, err)
		assert.Equal(t, 1199, got.Login)
	})
}

func TestFindSkipsVanishedAndBadDocuments(t *testing.T) {
	t.Parallel()
	db := openTestDB(t)
	items := newItems(t, db)
	require.NoError(t, items.Put(&item{ID: "a", Cat: "x"}))
	require.NoError(t, items.Put(&item{ID: "b", Cat: "x"}))

	// An index entry whose document is gone is skipped.
	require.NoError(t, db.Delete(items.docKey("a")))
	page, err := items.Find(Query{Args: map[string]any{"cat": "x"}})
	require.NoError(t, err)
	assert.Equal(t, []string{"b"}, ids(page.Docs))

	// An undecodable document fails the query.
	require.NoError(t, db.Put(levisdb.PutOptions{Key: items.docKey("b"), Value: []byte("{")}))
	_, err = items.Find(Query{Args: map[string]any{"cat": "x"}})
	assert.ErrorIs(t, err, ErrInvalidDocument)
}

func TestFindClosedDB(t *testing.T) {
	t.Parallel()
	db := openTestDB(t)
	items := newItems(t, db)
	require.NoError(t, db.Close())
	_, err := items.Find(Query{Args: map[string]any{"cat": "x"}})
	assert.ErrorIs(t, err, levisdb.ErrClosed)
}

func BenchmarkFindEquality(b *testing.B) {
	items := newItems(b, openTestDB(b))
	for i := range 1000 {
		require.NoError(b, items.Put(&item{ID: fmt.Sprint(i), Cat: fmt.Sprint(i % 10), N: i}))
	}
	q := Query{Args: map[string]any{"cat": "3"}, Limit: 20}
	b.ReportAllocs()
	for b.Loop() {
		page, err := items.Find(q)
		require.NoError(b, err)
		require.Len(b, page.Docs, 20)
	}
}
