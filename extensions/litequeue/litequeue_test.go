package litequeue

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"go.vitalvas.com/levisdb"
)

func openTestDB(tb testing.TB) *levisdb.DB {
	tb.Helper()
	return openDB(tb, tb.TempDir(), false)
}

func openDB(tb testing.TB, dir string, readOnly bool) *levisdb.DB {
	tb.Helper()
	o := levisdb.DefaultOptions(dir)
	o.NoSync = true
	o.FreshCodec = levisdb.CodecNone
	o.BottomCodec = levisdb.CodecNone
	o.ReadOnly = readOnly
	db, err := levisdb.Open(o)
	require.NoError(tb, err)
	tb.Cleanup(func() { db.Close() })
	return db
}

// readOnlyQueue runs setup on a writable database, then returns a queue over
// the same data reopened read-only, where every write fails.
func readOnlyQueue(tb testing.TB, opts Options, setup func(q *Queue)) *Queue {
	tb.Helper()
	dir := tb.TempDir()
	db := openDB(tb, dir, false)
	q, err := NewQueue(db, opts)
	require.NoError(tb, err)
	setup(q)
	require.NoError(tb, q.Close())
	require.NoError(tb, db.Close())
	return newQueue(tb, openDB(tb, dir, true), opts)
}

func newTestQueue(tb testing.TB, db *levisdb.DB) *Queue {
	tb.Helper()
	return newQueue(tb, db, Options{
		Prefix:     "queue/",
		AckTimeout: time.Minute,
	})
}

func newQueue(tb testing.TB, db *levisdb.DB, opts Options) *Queue {
	tb.Helper()
	q, err := NewQueue(db, opts)
	require.NoError(tb, err)
	tb.Cleanup(func() { q.Close() })
	return q
}

// storedCount is the persisted receive count of the first visibility entry of ns.
func storedCount(tb testing.TB, q *Queue, ns string) uint64 {
	tb.Helper()
	vk, count, err := q.head(ns)
	require.NoError(tb, err)
	require.NotNil(tb, vk)
	return count
}

// assertStoredCount waits for the receive count of the first visibility entry
// of ns to reach want: a consumer stores a receive just after the send.
func assertStoredCount(tb testing.TB, q *Queue, ns string, want uint64) {
	tb.Helper()
	assert.Eventually(tb, func() bool {
		vk, count, err := q.head(ns)
		return err == nil && vk != nil && count == want
	}, time.Second, time.Millisecond, "stored count %d", want)
}

func recv(tb testing.TB, ch <-chan Message) Message {
	tb.Helper()
	select {
	case msg, ok := <-ch:
		require.True(tb, ok, "channel closed")
		return msg
	case <-time.After(2 * time.Second):
		tb.Fatal("no message received")
		return Message{}
	}
}

func assertNoMessage(tb testing.TB, ch <-chan Message) {
	tb.Helper()
	select {
	case msg, ok := <-ch:
		if ok {
			tb.Fatalf("unexpected message %q", msg.ID)
		}
	case <-time.After(50 * time.Millisecond):
	}
}

func assertClosed(tb testing.TB, ch <-chan Message) {
	tb.Helper()
	select {
	case _, ok := <-ch:
		require.False(tb, ok, "channel still open")
	case <-time.After(2 * time.Second):
		tb.Fatal("channel not closed")
	}
}

// wakeFollower makes the parked FIFO message at offset off of group visible
// now, as when its dormant bound passes while an earlier message is live.
func wakeFollower(tb testing.TB, q *Queue, ns, group string, off uint64) {
	tb.Helper()
	gk := q.groupKey(ns, Message{GroupID: group}, off)
	r, err := q.db.Get(gk)
	require.NoError(tb, err)
	at := int64(binary.BigEndian.Uint64(r.Value))
	d := &delivery{ns: ns, off: off, msgKey: q.msgKey(ns, off), visKey: q.visKey(ns, at, off), groupKey: gk}
	require.NoError(tb, q.revisit(d, 0, 0, groupOwn))
}

func inflightCount(q *Queue) int {
	n := 0
	q.inflight.Range(func(_, _ any) bool {
		n++
		return true
	})
	return n
}

func countKeys(tb testing.TB, db *levisdb.DB, prefix string) int {
	tb.Helper()
	end := []byte(prefix)
	end[len(end)-1]++
	it, err := db.NewRangeIterator(levisdb.IterOptions{Start: []byte(prefix), End: end})
	require.NoError(tb, err)
	defer it.Close()
	n := 0
	for it.Next() {
		n++
	}
	require.NoError(tb, it.Error())
	return n
}

func TestPublishConsumeAck(t *testing.T) {
	t.Parallel()

	t.Run("round trip", func(t *testing.T) {
		t.Parallel()
		db := openTestDB(t)
		q := newTestQueue(t, db)

		next, err := q.Publish(t.Context(), Message{
			ID:        "ignored",
			Namespace: "ns1",
			Key:       []byte("chat-1"),
			Value:     []byte("hello"),
		})
		require.NoError(t, err)
		assert.Equal(t, uint64(1), next)

		msgs, err := q.Consume(t.Context(), ConsumeOptions{}, "ns1")
		require.NoError(t, err)
		msg := recv(t, msgs)
		assert.Equal(t, Message{
			ID:        "ns1/0",
			Namespace: "ns1",
			Key:       []byte("chat-1"),
			Value:     []byte("hello"),
		}, msg)

		require.NoError(t, q.Ack(msg.ID))
		assert.Zero(t, countKeys(t, db, "queue/\x00m/"))
		assert.Zero(t, countKeys(t, db, "queue/\x00v/"))
		assertNoMessage(t, msgs)
	})

	t.Run("empty key and value", func(t *testing.T) {
		t.Parallel()
		q := newTestQueue(t, openTestDB(t))
		_, err := q.Publish(t.Context(), Message{Namespace: "ns"})
		require.NoError(t, err)
		msgs, err := q.Consume(t.Context(), ConsumeOptions{}, "ns")
		require.NoError(t, err)
		msg := recv(t, msgs)
		assert.Empty(t, msg.Key)
		assert.Empty(t, msg.Value)
	})

	t.Run("offsets are per namespace", func(t *testing.T) {
		t.Parallel()
		q := newTestQueue(t, openTestDB(t))
		for _, tc := range []struct {
			ns   string
			next uint64
		}{
			{"a", 1},
			{"a", 2},
			{"b", 1},
			{"a", 3},
		} {
			next, err := q.Publish(t.Context(), Message{Namespace: tc.ns})
			require.NoError(t, err)
			assert.Equal(t, tc.next, next, tc.ns)
		}
	})

	t.Run("offsets continue after queue reopen", func(t *testing.T) {
		t.Parallel()
		db := openTestDB(t)
		q1, err := NewQueue(db, Options{Prefix: "queue/", AckTimeout: time.Minute})
		require.NoError(t, err)
		_, err = q1.Publish(t.Context(), Message{Namespace: "ns"})
		require.NoError(t, err)
		require.NoError(t, q1.Close())

		q2 := newTestQueue(t, db)
		next, err := q2.Publish(t.Context(), Message{Namespace: "ns"})
		require.NoError(t, err)
		assert.Equal(t, uint64(2), next)
	})

	t.Run("offsets are not reused after drain", func(t *testing.T) {
		t.Parallel()
		q := newTestQueue(t, openTestDB(t))
		_, err := q.Publish(t.Context(), Message{Namespace: "ns"})
		require.NoError(t, err)
		msgs, err := q.Consume(t.Context(), ConsumeOptions{}, "ns")
		require.NoError(t, err)
		require.NoError(t, q.Ack(recv(t, msgs).ID))

		next, err := q.Publish(t.Context(), Message{Namespace: "ns"})
		require.NoError(t, err)
		assert.Equal(t, uint64(2), next)
		assert.Equal(t, "ns/1", recv(t, msgs).ID)
	})

	t.Run("fifo within namespace", func(t *testing.T) {
		t.Parallel()
		q := newTestQueue(t, openTestDB(t))
		for i := range 5 {
			_, err := q.Publish(t.Context(), Message{Namespace: "ns", Value: fmt.Appendf(nil, "%d", i)})
			require.NoError(t, err)
		}
		msgs, err := q.Consume(t.Context(), ConsumeOptions{}, "ns")
		require.NoError(t, err)
		for i := range 5 {
			assert.Equal(t, fmt.Sprintf("ns/%d", i), recv(t, msgs).ID)
		}
	})

	t.Run("namespaces taken in turn", func(t *testing.T) {
		t.Parallel()
		q := newTestQueue(t, openTestDB(t))
		for _, ns := range []string{"a", "a", "b", "b"} {
			_, err := q.Publish(t.Context(), Message{Namespace: ns})
			require.NoError(t, err)
		}
		msgs, err := q.Consume(t.Context(), ConsumeOptions{}, "a", "b")
		require.NoError(t, err)
		got := make([]string, 0, 4)
		for range 4 {
			got = append(got, recv(t, msgs).ID)
		}
		assert.Equal(t, []string{"a/0", "b/0", "a/1", "b/1"}, got)
	})

	t.Run("prefix isolates queues", func(t *testing.T) {
		t.Parallel()
		db := openTestDB(t)
		q1 := newTestQueue(t, db)
		q2, err := NewQueue(db, Options{Prefix: "other/", AckTimeout: time.Minute})
		require.NoError(t, err)
		t.Cleanup(func() { q2.Close() })

		_, err = q1.Publish(t.Context(), Message{Namespace: "ns"})
		require.NoError(t, err)
		msgs, err := q2.Consume(t.Context(), ConsumeOptions{}, "ns")
		require.NoError(t, err)
		assertNoMessage(t, msgs)
	})
}

func TestCompetingConsumers(t *testing.T) {
	t.Parallel()
	q := newTestQueue(t, openTestDB(t))
	const total = 20
	for range total {
		_, err := q.Publish(t.Context(), Message{Namespace: "ns"})
		require.NoError(t, err)
	}
	c1, err := q.Consume(t.Context(), ConsumeOptions{}, "ns")
	require.NoError(t, err)
	c2, err := q.Consume(t.Context(), ConsumeOptions{}, "ns")
	require.NoError(t, err)

	seen := map[string]bool{}
	for range total {
		var msg Message
		select {
		case msg = <-c1:
		case msg = <-c2:
		case <-time.After(2 * time.Second):
			t.Fatal("no message received")
		}
		require.False(t, seen[msg.ID], "duplicate delivery of %s", msg.ID)
		seen[msg.ID] = true
	}
	assert.Len(t, seen, total)
	assertNoMessage(t, c1)
	assertNoMessage(t, c2)
}

func TestRateLimits(t *testing.T) {
	t.Parallel()
	publish := func(t *testing.T, q *Queue, ns string, keys ...string) {
		t.Helper()
		for _, k := range keys {
			_, err := q.Publish(t.Context(), Message{Namespace: ns, Key: []byte(k), Value: []byte(k)})
			require.NoError(t, err)
		}
	}
	hourly := func(t *testing.T) *Limiter {
		t.Helper()
		return newLimiter(t, Limit{N: 1, Per: time.Hour})
	}

	t.Run("global cap paces sends", func(t *testing.T) {
		t.Parallel()
		q := newTestQueue(t, openTestDB(t))
		publish(t, q, "ns", "a", "b", "c", "d")
		start := time.Now()
		msgs, err := q.Consume(t.Context(), ConsumeOptions{Limiter: newLimiter(t, Limit{N: 1, Per: 30 * time.Millisecond})}, "ns")
		require.NoError(t, err)
		for range 4 {
			require.NoError(t, q.Ack(recv(t, msgs).ID))
		}
		assert.GreaterOrEqual(t, time.Since(start), 90*time.Millisecond)
	})

	t.Run("full key is parked while other keys flow", func(t *testing.T) {
		t.Parallel()
		q := newTestQueue(t, openTestDB(t))
		publish(t, q, "ns", "a", "a", "b")
		msgs, err := q.Consume(t.Context(), ConsumeOptions{KeyLimiter: hourly(t)}, "ns")
		require.NoError(t, err)
		first, second := recv(t, msgs), recv(t, msgs)
		assert.Equal(t, []string{"ns/0", "ns/2"}, []string{first.ID, second.ID})
		assertNoMessage(t, msgs)

		require.NoError(t, q.Ack(first.ID))
		require.NoError(t, q.Ack(second.ID))
		vk, count, err := q.head("ns")
		require.NoError(t, err)
		visibleAt, off := splitVisKey(vk)
		assert.Equal(t, uint64(1), off)
		assert.Zero(t, count, "parking is not a receive")
		assert.Greater(t, visibleAt, time.Now().Add(59*time.Minute).UnixMilli())
	})

	t.Run("consumers share a limiter", func(t *testing.T) {
		t.Parallel()
		q := newTestQueue(t, openTestDB(t))
		publish(t, q, "ns", "a", "a")
		opts := ConsumeOptions{KeyLimiter: hourly(t)}
		c1, err := q.Consume(t.Context(), opts, "ns")
		require.NoError(t, err)
		c2, err := q.Consume(t.Context(), opts, "ns")
		require.NoError(t, err)

		got := 0
		timeout := time.After(100 * time.Millisecond)
		for done := false; !done; {
			select {
			case <-c1:
				got++
			case <-c2:
				got++
			case <-timeout:
				done = true
			}
		}
		assert.Equal(t, 1, got)
	})

	t.Run("cancelled send gives both sends back", func(t *testing.T) {
		t.Parallel()
		q := newTestQueue(t, openTestDB(t))
		publish(t, q, "ns", "a")
		opts := ConsumeOptions{Limiter: hourly(t), KeyLimiter: hourly(t)}
		ctx, cancel := context.WithCancel(t.Context())
		first, err := q.Consume(ctx, opts, "ns")
		require.NoError(t, err)
		require.Eventually(t, func() bool {
			return inflightCount(q) == 1
		}, 2*time.Second, time.Millisecond)
		cancel()
		assertClosed(t, first)

		second, err := q.Consume(t.Context(), opts, "ns")
		require.NoError(t, err)
		assert.Equal(t, "ns/0", recv(t, second).ID)
	})

	t.Run("waiting on a full global cap stops on cancel and close", func(t *testing.T) {
		t.Parallel()
		q := newTestQueue(t, openTestDB(t))
		publish(t, q, "ns", "a", "b")
		opts := ConsumeOptions{Limiter: hourly(t)}
		ctx, cancel := context.WithCancel(t.Context())
		msgs, err := q.Consume(ctx, opts, "ns")
		require.NoError(t, err)
		recv(t, msgs)
		cancel()
		assertClosed(t, msgs)

		msgs, err = q.Consume(t.Context(), opts, "ns")
		require.NoError(t, err)
		assertNoMessage(t, msgs)
		require.NoError(t, q.Close())
		assertClosed(t, msgs)
	})

	t.Run("fifo order holds under parking", func(t *testing.T) {
		t.Parallel()
		q := newTestQueue(t, openTestDB(t))
		publish(t, q, "q.fifo", "a", "a", "a")
		msgs, err := q.Consume(t.Context(), ConsumeOptions{KeyLimiter: newLimiter(t, Limit{N: 1, Per: 40 * time.Millisecond})}, "q.fifo")
		require.NoError(t, err)
		start := time.Now()
		for i := range 3 {
			msg := recv(t, msgs)
			assert.Equal(t, fmt.Sprintf("q.fifo/%d", i), msg.ID)
			require.NoError(t, q.Ack(msg.ID))
		}
		assert.GreaterOrEqual(t, time.Since(start), 75*time.Millisecond)
	})
}

func TestNackAfter(t *testing.T) {
	t.Parallel()

	t.Run("redelivers after the delay without counting a retry", func(t *testing.T) {
		t.Parallel()
		q := newQueue(t, openTestDB(t), Options{
			Prefix:     "queue/",
			AckTimeout: time.Minute,
			MaxRetries: 1,
		})
		_, err := q.Publish(t.Context(), Message{Namespace: "ns"})
		require.NoError(t, err)
		msgs, err := q.Consume(t.Context(), ConsumeOptions{}, "ns")
		require.NoError(t, err)

		msg := recv(t, msgs)
		for range 3 {
			start := time.Now()
			require.NoError(t, q.NackAfter(msg.ID, 20*time.Millisecond))
			msg = recv(t, msgs)
			assert.GreaterOrEqual(t, time.Since(start), 19*time.Millisecond)
			assert.Equal(t, "ns/0", msg.ID, "never retired: retries unused")
		}
		v, ok := q.inflight.Load(msg.ID)
		require.True(t, ok)
		assert.Zero(t, v.(*delivery).count)
	})

	t.Run("blocks the key", func(t *testing.T) {
		t.Parallel()
		q := newTestQueue(t, openTestDB(t))
		for _, k := range []string{"a", "a", "b"} {
			_, err := q.Publish(t.Context(), Message{Namespace: "ns", Key: []byte(k)})
			require.NoError(t, err)
		}
		keys := newLimiter(t, Limit{N: 1000, Per: time.Second, Burst: 1000})
		msgs, err := q.Consume(t.Context(), ConsumeOptions{KeyLimiter: keys}, "ns")
		require.NoError(t, err)

		first := recv(t, msgs)
		require.Equal(t, "ns/0", first.ID)
		second := recv(t, msgs)
		require.Equal(t, "ns/1", second.ID)
		require.NoError(t, q.NackAfter(first.ID, time.Hour))
		require.NoError(t, q.Ack(second.ID))
		assert.Equal(t, "ns/2", recv(t, msgs).ID)
		assertNoMessage(t, msgs)
		wait, _ := keys.reserve(limKey{key: "a"})
		assert.Greater(t, wait, 59*time.Minute)
	})

	t.Run("errors", func(t *testing.T) {
		t.Parallel()
		q, err := NewQueue(openTestDB(t), Options{AckTimeout: time.Minute})
		require.NoError(t, err)
		require.ErrorIs(t, q.NackAfter("ns/0", -time.Second), ErrInvalidOptions)
		require.ErrorIs(t, q.NackAfter("ns/0", time.Second), ErrNotFound)
		require.NoError(t, q.Close())
		require.ErrorIs(t, q.NackAfter("ns/0", time.Second), ErrClosed)
	})

	t.Run("db closed", func(t *testing.T) {
		t.Parallel()
		db := openTestDB(t)
		q := newTestQueue(t, db)
		_, err := q.Publish(t.Context(), Message{Namespace: "ns"})
		require.NoError(t, err)
		c, _, err := q.claim("ns", nil)
		require.NoError(t, err)
		require.NoError(t, db.Close())
		require.ErrorIs(t, q.NackAfter(c.msg.ID, time.Second), levisdb.ErrClosed)
	})
}

func TestNamespacesLockIndependently(t *testing.T) {
	t.Parallel()
	q := newTestQueue(t, openTestDB(t))
	busy := q.state("busy")
	busy.mu.Lock()
	defer busy.mu.Unlock()

	_, err := q.Publish(t.Context(), Message{Namespace: "free"})
	require.NoError(t, err)
	msgs, err := q.Consume(t.Context(), ConsumeOptions{}, "free")
	require.NoError(t, err)
	require.NoError(t, q.Ack(recv(t, msgs).ID))
}

func TestConsumeWakesOnPublish(t *testing.T) {
	t.Parallel()
	q := newTestQueue(t, openTestDB(t))
	msgs, err := q.Consume(t.Context(), ConsumeOptions{}, "ns")
	require.NoError(t, err)
	assertNoMessage(t, msgs)

	_, err = q.Publish(t.Context(), Message{Namespace: "ns", Value: []byte("late")})
	require.NoError(t, err)
	assert.Equal(t, []byte("late"), recv(t, msgs).Value)
}

func TestRedelivery(t *testing.T) {
	t.Parallel()
	opts := Options{
		Prefix:       "queue/",
		AckTimeout:   30 * time.Millisecond,
		RetryBackoff: 20 * time.Millisecond,
	}

	t.Run("unacked message redelivers after timeout and backoff", func(t *testing.T) {
		t.Parallel()
		q := newQueue(t, openTestDB(t), opts)
		_, err := q.Publish(t.Context(), Message{Namespace: "ns", Value: []byte("v")})
		require.NoError(t, err)
		// The claim happens inside Consume, so it is no earlier than start; its
		// visibility time is truncated to whole milliseconds.
		start := time.Now()
		msgs, err := q.Consume(t.Context(), ConsumeOptions{}, "ns")
		require.NoError(t, err)

		first := recv(t, msgs)
		second := recv(t, msgs)
		assert.GreaterOrEqual(t, time.Since(start), opts.AckTimeout+opts.RetryBackoff-time.Millisecond)
		assert.Equal(t, first, second)
		assertStoredCount(t, q, "ns", 2)
	})

	t.Run("stale ack after redelivery deletes", func(t *testing.T) {
		t.Parallel()
		db := openTestDB(t)
		q := newQueue(t, db, opts)
		_, err := q.Publish(t.Context(), Message{Namespace: "ns"})
		require.NoError(t, err)
		msgs, err := q.Consume(t.Context(), ConsumeOptions{}, "ns")
		require.NoError(t, err)

		first := recv(t, msgs)
		recv(t, msgs)
		require.NoError(t, q.Ack(first.ID))
		assert.Zero(t, countKeys(t, db, "queue/\x00m/"))
		assert.Zero(t, countKeys(t, db, "queue/\x00v/"))
		assertNoMessage(t, msgs)
	})

	t.Run("in-flight message survives queue restart", func(t *testing.T) {
		t.Parallel()
		db := openTestDB(t)
		q1, err := NewQueue(db, opts)
		require.NoError(t, err)
		_, err = q1.Publish(t.Context(), Message{Namespace: "ns", Value: []byte("v")})
		require.NoError(t, err)
		msgs1, err := q1.Consume(t.Context(), ConsumeOptions{}, "ns")
		require.NoError(t, err)
		first := recv(t, msgs1)
		require.NoError(t, q1.Close())

		q2 := newQueue(t, db, opts)
		msgs2, err := q2.Consume(t.Context(), ConsumeOptions{}, "ns")
		require.NoError(t, err)
		again := recv(t, msgs2)
		assert.Equal(t, first, again)
		assertStoredCount(t, q2, "ns", 2)
	})

	t.Run("earliest of several namespaces wakes the consumer", func(t *testing.T) {
		t.Parallel()
		q := newQueue(t, openTestDB(t), opts)
		_, err := q.Publish(t.Context(), Message{Namespace: "a"})
		require.NoError(t, err)
		_, err = q.Publish(t.Context(), Message{Namespace: "b"})
		require.NoError(t, err)
		msgs, err := q.Consume(t.Context(), ConsumeOptions{}, "a", "b")
		require.NoError(t, err)
		assert.Equal(t, "a/0", recv(t, msgs).ID)
		assert.Equal(t, "b/0", recv(t, msgs).ID)
		require.NoError(t, q.Ack("b/0"))
		assert.Equal(t, "a/0", recv(t, msgs).ID)
	})
}

func TestAck(t *testing.T) {
	t.Parallel()

	t.Run("unknown id", func(t *testing.T) {
		t.Parallel()
		q := newTestQueue(t, openTestDB(t))
		require.ErrorIs(t, q.Ack("ns/0"), ErrNotFound)
		require.ErrorIs(t, q.Ack("garbage"), ErrNotFound)
	})

	t.Run("published but not delivered", func(t *testing.T) {
		t.Parallel()
		q := newTestQueue(t, openTestDB(t))
		_, err := q.Publish(t.Context(), Message{Namespace: "ns"})
		require.NoError(t, err)
		require.ErrorIs(t, q.Ack("ns/0"), ErrNotFound)
	})

	t.Run("double ack", func(t *testing.T) {
		t.Parallel()
		q := newTestQueue(t, openTestDB(t))
		_, err := q.Publish(t.Context(), Message{Namespace: "ns"})
		require.NoError(t, err)
		msgs, err := q.Consume(t.Context(), ConsumeOptions{}, "ns")
		require.NoError(t, err)
		msg := recv(t, msgs)
		require.NoError(t, q.Ack(msg.ID))
		require.ErrorIs(t, q.Ack(msg.ID), ErrNotFound)
	})

	t.Run("acked by another caller while waiting for the lock", func(t *testing.T) {
		t.Parallel()
		q := newTestQueue(t, openTestDB(t))
		_, err := q.Publish(t.Context(), Message{Namespace: "ns"})
		require.NoError(t, err)
		msgs, err := q.Consume(t.Context(), ConsumeOptions{}, "ns")
		require.NoError(t, err)
		msg := recv(t, msgs)

		st := q.state("ns")
		st.mu.Lock()
		errs := make(chan error, 1)
		go func() { errs <- q.Ack(msg.ID) }()
		// Give Ack time to find the message and block on the namespace lock.
		time.Sleep(10 * time.Millisecond)
		q.inflight.Delete(msg.ID)
		st.mu.Unlock()
		require.ErrorIs(t, <-errs, ErrNotFound)
	})

	t.Run("db closed", func(t *testing.T) {
		t.Parallel()
		db := openTestDB(t)
		q := newTestQueue(t, db)
		_, err := q.Publish(t.Context(), Message{Namespace: "ns"})
		require.NoError(t, err)
		msgs, err := q.Consume(t.Context(), ConsumeOptions{}, "ns")
		require.NoError(t, err)
		msg := recv(t, msgs)
		require.NoError(t, db.Close())
		require.ErrorIs(t, q.Ack(msg.ID), levisdb.ErrClosed)
	})
}

func TestNack(t *testing.T) {
	t.Parallel()
	opts := Options{
		Prefix:       "queue/",
		AckTimeout:   time.Minute,
		RetryBackoff: 20 * time.Millisecond,
	}

	t.Run("redelivers after backoff", func(t *testing.T) {
		t.Parallel()
		q := newQueue(t, openTestDB(t), opts)
		_, err := q.Publish(t.Context(), Message{Namespace: "ns", Value: []byte("v")})
		require.NoError(t, err)
		msgs, err := q.Consume(t.Context(), ConsumeOptions{}, "ns")
		require.NoError(t, err)

		first := recv(t, msgs)
		start := time.Now()
		require.NoError(t, q.Nack(first.ID))
		assert.Equal(t, uint64(1), storedCount(t, q, "ns"))

		second := recv(t, msgs)
		assert.GreaterOrEqual(t, time.Since(start), opts.RetryBackoff-time.Millisecond)
		assert.Equal(t, first, second)
		assertStoredCount(t, q, "ns", 2)
	})

	t.Run("zero backoff redelivers immediately", func(t *testing.T) {
		t.Parallel()
		q := newQueue(t, openTestDB(t), Options{Prefix: "queue/", AckTimeout: time.Minute})
		_, err := q.Publish(t.Context(), Message{Namespace: "ns"})
		require.NoError(t, err)
		msgs, err := q.Consume(t.Context(), ConsumeOptions{}, "ns")
		require.NoError(t, err)
		first := recv(t, msgs)
		require.NoError(t, q.Nack(first.ID))
		assert.Equal(t, first.ID, recv(t, msgs).ID)
	})

	t.Run("not in flight", func(t *testing.T) {
		t.Parallel()
		q := newQueue(t, openTestDB(t), opts)
		require.ErrorIs(t, q.Nack("ns/0"), ErrNotFound)

		_, err := q.Publish(t.Context(), Message{Namespace: "ns"})
		require.NoError(t, err)
		msgs, err := q.Consume(t.Context(), ConsumeOptions{}, "ns")
		require.NoError(t, err)
		msg := recv(t, msgs)
		require.NoError(t, q.Nack(msg.ID))
		require.ErrorIs(t, q.Nack(msg.ID), ErrNotFound)
		require.ErrorIs(t, q.Ack(msg.ID), ErrNotFound)

		msg = recv(t, msgs)
		require.NoError(t, q.Ack(msg.ID))
		require.ErrorIs(t, q.Nack(msg.ID), ErrNotFound)
	})

	t.Run("closed queue", func(t *testing.T) {
		t.Parallel()
		q, err := NewQueue(openTestDB(t), opts)
		require.NoError(t, err)
		require.NoError(t, q.Close())
		require.ErrorIs(t, q.Nack("ns/0"), ErrClosed)
	})

	t.Run("db closed", func(t *testing.T) {
		t.Parallel()
		db := openTestDB(t)
		q := newQueue(t, db, opts)
		_, err := q.Publish(t.Context(), Message{Namespace: "ns"})
		require.NoError(t, err)
		msgs, err := q.Consume(t.Context(), ConsumeOptions{}, "ns")
		require.NoError(t, err)
		msg := recv(t, msgs)
		require.NoError(t, db.Close())
		require.ErrorIs(t, q.Nack(msg.ID), levisdb.ErrClosed)
	})
}

func TestMaxRetries(t *testing.T) {
	t.Parallel()
	opts := func(maxRetries int, deadLetter bool) Options {
		return Options{
			Prefix:     "queue/",
			AckTimeout: 10 * time.Millisecond,
			MaxRetries: maxRetries,
			DeadLetter: deadLetter,
		}
	}

	t.Run("dead letter after last retry", func(t *testing.T) {
		t.Parallel()
		db := openTestDB(t)
		o := opts(2, true)
		o.AckTimeout = 100 * time.Millisecond // the dlq ack must beat the lease under -race
		q := newQueue(t, db, o)
		_, err := q.Publish(t.Context(), Message{Namespace: "ns", Key: []byte("chat-1"), Value: []byte("v")})
		require.NoError(t, err)
		msgs, err := q.Consume(t.Context(), ConsumeOptions{}, "ns")
		require.NoError(t, err)
		for range 3 {
			assert.Equal(t, "ns/0", recv(t, msgs).ID)
		}

		dlq, err := q.Consume(t.Context(), ConsumeOptions{}, "ns.dlq")
		require.NoError(t, err)
		assert.Equal(t, Message{
			ID:        "ns.dlq/0",
			Namespace: "ns.dlq",
			Key:       []byte("chat-1"),
			Value:     []byte("v"),
		}, recv(t, dlq))
		require.NoError(t, q.Ack("ns.dlq/0"))
		assertNoMessage(t, msgs)
		assert.Zero(t, countKeys(t, db, "queue/\x00m/"))
		require.ErrorIs(t, q.Ack("ns/0"), ErrNotFound)
	})

	t.Run("deleted after last retry without dead letter", func(t *testing.T) {
		t.Parallel()
		db := openTestDB(t)
		q := newQueue(t, db, opts(2, false))
		_, err := q.Publish(t.Context(), Message{Namespace: "ns"})
		require.NoError(t, err)
		msgs, err := q.Consume(t.Context(), ConsumeOptions{}, "ns", "ns.dlq")
		require.NoError(t, err)
		for range 3 {
			assert.Equal(t, "ns/0", recv(t, msgs).ID)
		}
		// The next claim after the last lease retires the message.
		require.Eventually(t, func() bool {
			return countKeys(t, db, "queue/\x00m/") == 0 && countKeys(t, db, "queue/\x00v/") == 0
		}, 2*time.Second, time.Millisecond)
		assertNoMessage(t, msgs)
		require.ErrorIs(t, q.Ack("ns/0"), ErrNotFound)
	})

	t.Run("nack counts as a delivery", func(t *testing.T) {
		t.Parallel()
		o := opts(1, true)
		o.AckTimeout = time.Minute
		q := newQueue(t, openTestDB(t), o)
		_, err := q.Publish(t.Context(), Message{Namespace: "ns"})
		require.NoError(t, err)
		msgs, err := q.Consume(t.Context(), ConsumeOptions{}, "ns", "ns.dlq")
		require.NoError(t, err)
		require.NoError(t, q.Nack(recv(t, msgs).ID))
		require.NoError(t, q.Nack(recv(t, msgs).ID))
		assert.Equal(t, "ns.dlq/0", recv(t, msgs).ID)
	})

	t.Run("zero retries forever", func(t *testing.T) {
		t.Parallel()
		q := newQueue(t, openTestDB(t), opts(0, true))
		_, err := q.Publish(t.Context(), Message{Namespace: "ns"})
		require.NoError(t, err)
		msgs, err := q.Consume(t.Context(), ConsumeOptions{}, "ns")
		require.NoError(t, err)
		for range 5 {
			assert.Equal(t, "ns/0", recv(t, msgs).ID)
		}
	})

	t.Run("dead letter namespace is never moved again", func(t *testing.T) {
		t.Parallel()
		q := newQueue(t, openTestDB(t), opts(1, true))
		_, err := q.Publish(t.Context(), Message{Namespace: "ns.dlq"})
		require.NoError(t, err)
		msgs, err := q.Consume(t.Context(), ConsumeOptions{}, "ns.dlq", "ns.dlq.dlq")
		require.NoError(t, err)
		for range 4 {
			assert.Equal(t, "ns.dlq/0", recv(t, msgs).ID)
		}
	})

	t.Run("dead letter offsets continue", func(t *testing.T) {
		t.Parallel()
		db := openTestDB(t)
		q1, err := NewQueue(db, opts(1, true))
		require.NoError(t, err)
		_, err = q1.Publish(t.Context(), Message{Namespace: "ns.dlq"})
		require.NoError(t, err)
		require.NoError(t, q1.Close())

		q2 := newQueue(t, db, opts(1, true))
		_, err = q2.Publish(t.Context(), Message{Namespace: "ns"})
		require.NoError(t, err)
		msgs, err := q2.Consume(t.Context(), ConsumeOptions{}, "ns")
		require.NoError(t, err)
		recv(t, msgs)
		recv(t, msgs)
		dlq, err := q2.Consume(t.Context(), ConsumeOptions{}, "ns.dlq")
		require.NoError(t, err)
		got := map[string]bool{}
		for len(got) < 2 {
			id := recv(t, dlq).ID
			// A 10ms AckTimeout can redeliver a message before its Ack; the
			// duplicate is already acked, so only the first sighting is acked.
			// An Ack that lost the lease fails, and the message comes back.
			if got[id] {
				continue
			}
			err := q2.Ack(id)
			if errors.Is(err, ErrNotFound) {
				continue
			}
			require.NoError(t, err)
			got[id] = true
		}
		assert.Equal(t, map[string]bool{"ns.dlq/0": true, "ns.dlq/1": true}, got)
	})
}

func TestAutoAck(t *testing.T) {
	t.Parallel()
	opts := Options{
		Prefix:     "queue/",
		AckTimeout: 10 * time.Millisecond,
		AutoAck:    true,
	}

	t.Run("deleted on delivery", func(t *testing.T) {
		t.Parallel()
		db := openTestDB(t)
		q := newQueue(t, db, opts)
		_, err := q.Publish(t.Context(), Message{Namespace: "ns", Value: []byte("v")})
		require.NoError(t, err)
		msgs, err := q.Consume(t.Context(), ConsumeOptions{}, "ns")
		require.NoError(t, err)

		msg := recv(t, msgs)
		assert.Equal(t, []byte("v"), msg.Value)
		require.Eventually(t, func() bool {
			return countKeys(t, db, "queue/\x00m/") == 0 && countKeys(t, db, "queue/\x00v/") == 0
		}, 2*time.Second, time.Millisecond)
		assertNoMessage(t, msgs)
		require.ErrorIs(t, q.Ack(msg.ID), ErrNotFound)
		require.ErrorIs(t, q.Nack(msg.ID), ErrNotFound)
	})

	t.Run("cancelled send keeps the message", func(t *testing.T) {
		t.Parallel()
		db := openTestDB(t)
		q := newQueue(t, db, opts)
		_, err := q.Publish(t.Context(), Message{Namespace: "ns"})
		require.NoError(t, err)

		ctx, cancel := context.WithCancel(t.Context())
		first, err := q.Consume(ctx, ConsumeOptions{}, "ns")
		require.NoError(t, err)
		require.Eventually(t, func() bool { return inflightCount(q) == 1 }, 2*time.Second, time.Millisecond, "message claimed")
		cancel()
		assertClosed(t, first)
		assert.Equal(t, uint64(0), storedCount(t, q, "ns"), "claim undone, not deleted")

		second, err := q.Consume(t.Context(), ConsumeOptions{}, "ns")
		require.NoError(t, err)
		assert.Equal(t, "ns/0", recv(t, second).ID)
	})

	t.Run("failed delete stops the consumer", func(t *testing.T) {
		t.Parallel()
		db := openTestDB(t)
		q := newQueue(t, db, Options{Prefix: "queue/", AckTimeout: time.Minute, AutoAck: true})
		_, err := q.Publish(t.Context(), Message{Namespace: "ns"})
		require.NoError(t, err)

		msgs, err := q.Consume(t.Context(), ConsumeOptions{}, "ns")
		require.NoError(t, err)
		require.Eventually(t, func() bool { return inflightCount(q) == 1 }, 2*time.Second, time.Millisecond, "message claimed")
		require.NoError(t, db.Close())
		recv(t, msgs)
		assertClosed(t, msgs)
	})
}

func TestTTL(t *testing.T) {
	t.Parallel()
	opts := Options{
		Prefix:       "queue/",
		AckTimeout:   10 * time.Millisecond,
		RetryBackoff: 0,
	}

	t.Run("past or current deadline rejected", func(t *testing.T) {
		t.Parallel()
		q := newQueue(t, openTestDB(t), opts)
		for _, exp := range []time.Time{time.Now(), time.Now().Add(-time.Hour)} {
			_, err := q.Publish(t.Context(), Message{Namespace: "ns", ExpiresAt: exp})
			require.ErrorIs(t, err, levisdb.ErrInvalidTTL)
		}
	})

	t.Run("retention sets the deadline rounded up", func(t *testing.T) {
		t.Parallel()
		o := opts
		o.Retention = time.Hour
		q := newQueue(t, openTestDB(t), o)
		before := time.Now()
		_, err := q.Publish(t.Context(), Message{Namespace: "ns"})
		require.NoError(t, err)
		msgs, err := q.Consume(t.Context(), ConsumeOptions{}, "ns")
		require.NoError(t, err)
		exp := recv(t, msgs).ExpiresAt
		assert.Zero(t, exp.Nanosecond())
		assert.False(t, exp.Before(before.Add(time.Hour)), "deadline %v is early", exp)
		assert.True(t, exp.Before(time.Now().Add(time.Hour+time.Second)), "deadline %v is late", exp)
	})

	t.Run("message deadline overrides retention", func(t *testing.T) {
		t.Parallel()
		o := opts
		o.Retention = time.Hour
		q := newQueue(t, openTestDB(t), o)
		want := time.Now().Add(10 * time.Minute).Truncate(time.Second).Add(time.Second)
		_, err := q.Publish(t.Context(), Message{Namespace: "ns", ExpiresAt: want.Add(-time.Millisecond)})
		require.NoError(t, err)
		msgs, err := q.Consume(t.Context(), ConsumeOptions{}, "ns")
		require.NoError(t, err)
		assert.True(t, want.Equal(recv(t, msgs).ExpiresAt))
	})

	t.Run("no deadline", func(t *testing.T) {
		t.Parallel()
		q := newQueue(t, openTestDB(t), opts)
		_, err := q.Publish(t.Context(), Message{Namespace: "ns"})
		require.NoError(t, err)
		msgs, err := q.Consume(t.Context(), ConsumeOptions{}, "ns")
		require.NoError(t, err)
		assert.True(t, recv(t, msgs).ExpiresAt.IsZero())
	})

	t.Run("deadline kept on redelivery, nack and dead letter", func(t *testing.T) {
		t.Parallel()
		o := opts
		o.MaxRetries = 2
		o.DeadLetter = true
		o.AckTimeout = 250 * time.Millisecond // the nack must beat the lease under -race
		q := newQueue(t, openTestDB(t), o)
		want := time.Now().Add(time.Hour).Truncate(time.Second)
		_, err := q.Publish(t.Context(), Message{Namespace: "ns", ExpiresAt: want})
		require.NoError(t, err)
		msgs, err := q.Consume(t.Context(), ConsumeOptions{}, "ns", "ns.dlq")
		require.NoError(t, err)

		first := recv(t, msgs)
		assert.True(t, want.Equal(first.ExpiresAt))
		require.NoError(t, q.Nack(first.ID))
		assert.True(t, want.Equal(recv(t, msgs).ExpiresAt), "after nack")
		assert.True(t, want.Equal(recv(t, msgs).ExpiresAt), "after timeout")
		dead := recv(t, msgs)
		assert.Equal(t, "ns.dlq/0", dead.ID)
		assert.True(t, want.Equal(dead.ExpiresAt), "after dead letter")
	})

	t.Run("expired message is never delivered", func(t *testing.T) {
		t.Parallel()
		db := openTestDB(t)
		q := newQueue(t, db, opts)
		exp := time.Now().Add(time.Second)
		_, err := q.Publish(t.Context(), Message{Namespace: "ns", ExpiresAt: exp})
		require.NoError(t, err)
		time.Sleep(time.Until(exp.Truncate(time.Second).Add(time.Second)))

		msgs, err := q.Consume(t.Context(), ConsumeOptions{}, "ns")
		require.NoError(t, err)
		assertNoMessage(t, msgs)
		assert.Zero(t, countKeys(t, db, "queue/\x00m/"))
		assert.Zero(t, countKeys(t, db, "queue/\x00v/"))
	})

	t.Run("nack after the deadline removes the message", func(t *testing.T) {
		t.Parallel()
		db := openTestDB(t)
		o := opts
		o.AckTimeout = time.Minute
		q := newQueue(t, db, o)
		exp := time.Now().Add(time.Second)
		_, err := q.Publish(t.Context(), Message{Namespace: "ns", ExpiresAt: exp})
		require.NoError(t, err)
		msgs, err := q.Consume(t.Context(), ConsumeOptions{}, "ns")
		require.NoError(t, err)
		msg := recv(t, msgs)
		time.Sleep(time.Until(exp.Truncate(time.Second).Add(time.Second)))

		require.NoError(t, q.Nack(msg.ID))
		require.ErrorIs(t, q.Ack(msg.ID), ErrNotFound)
		assertNoMessage(t, msgs)
		vk, _, err := q.head("ns")
		require.NoError(t, err)
		assert.Nil(t, vk)
	})
}

func TestNewQueueOptions(t *testing.T) {
	t.Parallel()
	db := openTestDB(t)

	for _, tc := range []struct {
		field string
		opts  Options
	}{
		{"AckTimeout", Options{}},
		{"AckTimeout", Options{AckTimeout: -time.Second}},
		{"AckTimeout", Options{AutoAck: true}},
		{"MaxRetries", Options{AckTimeout: time.Second, MaxRetries: -1}},
		{"RetryBackoff", Options{AckTimeout: time.Second, RetryBackoff: -time.Second}},
		{"Retention", Options{AckTimeout: time.Second, Retention: -time.Second}},
	} {
		_, err := NewQueue(db, tc.opts)
		require.ErrorIs(t, err, ErrInvalidOptions, "%+v", tc.opts)
		assert.Contains(t, err.Error(), tc.field)
	}

	q, err := NewQueue(db, Options{AckTimeout: time.Second})
	require.NoError(t, err)
	require.NoError(t, q.Close())
}

func TestConsumeCancel(t *testing.T) {
	t.Parallel()

	t.Run("closes channel", func(t *testing.T) {
		t.Parallel()
		q := newTestQueue(t, openTestDB(t))
		ctx, cancel := context.WithCancel(t.Context())
		msgs, err := q.Consume(ctx, ConsumeOptions{}, "ns")
		require.NoError(t, err)
		cancel()
		assertClosed(t, msgs)
	})

	t.Run("returns unsent message", func(t *testing.T) {
		t.Parallel()
		db := openTestDB(t)
		q := newTestQueue(t, db)
		_, err := q.Publish(t.Context(), Message{Namespace: "ns"})
		require.NoError(t, err)

		ctx, cancel := context.WithCancel(t.Context())
		first, err := q.Consume(ctx, ConsumeOptions{}, "ns")
		require.NoError(t, err)
		require.Eventually(t, func() bool {
			return inflightCount(q) == 1
		}, 2*time.Second, time.Millisecond)
		cancel()
		assertClosed(t, first)
		assert.Zero(t, inflightCount(q))

		second, err := q.Consume(t.Context(), ConsumeOptions{}, "ns")
		require.NoError(t, err)
		msg := recv(t, second)
		assert.Equal(t, "ns/0", msg.ID)
		v, ok := q.inflight.Load(msg.ID)
		require.True(t, ok)
		assert.Equal(t, uint64(0), v.(*delivery).count, "undone claim must not count as a receive")
	})

	t.Run("cancelled before claim", func(t *testing.T) {
		t.Parallel()
		q := newTestQueue(t, openTestDB(t))
		_, err := q.Publish(t.Context(), Message{Namespace: "ns"})
		require.NoError(t, err)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		msgs, err := q.Consume(ctx, ConsumeOptions{}, "ns")
		require.NoError(t, err)
		assertClosed(t, msgs)
	})
}

func TestConsumeStopsOnDBError(t *testing.T) {
	t.Parallel()
	db := openTestDB(t)
	q := newTestQueue(t, db)
	msgs, err := q.Consume(t.Context(), ConsumeOptions{}, "ns")
	require.NoError(t, err)
	require.NoError(t, db.Close())
	q.notify()
	assertClosed(t, msgs)
}

func TestClose(t *testing.T) {
	t.Parallel()
	q, err := NewQueue(openTestDB(t), Options{Prefix: "queue/", AckTimeout: time.Minute})
	require.NoError(t, err)
	_, err = q.Publish(t.Context(), Message{Namespace: "ns"})
	require.NoError(t, err)

	idle, err := q.Consume(t.Context(), ConsumeOptions{}, "other")
	require.NoError(t, err)
	blocked, err := q.Consume(t.Context(), ConsumeOptions{}, "ns")
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		return inflightCount(q) == 1
	}, 2*time.Second, time.Millisecond)

	require.NoError(t, q.Close())
	assertClosed(t, idle)
	assertClosed(t, blocked)

	_, err = q.Publish(t.Context(), Message{Namespace: "ns"})
	require.ErrorIs(t, err, ErrClosed)
	_, err = q.Consume(t.Context(), ConsumeOptions{}, "ns")
	require.ErrorIs(t, err, ErrClosed)
	require.ErrorIs(t, q.Ack("ns/0"), ErrClosed)
	require.ErrorIs(t, q.Close(), ErrClosed)
}

func TestInvalidNamespace(t *testing.T) {
	t.Parallel()
	q := newTestQueue(t, openTestDB(t))
	for _, ns := range []string{"", "a\x00b"} {
		_, err := q.Publish(t.Context(), Message{Namespace: ns})
		require.ErrorIs(t, err, ErrInvalidNamespace, "%q", ns)
		_, err = q.Consume(t.Context(), ConsumeOptions{}, "ok", ns)
		require.ErrorIs(t, err, ErrInvalidNamespace, "%q", ns)
	}
	_, err := q.Consume(t.Context(), ConsumeOptions{})
	require.ErrorIs(t, err, ErrInvalidNamespace)
}

func TestGroupID(t *testing.T) {
	t.Parallel()

	t.Run("round trip", func(t *testing.T) {
		t.Parallel()
		q := newTestQueue(t, openTestDB(t))
		_, err := q.Publish(t.Context(), Message{Namespace: "ns", Key: []byte("k"), GroupID: "chat-1", Value: []byte("v")})
		require.NoError(t, err)
		_, err = q.Publish(t.Context(), Message{Namespace: "ns"})
		require.NoError(t, err)
		msgs, err := q.Consume(t.Context(), ConsumeOptions{}, "ns")
		require.NoError(t, err)
		assert.Equal(t, Message{
			ID:        "ns/0",
			Namespace: "ns",
			Key:       []byte("k"),
			GroupID:   "chat-1",
			Value:     []byte("v"),
		}, recv(t, msgs))
		assert.Empty(t, recv(t, msgs).GroupID)
	})

	t.Run("kept on dead letter", func(t *testing.T) {
		t.Parallel()
		q := newQueue(t, openTestDB(t), Options{
			Prefix:     "queue/",
			AckTimeout: 10 * time.Millisecond,
			MaxRetries: 1,
			DeadLetter: true,
		})
		_, err := q.Publish(t.Context(), Message{Namespace: "ns", GroupID: "chat-1"})
		require.NoError(t, err)
		msgs, err := q.Consume(t.Context(), ConsumeOptions{}, "ns.dlq")
		require.NoError(t, err)
		src, err := q.Consume(t.Context(), ConsumeOptions{}, "ns")
		require.NoError(t, err)
		recv(t, src)
		recv(t, src)
		dead := recv(t, msgs)
		assert.Equal(t, "ns.dlq/0", dead.ID)
		assert.Equal(t, "chat-1", dead.GroupID)
	})
}

func TestFIFO(t *testing.T) {
	t.Parallel()
	opts := Options{
		Prefix:     "queue/",
		AckTimeout: 50 * time.Millisecond,
	}
	publish := func(t *testing.T, q *Queue, ns string, msgs ...Message) {
		t.Helper()
		for _, m := range msgs {
			m.Namespace = ns
			_, err := q.Publish(t.Context(), m)
			require.NoError(t, err)
		}
	}

	t.Run("one in flight per group, in order", func(t *testing.T) {
		t.Parallel()
		q := newQueue(t, openTestDB(t), opts)
		publish(t, q, "q.fifo", Message{GroupID: "g"}, Message{GroupID: "g"}, Message{GroupID: "g"})
		msgs, err := q.Consume(t.Context(), ConsumeOptions{}, "q.fifo")
		require.NoError(t, err)
		for i := range 3 {
			msg := recv(t, msgs)
			assert.Equal(t, fmt.Sprintf("q.fifo/%d", i), msg.ID)
			require.NoError(t, q.Ack(msg.ID))
		}
	})

	t.Run("successor waits for the first message", func(t *testing.T) {
		t.Parallel()
		o := opts
		o.AckTimeout = time.Minute
		q := newQueue(t, openTestDB(t), o)
		publish(t, q, "q.fifo", Message{GroupID: "g"}, Message{GroupID: "g"})
		msgs, err := q.Consume(t.Context(), ConsumeOptions{}, "q.fifo")
		require.NoError(t, err)
		assert.Equal(t, "q.fifo/0", recv(t, msgs).ID)
		assertNoMessage(t, msgs)
	})

	t.Run("groups are independent", func(t *testing.T) {
		t.Parallel()
		o := opts
		o.AckTimeout = time.Minute
		q := newQueue(t, openTestDB(t), o)
		publish(t, q, "q.fifo",
			Message{GroupID: "a"},
			Message{GroupID: "a"},
			Message{GroupID: "ab"},
			Message{GroupID: "same", Key: []byte("k1")},
			Message{GroupID: "same", Key: []byte("k2")},
			Message{Key: []byte("chat-1")},
			Message{Key: []byte("chat-1")},
			Message{Key: []byte("chat-2")},
			Message{},
			Message{},
		)
		msgs, err := q.Consume(t.Context(), ConsumeOptions{}, "q.fifo")
		require.NoError(t, err)
		got := map[string]bool{}
		for range 6 {
			got[recv(t, msgs).ID] = true
		}
		assertNoMessage(t, msgs)
		assert.Equal(t, map[string]bool{
			"q.fifo/0": true, // a
			"q.fifo/2": true, // ab
			"q.fifo/3": true, // same
			"q.fifo/5": true, // key chat-1
			"q.fifo/7": true, // key chat-2
			"q.fifo/8": true, // empty key
		}, got)
	})

	t.Run("standard namespace ignores groups", func(t *testing.T) {
		t.Parallel()
		o := opts
		o.AckTimeout = time.Minute
		q := newQueue(t, openTestDB(t), o)
		publish(t, q, "q", Message{GroupID: "g"}, Message{GroupID: "g"})
		msgs, err := q.Consume(t.Context(), ConsumeOptions{}, "q")
		require.NoError(t, err)
		assert.Equal(t, "q/0", recv(t, msgs).ID)
		assert.Equal(t, "q/1", recv(t, msgs).ID)
	})

	t.Run("timed out first message is redelivered before its successor", func(t *testing.T) {
		t.Parallel()
		q := newQueue(t, openTestDB(t), opts)
		publish(t, q, "q.fifo", Message{GroupID: "g"}, Message{GroupID: "g"})
		msgs, err := q.Consume(t.Context(), ConsumeOptions{}, "q.fifo")
		require.NoError(t, err)
		assert.Equal(t, "q.fifo/0", recv(t, msgs).ID)
		msg := recv(t, msgs)
		assert.Equal(t, "q.fifo/0", msg.ID)
		require.NoError(t, q.Ack(msg.ID))
		assert.Equal(t, "q.fifo/1", recv(t, msgs).ID)
	})

	t.Run("dead letter unblocks the group", func(t *testing.T) {
		t.Parallel()
		o := opts
		o.MaxRetries = 1
		o.DeadLetter = true
		q := newQueue(t, openTestDB(t), o)
		publish(t, q, "q.fifo", Message{GroupID: "g", Value: []byte("first")}, Message{GroupID: "g"})
		msgs, err := q.Consume(t.Context(), ConsumeOptions{}, "q.fifo")
		require.NoError(t, err)
		assert.Equal(t, "q.fifo/0", recv(t, msgs).ID)
		assert.Equal(t, "q.fifo/0", recv(t, msgs).ID)
		assert.Equal(t, "q.fifo/1", recv(t, msgs).ID)

		dlq, err := q.Consume(t.Context(), ConsumeOptions{}, "q.fifo.dlq")
		require.NoError(t, err)
		dead := recv(t, dlq)
		assert.Equal(t, []byte("first"), dead.Value)
		assert.Equal(t, "g", dead.GroupID)
	})

	t.Run("ack unblocks after parking", func(t *testing.T) {
		t.Parallel()
		db := openTestDB(t)
		q := newQueue(t, db, opts)
		publish(t, q, "q.fifo", Message{GroupID: "g"}, Message{GroupID: "g"})
		msgs, err := q.Consume(t.Context(), ConsumeOptions{}, "q.fifo")
		require.NoError(t, err)
		first := recv(t, msgs)
		require.NoError(t, q.Ack(first.ID))
		assert.Equal(t, "q.fifo/1", recv(t, msgs).ID)
		assert.Equal(t, 1, countKeys(t, db, "queue/\x00g/"))
	})

	t.Run("expired first message unblocks the group", func(t *testing.T) {
		t.Parallel()
		q := newQueue(t, openTestDB(t), opts)
		publish(t, q, "q.fifo",
			Message{GroupID: "g", ExpiresAt: time.Now().Add(time.Second)},
			Message{GroupID: "g"},
		)
		msgs, err := q.Consume(t.Context(), ConsumeOptions{}, "q.fifo")
		require.NoError(t, err)
		for {
			msg := recv(t, msgs)
			if msg.ID == "q.fifo/1" {
				break
			}
			require.Equal(t, "q.fifo/0", msg.ID, "successor delivered while the first is live")
		}
	})

	t.Run("order survives restart", func(t *testing.T) {
		t.Parallel()
		db := openTestDB(t)
		q1, err := NewQueue(db, opts)
		require.NoError(t, err)
		publish(t, q1, "q.fifo", Message{GroupID: "g"}, Message{GroupID: "g"})
		msgs1, err := q1.Consume(t.Context(), ConsumeOptions{}, "q.fifo")
		require.NoError(t, err)
		assert.Equal(t, "q.fifo/0", recv(t, msgs1).ID)
		require.NoError(t, q1.Close())

		q2 := newQueue(t, db, opts)
		msgs2, err := q2.Consume(t.Context(), ConsumeOptions{}, "q.fifo")
		require.NoError(t, err)
		assert.Equal(t, "q.fifo/0", recv(t, msgs2).ID)
	})
}

// TestFIFOPromotion uses a one-minute AckTimeout, so a successor that arrives
// within recv's two seconds can only have been promoted, not unparked.
func TestFIFOPromotion(t *testing.T) {
	t.Parallel()
	opts := Options{
		Prefix:     "queue/",
		AckTimeout: time.Minute,
	}
	publishPair := func(t *testing.T, q *Queue, first Message) {
		t.Helper()
		first.Namespace = "q.fifo"
		first.GroupID = "g"
		_, err := q.Publish(t.Context(), first)
		require.NoError(t, err)
		_, err = q.Publish(t.Context(), Message{Namespace: "q.fifo", GroupID: "g"})
		require.NoError(t, err)
	}

	t.Run("ack", func(t *testing.T) {
		t.Parallel()
		q := newQueue(t, openTestDB(t), opts)
		publishPair(t, q, Message{})
		msgs, err := q.Consume(t.Context(), ConsumeOptions{}, "q.fifo")
		require.NoError(t, err)
		require.NoError(t, q.Ack(recv(t, msgs).ID))
		assert.Equal(t, "q.fifo/1", recv(t, msgs).ID)
	})

	t.Run("auto ack", func(t *testing.T) {
		t.Parallel()
		o := opts
		o.AutoAck = true
		q := newQueue(t, openTestDB(t), o)
		publishPair(t, q, Message{})
		msgs, err := q.Consume(t.Context(), ConsumeOptions{}, "q.fifo")
		require.NoError(t, err)
		assert.Equal(t, "q.fifo/0", recv(t, msgs).ID)
		assert.Equal(t, "q.fifo/1", recv(t, msgs).ID)
	})

	t.Run("dead letter", func(t *testing.T) {
		t.Parallel()
		o := opts
		o.MaxRetries = 1
		o.DeadLetter = true
		q := newQueue(t, openTestDB(t), o)
		publishPair(t, q, Message{})
		msgs, err := q.Consume(t.Context(), ConsumeOptions{}, "q.fifo")
		require.NoError(t, err)
		require.NoError(t, q.Nack(recv(t, msgs).ID))
		require.NoError(t, q.Nack(recv(t, msgs).ID))
		assert.Equal(t, "q.fifo/1", recv(t, msgs).ID)
	})

	t.Run("expired", func(t *testing.T) {
		t.Parallel()
		q := newQueue(t, openTestDB(t), opts)
		exp := time.Now().Add(time.Second)
		publishPair(t, q, Message{ExpiresAt: exp})
		msgs, err := q.Consume(t.Context(), ConsumeOptions{}, "q.fifo")
		require.NoError(t, err)
		first := recv(t, msgs)
		time.Sleep(time.Until(exp.Truncate(time.Second).Add(time.Second)))
		require.NoError(t, q.Nack(first.ID))
		assert.Equal(t, "q.fifo/1", recv(t, msgs).ID)
	})

	t.Run("corrupt group entry", func(t *testing.T) {
		t.Parallel()
		db := openTestDB(t)
		q := newQueue(t, db, opts)
		publishPair(t, q, Message{})
		// claim directly: a consumer goroutine would park the successor and
		// overwrite the corrupt entry.
		c, _, err := q.claim("q.fifo", nil)
		require.NoError(t, err)
		next := q.groupKey("q.fifo", Message{GroupID: "g"}, 1)
		require.NoError(t, db.Put(levisdb.PutOptions{Key: next, Value: []byte{1}}))
		require.ErrorIs(t, q.Ack(c.msg.ID), errCorrupt)
	})

	// parkedSuccessor claims the first message of a pair and parks the second,
	// returning the first claim and the second's visibility key.
	parkedSuccessor := func(t *testing.T, q *Queue) (claimed, []byte) {
		t.Helper()
		publishPair(t, q, Message{})
		c, _, err := q.claim("q.fifo", nil)
		require.NoError(t, err)
		_, _, err = q.claim("q.fifo", nil)
		require.NoError(t, err)
		r, err := q.db.Get(q.groupKey("q.fifo", Message{GroupID: "g"}, 1))
		require.NoError(t, err)
		return c, q.visKey("q.fifo", int64(binary.BigEndian.Uint64(r.Value)), 1)
	}

	t.Run("successor visibility entry gone", func(t *testing.T) {
		t.Parallel()
		db := openTestDB(t)
		q := newQueue(t, db, opts)
		c, vk := parkedSuccessor(t, q)
		require.NoError(t, db.Delete(vk))
		require.NoError(t, q.Ack(c.msg.ID))
	})

	t.Run("corrupt successor receive count", func(t *testing.T) {
		t.Parallel()
		db := openTestDB(t)
		q := newQueue(t, db, opts)
		c, vk := parkedSuccessor(t, q)
		require.NoError(t, db.Put(levisdb.PutOptions{Key: vk, Value: []byte{0x80}}))
		require.ErrorIs(t, q.Ack(c.msg.ID), errCorrupt)
	})

	t.Run("group entry tracks visibility", func(t *testing.T) {
		t.Parallel()
		q := newQueue(t, openTestDB(t), opts)
		publishPair(t, q, Message{})
		msgs, err := q.Consume(t.Context(), ConsumeOptions{}, "q.fifo")
		require.NoError(t, err)
		msg := recv(t, msgs)

		st := q.state("q.fifo")
		st.mu.Lock()
		defer st.mu.Unlock()
		v, ok := q.inflight.Load(msg.ID)
		require.True(t, ok)
		d := v.(*delivery)
		r, err := q.db.Get(d.groupKey)
		require.NoError(t, err)
		visibleAt, _ := splitVisKey(d.visKey)
		assert.Equal(t, groupValue(visibleAt, groupOwn), r.Value)
	})
}

func TestDeduplication(t *testing.T) {
	t.Parallel()
	opts := Options{
		Prefix:     "queue/",
		AckTimeout: time.Minute,
	}
	// publishAll returns the next offset Publish reported for each message.
	publishAll := func(t *testing.T, q *Queue, msgs ...Message) []uint64 {
		t.Helper()
		got := make([]uint64, 0, len(msgs))
		for _, m := range msgs {
			next, err := q.Publish(t.Context(), m)
			require.NoError(t, err)
			got = append(got, next)
		}
		return got
	}

	t.Run("same id is stored once", func(t *testing.T) {
		t.Parallel()
		db := openTestDB(t)
		q := newQueue(t, db, opts)
		got := publishAll(t, q,
			Message{Namespace: "q.fifo", DeduplicationID: "x", Value: []byte("1")},
			Message{Namespace: "q.fifo", DeduplicationID: "x", Value: []byte("2")},
			Message{Namespace: "q.fifo", DeduplicationID: "y"},
		)
		assert.Equal(t, []uint64{1, 1, 2}, got)
		assert.Equal(t, 2, countKeys(t, db, "queue/\x00m/"))

		msgs, err := q.Consume(t.Context(), ConsumeOptions{}, "q.fifo")
		require.NoError(t, err)
		msg := recv(t, msgs)
		assert.Equal(t, "x", msg.DeduplicationID)
		assert.Equal(t, []byte("1"), msg.Value)
	})

	t.Run("content based", func(t *testing.T) {
		t.Parallel()
		o := opts
		o.ContentDeduplication = true
		db := openTestDB(t)
		q := newQueue(t, db, o)
		got := publishAll(t, q,
			Message{Namespace: "q.fifo", Key: []byte("k"), Value: []byte("v")},
			Message{Namespace: "q.fifo", Key: []byte("k"), Value: []byte("v")},
			Message{Namespace: "q.fifo", Key: []byte("k"), Value: []byte("w")},
			Message{Namespace: "q.fifo", Key: []byte("k"), Value: []byte("v"), DeduplicationID: "explicit"},
		)
		assert.Equal(t, []uint64{1, 1, 2, 3}, got)
		assert.Equal(t, 3, countKeys(t, db, "queue/\x00m/"))
	})

	t.Run("off without id or content option", func(t *testing.T) {
		t.Parallel()
		q := newQueue(t, openTestDB(t), opts)
		got := publishAll(t, q, Message{Namespace: "q.fifo"}, Message{Namespace: "q.fifo"})
		assert.Equal(t, []uint64{1, 2}, got)
	})

	t.Run("standard namespace ignores the id", func(t *testing.T) {
		t.Parallel()
		q := newQueue(t, openTestDB(t), opts)
		got := publishAll(t, q,
			Message{Namespace: "q", DeduplicationID: "x"},
			Message{Namespace: "q", DeduplicationID: "x"},
		)
		assert.Equal(t, []uint64{1, 2}, got)
		msgs, err := q.Consume(t.Context(), ConsumeOptions{}, "q")
		require.NoError(t, err)
		assert.Equal(t, "x", recv(t, msgs).DeduplicationID)
	})

	t.Run("holds after ack and restart", func(t *testing.T) {
		t.Parallel()
		db := openTestDB(t)
		q1, err := NewQueue(db, opts)
		require.NoError(t, err)
		publishAll(t, q1, Message{Namespace: "q.fifo", DeduplicationID: "x"})
		msgs, err := q1.Consume(t.Context(), ConsumeOptions{}, "q.fifo")
		require.NoError(t, err)
		require.NoError(t, q1.Ack(recv(t, msgs).ID))
		require.NoError(t, q1.Close())

		q2 := newQueue(t, db, opts)
		assert.Equal(t, []uint64{1}, publishAll(t, q2, Message{Namespace: "q.fifo", DeduplicationID: "x"}))
		assert.Zero(t, countKeys(t, db, "queue/\x00m/"))
	})

	t.Run("window is five minutes", func(t *testing.T) {
		t.Parallel()
		db := openTestDB(t)
		q := newQueue(t, db, opts)
		before := time.Now()
		publishAll(t, q, Message{Namespace: "q.fifo", DeduplicationID: "x"})
		digest := sha256.Sum256([]byte("ix")) // mode byte i: explicit ID
		r, err := db.Get(append(append(q.key("d", "q.fifo"), 0), digest[:]...))
		require.NoError(t, err)
		assert.GreaterOrEqual(t, r.ExpiresAt, before.Add(5*time.Minute).Unix())
		assert.LessOrEqual(t, r.ExpiresAt, time.Now().Add(5*time.Minute+time.Second).Unix())
	})

	t.Run("explicit id never matches content", func(t *testing.T) {
		t.Parallel()
		o := opts
		o.ContentDeduplication = true
		q := newQueue(t, openTestDB(t), o)
		// "\x01kv" is the old encoding of key "k" and value "v".
		got := publishAll(t, q,
			Message{Namespace: "q.fifo", DeduplicationID: "\x01kv", Value: []byte("other")},
			Message{Namespace: "q.fifo", Key: []byte("k"), Value: []byte("v")},
		)
		assert.Equal(t, []uint64{1, 2}, got)
	})

	t.Run("corrupt record", func(t *testing.T) {
		t.Parallel()
		db := openTestDB(t)
		q := newQueue(t, db, opts)
		digest := sha256.Sum256([]byte("ix"))
		require.NoError(t, db.Put(levisdb.PutOptions{
			Key:   append(append(q.key("d", "q.fifo"), 0), digest[:]...),
			Value: []byte{1},
		}))
		_, err := q.Publish(t.Context(), Message{Namespace: "q.fifo", DeduplicationID: "x"})
		require.ErrorIs(t, err, errCorrupt)
	})

	t.Run("corrupt next offset", func(t *testing.T) {
		t.Parallel()
		db := openTestDB(t)
		require.NoError(t, db.Put(levisdb.PutOptions{Key: []byte("queue/\x00n/q.fifo"), Value: []byte("x")}))
		q := newQueue(t, db, opts)
		_, err := q.Publish(t.Context(), Message{Namespace: "q.fifo", DeduplicationID: "x"})
		require.ErrorIs(t, err, errCorrupt)
	})

	t.Run("db closed", func(t *testing.T) {
		t.Parallel()
		db := openTestDB(t)
		q := newQueue(t, db, opts)
		require.NoError(t, db.Close())
		_, err := q.Publish(t.Context(), Message{Namespace: "q.fifo", DeduplicationID: "x"})
		require.ErrorIs(t, err, levisdb.ErrClosed)
	})
}

func TestNamespaces(t *testing.T) {
	t.Parallel()

	t.Run("lists every namespace ever published to, sorted", func(t *testing.T) {
		t.Parallel()
		db := openTestDB(t)
		q := newQueue(t, db, Options{
			Prefix:     "queue/",
			AckTimeout: 10 * time.Millisecond,
			MaxRetries: 1,
			DeadLetter: true,
		})
		other := newQueue(t, db, Options{Prefix: "other/", AckTimeout: time.Minute})

		got, err := q.Namespaces()
		require.NoError(t, err)
		assert.Empty(t, got)

		for _, ns := range []string{"b", "a.fifo", "c", "a"} {
			_, err := q.Publish(t.Context(), Message{Namespace: ns})
			require.NoError(t, err)
		}
		_, err = other.Publish(t.Context(), Message{Namespace: "x"})
		require.NoError(t, err)

		msgs, err := q.Consume(t.Context(), ConsumeOptions{}, "c")
		require.NoError(t, err)
		recv(t, msgs)
		recv(t, msgs)
		dlq, err := q.Consume(t.Context(), ConsumeOptions{}, "c.dlq")
		require.NoError(t, err)
		recv(t, dlq)

		got, err = q.Namespaces()
		require.NoError(t, err)
		assert.Equal(t, []string{"a", "a.fifo", "b", "c", "c.dlq"}, got)

		got, err = other.Namespaces()
		require.NoError(t, err)
		assert.Equal(t, []string{"x"}, got)
	})

	t.Run("closed queue", func(t *testing.T) {
		t.Parallel()
		q, err := NewQueue(openTestDB(t), Options{AckTimeout: time.Minute})
		require.NoError(t, err)
		require.NoError(t, q.Close())
		_, err = q.Namespaces()
		require.ErrorIs(t, err, ErrClosed)
	})

	t.Run("db closed", func(t *testing.T) {
		t.Parallel()
		db := openTestDB(t)
		q := newTestQueue(t, db)
		require.NoError(t, db.Close())
		_, err := q.Namespaces()
		require.ErrorIs(t, err, levisdb.ErrClosed)
	})
}

func TestPublishContext(t *testing.T) {
	t.Parallel()

	t.Run("cancelled before publish", func(t *testing.T) {
		t.Parallel()
		db := openTestDB(t)
		q := newTestQueue(t, db)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		_, err := q.Publish(ctx, Message{Namespace: "ns"})
		require.ErrorIs(t, err, context.Canceled)
		assert.Zero(t, countKeys(t, db, "queue/"))
	})

	t.Run("cancelled while waiting for the lock", func(t *testing.T) {
		t.Parallel()
		db := openTestDB(t)
		q := newTestQueue(t, db)
		ctx, cancel := context.WithCancel(t.Context())
		st := q.state("ns")
		st.mu.Lock()
		errs := make(chan error, 1)
		go func() {
			_, err := q.Publish(ctx, Message{Namespace: "ns"})
			errs <- err
		}()
		// Give Publish time to pass its first check and block on the namespace
		// lock, so the cancel is seen by the check under the lock.
		time.Sleep(10 * time.Millisecond)
		cancel()
		st.mu.Unlock()
		require.ErrorIs(t, <-errs, context.Canceled)
		assert.Zero(t, countKeys(t, db, "queue/"))
	})
}

func TestPublishDBError(t *testing.T) {
	t.Parallel()
	db := openTestDB(t)
	q := newTestQueue(t, db)
	require.NoError(t, db.Close())
	_, err := q.Publish(t.Context(), Message{Namespace: "ns"})
	require.ErrorIs(t, err, levisdb.ErrClosed)
}

func TestWriteFailures(t *testing.T) {
	t.Parallel()
	opts := Options{
		Prefix:     "queue/",
		AckTimeout: time.Minute,
		MaxRetries: 1,
	}
	publish := func(t *testing.T, q *Queue, msg Message) {
		t.Helper()
		_, err := q.Publish(t.Context(), msg)
		require.NoError(t, err)
	}
	claim := func(t *testing.T, q *Queue, ns string) claimed {
		t.Helper()
		c, _, err := q.claim(ns, nil)
		require.NoError(t, err)
		return c
	}

	for _, tc := range []struct {
		name  string
		ns    string
		setup func(t *testing.T, q *Queue)
	}{
		{"claim", "ns", func(t *testing.T, q *Queue) {
			publish(t, q, Message{Namespace: "ns"})
		}},
		{"drop orphan", "ns", func(t *testing.T, q *Queue) {
			require.NoError(t, q.db.Put(levisdb.PutOptions{Key: q.visKey("ns", 0, 99), Value: []byte{0}}))
		}},
		{"park fifo successor", "q.fifo", func(t *testing.T, q *Queue) {
			publish(t, q, Message{Namespace: "q.fifo", GroupID: "g"})
			publish(t, q, Message{Namespace: "q.fifo", GroupID: "g"})
			claim(t, q, "q.fifo")
			wakeFollower(t, q, "q.fifo", "g", 1)
		}},
		{"retire exhausted", "ns", func(t *testing.T, q *Queue) {
			publish(t, q, Message{Namespace: "ns"})
			for range 2 {
				require.NoError(t, q.Nack(claim(t, q, "ns").msg.ID))
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			q := readOnlyQueue(t, opts, func(q *Queue) { tc.setup(t, q) })
			_, _, err := q.claim(tc.ns, nil)
			require.ErrorIs(t, err, levisdb.ErrReadOnly)
		})
	}

	t.Run("park full key", func(t *testing.T) {
		t.Parallel()
		q := readOnlyQueue(t, opts, func(q *Queue) {
			publish(t, q, Message{Namespace: "ns", Key: []byte("a")})
		})
		keys := newLimiter(t, Limit{N: 1, Per: time.Hour})
		wait, _ := keys.reserve(limKey{key: "a"})
		require.Zero(t, wait)
		_, _, err := q.claim("ns", keys)
		require.ErrorIs(t, err, levisdb.ErrReadOnly)
	})

	t.Run("publish", func(t *testing.T) {
		t.Parallel()
		q := readOnlyQueue(t, opts, func(*Queue) {})
		_, err := q.Publish(t.Context(), Message{Namespace: "ns"})
		require.ErrorIs(t, err, levisdb.ErrReadOnly)
	})
}

func TestCorruptRecords(t *testing.T) {
	t.Parallel()

	t.Run("bad next offset", func(t *testing.T) {
		t.Parallel()
		db := openTestDB(t)
		require.NoError(t, db.Put(levisdb.PutOptions{Key: []byte("queue/\x00n/ns"), Value: []byte("x")}))
		q := newTestQueue(t, db)
		_, err := q.Publish(t.Context(), Message{Namespace: "ns"})
		require.ErrorIs(t, err, errCorrupt)
	})

	t.Run("orphan visibility entry is dropped", func(t *testing.T) {
		t.Parallel()
		db := openTestDB(t)
		q := newTestQueue(t, db)
		_, err := q.Publish(t.Context(), Message{Namespace: "ns", Value: []byte("kept")})
		require.NoError(t, err)
		require.NoError(t, db.Put(levisdb.PutOptions{Key: q.visKey("ns", 0, 99), Value: []byte{0}}))

		msgs, err := q.Consume(t.Context(), ConsumeOptions{}, "ns")
		require.NoError(t, err)
		assert.Equal(t, []byte("kept"), recv(t, msgs).Value)
		assert.Equal(t, 1, countKeys(t, db, "queue/\x00v/"))
	})

	for _, tc := range []struct {
		name  string
		key   func(q *Queue) []byte
		value []byte
	}{
		{"short visibility key", func(q *Queue) []byte { return q.visPrefix("ns") }, []byte{0}},
		{"bad receive count", func(q *Queue) []byte { return q.visKey("ns", 0, 0) }, []byte{0x80}},
		{"bad message record", func(q *Queue) []byte { return q.msgKey("ns", 0) }, []byte{0x05}},
		{"truncated group id", func(q *Queue) []byte { return q.msgKey("ns", 0) }, []byte{0x00, 0x05}},
		{"truncated deduplication id", func(q *Queue) []byte { return q.msgKey("ns", 0) }, []byte{0x00, 0x00}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			db := openTestDB(t)
			q := newTestQueue(t, db)
			_, err := q.Publish(t.Context(), Message{Namespace: "ns"})
			require.NoError(t, err)
			require.NoError(t, db.Put(levisdb.PutOptions{Key: tc.key(q), Value: tc.value}))

			_, _, err = q.claim("ns", nil)
			require.ErrorIs(t, err, errCorrupt)
		})
	}
}

func FuzzMessageCodec(f *testing.F) {
	f.Add([]byte("chat-1"), "group-1", "dedup-1", []byte("hello"))
	f.Add([]byte{}, "", "", []byte{})
	f.Add([]byte{0x80, 0x80}, "\x00", "\xff", []byte{0xff})
	f.Fuzz(func(t *testing.T, key []byte, group, dedup string, value []byte) {
		got, err := decodeMessage(encodeMessage(Message{
			Key:             key,
			GroupID:         group,
			DeduplicationID: dedup,
			Value:           value,
		}))
		require.NoError(t, err)
		assert.True(t, bytes.Equal(key, got.Key))
		assert.Equal(t, group, got.GroupID)
		assert.Equal(t, dedup, got.DeduplicationID)
		assert.True(t, bytes.Equal(value, got.Value))

		// Arbitrary stored bytes must decode or fail cleanly, never panic.
		_, _ = decodeMessage(key)
	})
}

func BenchmarkPublish(b *testing.B) {
	q := newTestQueue(b, openTestDB(b))
	msg := Message{Namespace: "ns", Key: []byte("chat-1"), Value: bytes.Repeat([]byte("v"), 128)}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := q.Publish(b.Context(), msg); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkPublishConsumeAck(b *testing.B) {
	q := newTestQueue(b, openTestDB(b))
	msgs, err := q.Consume(b.Context(), ConsumeOptions{}, "ns")
	require.NoError(b, err)
	msg := Message{Namespace: "ns", Key: []byte("chat-1"), Value: bytes.Repeat([]byte("v"), 128)}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := q.Publish(b.Context(), msg); err != nil {
			b.Fatal(err)
		}
		if err := q.Ack((<-msgs).ID); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkPublishConsumeAckParallel runs one namespace per goroutine.
func BenchmarkPublishConsumeAckParallel(b *testing.B) {
	q := newTestQueue(b, openTestDB(b))
	msg := Message{Key: []byte("chat-1"), Value: bytes.Repeat([]byte("v"), 128)}
	var next atomic.Int64
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		m := msg
		m.Namespace = fmt.Sprintf("ns%d", next.Add(1))
		msgs, err := q.Consume(b.Context(), ConsumeOptions{}, m.Namespace)
		if err != nil {
			b.Error(err)
			return
		}
		for pb.Next() {
			if _, err := q.Publish(b.Context(), m); err != nil {
				b.Error(err)
				return
			}
			if err := q.Ack((<-msgs).ID); err != nil {
				b.Error(err)
				return
			}
		}
	})
}

// untilNextSecond is an ExpiresAt about one second out, on a whole second so
// the stored deadline matches it exactly.
func untilNextSecond() time.Time {
	return time.Now().Truncate(time.Second).Add(2 * time.Second)
}

func TestUnreadConsumers(t *testing.T) {
	t.Parallel()

	t.Run("do not spend retries", func(t *testing.T) {
		t.Parallel()
		q := newQueue(t, openTestDB(t), Options{AckTimeout: 40 * time.Millisecond, MaxRetries: 1})
		_, err := q.Publish(t.Context(), Message{Namespace: "s"})
		require.NoError(t, err)
		for range 3 {
			_, err = q.Consume(t.Context(), ConsumeOptions{}, "s")
			require.NoError(t, err)
		}
		time.Sleep(300 * time.Millisecond)
		require.Equal(t, 1, countKeys(t, q.db, "\x00m/"), "no receiver has read the message")
	})

	t.Run("never hand out an expired message", func(t *testing.T) {
		t.Parallel()
		q := newTestQueue(t, openTestDB(t))
		exp := untilNextSecond()
		_, err := q.Publish(t.Context(), Message{Namespace: "s", ExpiresAt: exp})
		require.NoError(t, err)
		msgs, err := q.Consume(t.Context(), ConsumeOptions{}, "s")
		require.NoError(t, err)
		time.Sleep(time.Until(exp) + 50*time.Millisecond)
		assertNoMessage(t, msgs)
	})
}

func TestSupersededClaims(t *testing.T) {
	t.Parallel()

	t.Run("cancelling an obsolete fifo claim leaves the group usable", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		opts := Options{AckTimeout: 40 * time.Millisecond}
		q := newQueue(t, openDB(t, dir, false), opts)
		m := Message{Namespace: "s.fifo"}
		_, err := q.Publish(t.Context(), m)
		require.NoError(t, err)
		a, _, err := q.claim(m.Namespace, nil)
		require.NoError(t, err)
		time.Sleep(70 * time.Millisecond)
		b, _, err := q.claim(m.Namespace, nil)
		require.NoError(t, err)
		require.NoError(t, q.Ack(b.msg.ID))
		require.NoError(t, q.unclaim(a))
		require.NoError(t, q.Close())
		require.NoError(t, q.db.Close())

		q = newQueue(t, openDB(t, dir, false), opts)
		_, err = q.Publish(t.Context(), m)
		require.NoError(t, err)
		c, _, err := q.claim(m.Namespace, nil)
		require.NoError(t, err)
		require.Equal(t, "s.fifo/1", c.msg.ID)
	})

	t.Run("orphan group entries are repaired", func(t *testing.T) {
		t.Parallel()
		db := openTestDB(t)
		q := newTestQueue(t, db)
		orphan := q.groupKey("s.fifo", Message{GroupID: "g"}, 0)
		require.NoError(t, db.Put(levisdb.PutOptions{Key: orphan, Value: make([]byte, 8)}))
		require.NoError(t, db.Put(levisdb.PutOptions{Key: q.key("n", "s.fifo"), Value: binary.BigEndian.AppendUint64(nil, 1)}))
		_, err := q.Publish(t.Context(), Message{Namespace: "s.fifo", GroupID: "g"})
		require.NoError(t, err)
		c, _, err := q.claim("s.fifo", nil)
		require.NoError(t, err)
		assert.Equal(t, "s.fifo/1", c.msg.ID)
		assert.Equal(t, 1, countKeys(t, db, "queue/\x00g/"))
	})

	t.Run("parking a timed-out message ends its old delivery", func(t *testing.T) {
		t.Parallel()
		db := openTestDB(t)
		q := newQueue(t, db, Options{Prefix: "queue/", AckTimeout: 25 * time.Millisecond})
		keys := newLimiter(t, Limit{N: 1, Per: time.Hour})
		_, err := q.Publish(t.Context(), Message{Namespace: "s"})
		require.NoError(t, err)
		a, _, err := q.claim("s", keys)
		require.NoError(t, err)
		time.Sleep(40 * time.Millisecond)
		c, _, err := q.claim("s", keys)
		require.NoError(t, err)
		require.Nil(t, c.d, "parked, not claimed")
		require.ErrorIs(t, q.Nack(a.msg.ID), ErrNotFound)
		assert.Equal(t, 1, countKeys(t, db, "queue/\x00v/"))
	})

	t.Run("late ack of an expired fifo head keeps the successor hidden", func(t *testing.T) {
		t.Parallel()
		q := newTestQueue(t, openTestDB(t))
		exp := untilNextSecond()
		_, err := q.Publish(t.Context(), Message{Namespace: "s.fifo", GroupID: "g", ExpiresAt: exp})
		require.NoError(t, err)
		a, _, err := q.claim("s.fifo", nil)
		require.NoError(t, err)
		time.Sleep(time.Until(exp) + 50*time.Millisecond)
		_, err = q.Publish(t.Context(), Message{Namespace: "s.fifo", GroupID: "g"})
		require.NoError(t, err)
		b, _, err := q.claim("s.fifo", nil)
		require.NoError(t, err)
		require.Equal(t, "s.fifo/1", b.msg.ID)

		require.NoError(t, q.Ack(a.msg.ID))
		again, _, err := q.claim("s.fifo", nil)
		require.NoError(t, err)
		assert.Nil(t, again.d, "the in-flight successor stays hidden")
	})

	t.Run("expired deliveries are reaped", func(t *testing.T) {
		t.Parallel()
		q := newTestQueue(t, openTestDB(t))
		exp := untilNextSecond()
		_, err := q.Publish(t.Context(), Message{Namespace: "s", ExpiresAt: exp})
		require.NoError(t, err)
		_, _, err = q.claim("s", nil)
		require.NoError(t, err)
		require.Equal(t, 1, inflightCount(q))
		time.Sleep(time.Until(exp) + 50*time.Millisecond)
		q.nextReap.Store(0)
		_, _, err = q.claim("other", nil)
		require.NoError(t, err)
		assert.Zero(t, inflightCount(q))
	})

	t.Run("failed promotion deletes nothing", func(t *testing.T) {
		t.Parallel()
		db := openTestDB(t)
		q := newTestQueue(t, db)
		for range 2 {
			_, err := q.Publish(t.Context(), Message{Namespace: "s.fifo", GroupID: "g"})
			require.NoError(t, err)
		}
		c, _, err := q.claim("s.fifo", nil)
		require.NoError(t, err)
		next := q.groupKey("s.fifo", Message{GroupID: "g"}, 1)
		require.NoError(t, db.Put(levisdb.PutOptions{Key: next, Value: []byte{1}}))
		require.ErrorIs(t, q.Ack(c.msg.ID), errCorrupt)
		assert.Equal(t, 2, countKeys(t, db, "queue/\x00m/"))
		require.ErrorIs(t, q.Ack(c.msg.ID), errCorrupt, "still in flight")
	})
}

func TestFIFOExpiry(t *testing.T) {
	t.Parallel()
	q := newTestQueue(t, openTestDB(t))
	exp := untilNextSecond()
	_, err := q.Publish(t.Context(), Message{Namespace: "s.fifo", GroupID: "g", ExpiresAt: exp})
	require.NoError(t, err)
	_, err = q.Publish(t.Context(), Message{Namespace: "s.fifo", GroupID: "g"})
	require.NoError(t, err)
	_, _, err = q.claim("s.fifo", nil)
	require.NoError(t, err)

	time.Sleep(time.Until(exp) + 50*time.Millisecond)
	c, _, err := q.claim("s.fifo", nil)
	require.NoError(t, err)
	require.NotNil(t, c.d, "successor wakes when the head expires")
	assert.Equal(t, "s.fifo/1", c.msg.ID)
}

func TestFIFOFollowersStayParked(t *testing.T) {
	t.Parallel()
	db := openTestDB(t)
	q := newTestQueue(t, db)
	for range 101 {
		_, err := q.Publish(t.Context(), Message{Namespace: "s.fifo", GroupID: "a"})
		require.NoError(t, err)
	}
	_, err := q.Publish(t.Context(), Message{Namespace: "s.fifo", GroupID: "b"})
	require.NoError(t, err)

	first, _, err := q.claim("s.fifo", nil)
	require.NoError(t, err)
	require.Equal(t, "s.fifo/0", first.msg.ID)
	seq := db.LatestSeq()
	second, _, err := q.claim("s.fifo", nil)
	require.NoError(t, err)
	require.Equal(t, "s.fifo/101", second.msg.ID)
	assert.LessOrEqual(t, db.LatestSeq()-seq, uint64(3), "followers of a are not rewritten")
}

func TestStorageDeduplication(t *testing.T) {
	t.Parallel()
	opts := levisdb.DefaultOptions(t.TempDir())
	opts.NoSync = true
	opts.Deduplication = true
	db, err := levisdb.Open(opts)
	require.NoError(t, err)
	t.Cleanup(func() { db.Close() })
	q := newTestQueue(t, db)
	_, err = q.Publish(t.Context(), Message{Namespace: "s"})
	require.NoError(t, err)
	c, _, err := q.claim("s", nil)
	require.NoError(t, err)
	at, _ := splitVisKey(c.d.visKey)
	require.NoError(t, q.revisit(c.d, at, c.d.count+1, groupOwn))
	require.Equal(t, 1, countKeys(t, db, "queue/\x00v/"))
}

func TestCloseWaitsForOperations(t *testing.T) {
	t.Parallel()
	q, err := NewQueue(openTestDB(t), Options{AckTimeout: time.Minute})
	require.NoError(t, err)
	st := q.state("s")
	st.mu.Lock()
	published := make(chan error, 1)
	go func() {
		_, err := q.Publish(t.Context(), Message{Namespace: "s"})
		published <- err
	}()
	time.Sleep(10 * time.Millisecond)
	closed := make(chan struct{})
	go func() {
		_ = q.Close()
		close(closed)
	}()
	select {
	case <-closed:
		t.Fatal("Close returned while a publish was in progress")
	case <-time.After(50 * time.Millisecond):
	}
	st.mu.Unlock()
	require.NoError(t, <-published)
	<-closed
}

func TestPrefixIsolation(t *testing.T) {
	t.Parallel()
	db := openTestDB(t)
	empty := newQueue(t, db, Options{AckTimeout: time.Minute})
	nested := newQueue(t, db, Options{Prefix: "n/", AckTimeout: time.Minute})
	next := func(q *Queue, ns string) uint64 {
		t.Helper()
		n, err := q.Publish(t.Context(), Message{Namespace: ns})
		require.NoError(t, err)
		return n
	}
	assert.Equal(t, uint64(1), next(nested, "s"))
	assert.Equal(t, uint64(1), next(empty, "n/s"))
	assert.Equal(t, uint64(2), next(empty, "n/s"))
	assert.Equal(t, uint64(2), next(nested, "s"))

	_, err := NewQueue(db, Options{Prefix: "a\x00b", AckTimeout: time.Minute})
	require.ErrorIs(t, err, ErrInvalidOptions)
}

func TestConsumeOwnsNamespaces(t *testing.T) {
	t.Parallel()
	q := newTestQueue(t, openTestDB(t))
	for _, ns := range []string{"a", "b"} {
		_, err := q.Publish(t.Context(), Message{Namespace: ns})
		require.NoError(t, err)
	}
	names := []string{"a"}
	ch, err := q.Consume(t.Context(), ConsumeOptions{}, names...)
	require.NoError(t, err)
	names[0] = "b"
	require.Equal(t, "a", recv(t, ch).Namespace)
}

func TestDurationBounds(t *testing.T) {
	t.Parallel()
	_, err := NewQueue(openTestDB(t), Options{AckTimeout: math.MaxInt64, RetryBackoff: time.Second})
	require.ErrorIs(t, err, ErrInvalidOptions)

	q := newQueue(t, openTestDB(t), Options{AckTimeout: time.Microsecond})
	assert.Equal(t, int64(1), q.hideMs, "a sub-millisecond lease still hides")
	assert.Equal(t, minDormant.Milliseconds(), q.dormantMs)
}

func TestPublishCancelledBeforeWrite(t *testing.T) {
	t.Parallel()
	db := openTestDB(t)
	q := newTestQueue(t, db)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	st := q.state("s")
	st.mu.Lock()
	defer st.mu.Unlock()
	var b levisdb.Batch
	_, err := q.enqueue(ctx, &b, st, Message{Namespace: "s"}, 0)
	require.ErrorIs(t, err, context.Canceled)
	assert.Zero(t, countKeys(t, db, "queue/"))
}

func TestSharedLimiters(t *testing.T) {
	t.Parallel()

	t.Run("a refund wakes a waiting consumer", func(t *testing.T) {
		t.Parallel()
		q := newTestQueue(t, openTestDB(t))
		for _, ns := range []string{"a", "b"} {
			_, err := q.Publish(t.Context(), Message{Namespace: ns})
			require.NoError(t, err)
		}
		global := newLimiter(t, Limit{N: 1, Per: time.Hour})
		ctx, cancel := context.WithCancel(t.Context())
		_, err := q.Consume(ctx, ConsumeOptions{Limiter: global}, "a")
		require.NoError(t, err)
		require.Eventually(t, func() bool {
			return inflightCount(q) == 1
		}, 2*time.Second, time.Millisecond)
		b, err := q.Consume(t.Context(), ConsumeOptions{Limiter: global}, "b")
		require.NoError(t, err)
		assertNoMessage(t, b)
		cancel()
		assert.Equal(t, "b/0", recv(t, b).ID)
	})

	t.Run("one limiter for both caps does not block an empty key", func(t *testing.T) {
		t.Parallel()
		q := newTestQueue(t, openTestDB(t))
		_, err := q.Publish(t.Context(), Message{Namespace: "s"})
		require.NoError(t, err)
		l := newLimiter(t, Limit{N: 1, Per: time.Hour})
		msgs, err := q.Consume(t.Context(), ConsumeOptions{Limiter: l, KeyLimiter: l}, "s")
		require.NoError(t, err)
		assert.Equal(t, "s/0", recv(t, msgs).ID)
	})
}

func TestDecodedFieldsDoNotOverlap(t *testing.T) {
	t.Parallel()
	msg, err := decodeMessage(encodeMessage(Message{Key: []byte("k"), Value: []byte("hello")}))
	require.NoError(t, err)
	_ = append(msg.Key, "12345"...)
	assert.Equal(t, []byte("hello"), msg.Value)
}

// Regression tests from the litequeue defect recheck.

const fifo = "test.fifo"

func publishCheck(t *testing.T, q *Queue, ns string, expiry time.Time) {
	t.Helper()
	_, err := q.Publish(t.Context(), Message{Namespace: ns, ExpiresAt: expiry})
	require.NoError(t, err)
}

func claimCheck(t *testing.T, q *Queue) Message {
	t.Helper()
	c, _, err := q.claim(fifo, nil)
	require.NoError(t, err)
	return c.msg
}

func TestDeadLetterSurvivesExpiringSuccessor(t *testing.T) {
	t.Parallel()
	q := newQueue(t, openTestDB(t), Options{AckTimeout: time.Minute, MaxRetries: 1, DeadLetter: true})
	publishCheck(t, q, fifo, time.Time{})
	exp := time.Now().Truncate(time.Second).Add(3 * time.Second)
	publishCheck(t, q, fifo, exp)
	for range 2 {
		require.NoError(t, q.Nack(claimCheck(t, q).ID))
	}

	// Simulate contention in the destination after promotion is prepared.
	dlq := q.state("test.fifo.dlq")
	dlq.mu.Lock()
	done := make(chan error, 1)
	go func() { _, _, err := q.claim(fifo, nil); done <- err }()
	time.Sleep(time.Until(exp) + 20*time.Millisecond)
	dlq.mu.Unlock()
	require.NoError(t, <-done)
	require.Equal(t, 1, countKeys(t, q.db, "\x00m/"), "payload rows across both namespaces")
	c, _, err := q.claim("test.fifo.dlq", nil)
	require.NoError(t, err)
	require.Equal(t, "test.fifo.dlq/0", c.msg.ID)
}

func TestPromotionNearSuccessorExpiry(t *testing.T) {
	t.Parallel()
	q := newTestQueue(t, openTestDB(t))
	publishCheck(t, q, fifo, time.Time{})
	exp := time.Now().Truncate(time.Second).Add(2 * time.Second)
	publishCheck(t, q, fifo, exp)
	a := claimCheck(t, q)
	time.Sleep(time.Until(exp) - 750*time.Millisecond)
	require.NoError(t, q.Ack(a.ID))
	require.Equal(t, "test.fifo/1", claimCheck(t, q).ID)
}

func TestFollowerWakesByNewHeadExpiry(t *testing.T) {
	t.Parallel()
	q := newTestQueue(t, openTestDB(t))
	publishCheck(t, q, fifo, time.Time{})
	exp := time.Now().Truncate(time.Second).Add(3 * time.Second)
	publishCheck(t, q, fifo, exp)
	publishCheck(t, q, fifo, time.Time{})
	require.NoError(t, q.Ack(claimCheck(t, q).ID))
	require.Equal(t, "test.fifo/1", claimCheck(t, q).ID)
	time.Sleep(time.Until(exp) + 20*time.Millisecond)
	c, w, err := q.claim(fifo, nil)
	require.NoError(t, err)
	require.Equal(t, "test.fifo/2", c.msg.ID, "remaining delay %s", time.Until(time.UnixMilli(w)))
}

func TestLateAckKeepsSuccessorDelay(t *testing.T) {
	t.Parallel()
	q := newTestQueue(t, openTestDB(t))
	exp := time.Now().Truncate(time.Second).Add(2 * time.Second)
	publishCheck(t, q, fifo, exp)
	a := claimCheck(t, q)
	time.Sleep(time.Until(exp) + 20*time.Millisecond)
	publishCheck(t, q, fifo, time.Time{})
	b := claimCheck(t, q)
	require.NoError(t, q.NackAfter(b.ID, time.Hour))
	require.Empty(t, claimCheck(t, q).ID)
	if err := q.Ack(a.ID); err != nil {
		require.ErrorIs(t, err, ErrNotFound)
	}
	require.Empty(t, claimCheck(t, q).ID, "B must remain deferred")
}

func TestUnreadClaimsKeepRetries(t *testing.T) {
	q := newQueue(t, openTestDB(t), Options{AckTimeout: time.Millisecond, MaxRetries: 1})
	publishCheck(t, q, "s", time.Time{})
	for range 4 {
		_, err := q.Consume(t.Context(), ConsumeOptions{}, "s")
		require.NoError(t, err)
	}
	time.Sleep(200 * time.Millisecond)
	require.NoError(t, q.Close())
	_, err := q.db.Get(q.msgKey("s", 0))
	require.NoError(t, err, "no reader ever received a message")
}

func TestAckWithdrawsPendingSend(t *testing.T) {
	q := newQueue(t, openTestDB(t), Options{AckTimeout: 200 * time.Millisecond})
	publishCheck(t, q, fifo, time.Time{})
	publishCheck(t, q, fifo, time.Time{})
	ch, err := q.Consume(t.Context(), ConsumeOptions{}, fifo)
	require.NoError(t, err)
	a := recv(t, ch)
	require.Eventually(t, func() bool {
		v, ok := q.inflight.Load(a.ID)
		return ok && v.(*delivery).count == 1
	}, time.Second, time.Millisecond)
	require.NoError(t, q.Ack(a.ID))
	other, err := q.Consume(t.Context(), ConsumeOptions{}, fifo)
	require.NoError(t, err)
	require.Equal(t, "test.fifo/1", recv(t, other).ID)
	assertNoMessage(t, ch)
}

func TestCancelledSendsRefundBurst(t *testing.T) {
	q := newTestQueue(t, openTestDB(t))
	l := newLimiter(t, Limit{N: 1, Per: time.Hour, Burst: 2})
	a, cancel := context.WithCancel(t.Context())
	defer cancel()
	for i, ns := range []string{"a", "b"} {
		ctx := t.Context()
		if i == 0 {
			ctx = a
		}
		publishCheck(t, q, ns, time.Time{})
		_, err := q.Consume(ctx, ConsumeOptions{Limiter: l}, ns)
		require.NoError(t, err)
		require.Eventually(t, func() bool { return inflightCount(q) == i+1 }, time.Second, time.Millisecond)
	}
	cancel()
	require.Eventually(t, func() bool { return inflightCount(q) == 1 }, time.Second, time.Millisecond)
	require.NoError(t, q.Close())
	take(t, l, globalLim)
	take(t, l, globalLim)
}

func TestCancelledDuplicatePublish(t *testing.T) {
	q := newTestQueue(t, openTestDB(t))
	msg := Message{Namespace: fifo, DeduplicationID: "one"}
	_, err := q.Publish(t.Context(), msg)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	st := q.state(fifo)
	st.mu.Lock()
	done := make(chan error, 1)
	go func() { _, err := q.Publish(ctx, msg); done <- err }()
	time.Sleep(25 * time.Millisecond)
	cancel()
	st.mu.Unlock()
	require.ErrorIs(t, <-done, context.Canceled)
}

func TestRefundWakesParkedKey(t *testing.T) {
	q := newTestQueue(t, openTestDB(t))
	l := newLimiter(t, Limit{N: 1, Per: time.Hour})
	publishCheck(t, q, "a", time.Time{})
	publishCheck(t, q, "b", time.Time{})
	a, _, err := q.claim("a", l)
	require.NoError(t, err)
	b, _, err := q.claim("b", l)
	require.NoError(t, err)
	require.Nil(t, b.d)
	require.NoError(t, q.unclaim(a))
	b, at, err := q.claim("b", l)
	require.NoError(t, err)
	require.Equal(t, "b/0", b.msg.ID, "after refund, remaining delay %s", time.Until(time.UnixMilli(at)))
}

func TestGlobalSpacingUnderContention(t *testing.T) {
	q := newTestQueue(t, openTestDB(t))
	l := newLimiter(t, Limit{N: 1, Per: 100 * time.Millisecond})
	for range 2 {
		publishCheck(t, q, "s", time.Time{})
	}
	st := q.state("s")
	st.mu.Lock()
	ch, err := q.Consume(t.Context(), ConsumeOptions{Limiter: l}, "s")
	time.Sleep(175 * time.Millisecond)
	st.mu.Unlock()
	require.NoError(t, err)
	lease := func() int64 {
		v, ok := q.inflight.Load(recv(t, ch).ID)
		require.True(t, ok)
		return v.(*delivery).lease
	}
	first := lease()
	require.GreaterOrEqual(t, lease()-first, int64(99), "gap in claim timestamps, ms")
}

func TestDeadLetterPromotesLiveThirdMessage(t *testing.T) {
	t.Parallel()
	q := newQueue(t, openTestDB(t), Options{AckTimeout: time.Minute, MaxRetries: 1, DeadLetter: true})
	publishCheck(t, q, fifo, time.Time{})
	exp := time.Now().Truncate(time.Second).Add(3 * time.Second)
	publishCheck(t, q, fifo, exp)
	publishCheck(t, q, fifo, time.Time{})
	for range 2 {
		require.NoError(t, q.Nack(claimCheck(t, q).ID))
	}

	dlq := q.state("test.fifo.dlq")
	dlq.mu.Lock()
	done := make(chan claimed, 1)
	go func() {
		// Retires the first message, then claims the next one at the head.
		c, _, err := q.claim(fifo, nil)
		assert.NoError(t, err)
		done <- c
	}()
	time.Sleep(time.Until(exp) + 20*time.Millisecond)
	dlq.mu.Unlock()
	require.Equal(t, "test.fifo/2", (<-done).msg.ID, "the live third message heads the group")
	c, _, err := q.claim("test.fifo.dlq", nil)
	require.NoError(t, err)
	require.Equal(t, "test.fifo.dlq/0", c.msg.ID)
}

func TestFollowerWakeSurvivesReopen(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	db := openDB(t, dir, false)
	q, err := NewQueue(db, Options{Prefix: "queue/", AckTimeout: time.Minute})
	require.NoError(t, err)
	publishCheck(t, q, fifo, time.Time{})
	exp := time.Now().Truncate(time.Second).Add(3 * time.Second)
	publishCheck(t, q, fifo, exp)
	publishCheck(t, q, fifo, time.Time{})
	require.NoError(t, q.Ack(claimCheck(t, q).ID))
	require.Equal(t, "test.fifo/1", claimCheck(t, q).ID)
	require.NoError(t, q.Close())
	require.NoError(t, db.Close())

	q = newTestQueue(t, openDB(t, dir, false))
	time.Sleep(time.Until(exp) + 20*time.Millisecond)
	require.Equal(t, "test.fifo/2", claimCheck(t, q).ID)
}

func TestPendingSend(t *testing.T) {
	t.Parallel()
	d := &delivery{handover: &handover{withdraw: make(chan struct{}), done: make(chan struct{})}}
	assert.True(t, d.pending())
	close(d.handover.done)
	assert.False(t, d.pending())
	assert.False(t, (&delivery{}).pending(), "a claim handed over by its caller")
}

func TestLateReceiveRenewsLease(t *testing.T) {
	t.Parallel()
	q := newQueue(t, openTestDB(t), Options{AckTimeout: 50 * time.Millisecond})
	publishCheck(t, q, "s", time.Time{})
	msgs, err := q.Consume(t.Context(), ConsumeOptions{}, "s")
	require.NoError(t, err)
	time.Sleep(100 * time.Millisecond) // the unread send outlives its lease
	msg := recv(t, msgs)
	received := time.Now().UnixMilli()
	require.Eventually(t, func() bool {
		st := q.state("s")
		st.mu.Lock()
		defer st.mu.Unlock()
		v, ok := q.inflight.Load(msg.ID)
		if !ok {
			return false
		}
		at, _ := splitVisKey(v.(*delivery).visKey)
		return at >= received
	}, time.Second, time.Millisecond, "lease restarted at the handover")
	assert.Equal(t, uint64(1), storedCount(t, q, "s"))
}

func TestAutoAckRedeliveryDeletes(t *testing.T) {
	t.Parallel()
	db := openTestDB(t)
	q := newQueue(t, db, Options{Prefix: "queue/", AckTimeout: 10 * time.Millisecond, AutoAck: true})
	publishCheck(t, q, "s", time.Time{})
	c, _, err := q.claim("s", nil) // handed over by the caller, not yet deleted
	require.NoError(t, err)
	require.NotNil(t, c.d)
	time.Sleep(20 * time.Millisecond)
	again, _, err := q.claim("s", nil)
	require.NoError(t, err)
	assert.Nil(t, again.d, "a delivered auto-ack message is deleted, not redelivered")
	assert.Zero(t, countKeys(t, db, "queue/\x00m/"))
}

func TestExhaustedMessageExpiringDuringMove(t *testing.T) {
	t.Parallel()
	q := newQueue(t, openTestDB(t), Options{AckTimeout: time.Minute, MaxRetries: 1, DeadLetter: true})
	exp := time.Now().Truncate(time.Second).Add(2 * time.Second)
	publishCheck(t, q, fifo, exp)
	for range 2 {
		require.NoError(t, q.Nack(claimCheck(t, q).ID))
	}
	dlq := q.state("test.fifo.dlq")
	dlq.mu.Lock()
	done := make(chan error, 1)
	go func() { _, _, err := q.claim(fifo, nil); done <- err }()
	time.Sleep(time.Until(exp) + 20*time.Millisecond)
	dlq.mu.Unlock()
	require.NoError(t, <-done)
	assert.Zero(t, countKeys(t, q.db, "\x00m/"), "an expired message is removed, not moved")
}

func TestPromotionSkipsOrphans(t *testing.T) {
	t.Parallel()
	q := newTestQueue(t, openTestDB(t))
	// Before the followers' one-minute dormant bound, so it moves them.
	exp := time.Now().Add(10 * time.Second).Truncate(time.Second)
	// 0 heads the group; 1 and 3 lose their messages; 2 expires; 4 follows 2.
	for _, e := range []time.Time{{}, {}, exp, {}, {}} {
		publishCheck(t, q, fifo, e)
	}
	for _, off := range []uint64{1, 3} {
		require.NoError(t, q.db.Delete(q.msgKey(fifo, off)))
	}
	require.NoError(t, q.Ack(claimCheck(t, q).ID))
	assert.Equal(t, "test.fifo/2", claimCheck(t, q).ID)

	r, err := q.db.Get(q.groupKey(fifo, Message{}, 4))
	require.NoError(t, err)
	at, kind, err := splitGroupValue(r.Value)
	require.NoError(t, err)
	assert.Equal(t, exp.Unix()*1000, at, "the follower wakes when 2 expires")
	assert.Equal(t, groupDormant, kind)
	for _, off := range []uint64{1, 3} {
		_, err := q.db.Get(q.groupKey(fifo, Message{}, off))
		assert.ErrorIs(t, err, levisdb.ErrNotFound, "orphan group entry %d", off)
	}
}

func TestPendingClaimWakesWithoutLocking(t *testing.T) {
	t.Parallel()
	q := newQueue(t, openTestDB(t), Options{AckTimeout: 50 * time.Millisecond})
	l := newLimiter(t, Limit{N: 1, Per: time.Hour})
	opts := ConsumeOptions{KeyLimiter: l}
	publishCheck(t, q, "y", time.Time{})
	publishCheck(t, q, "x", time.Time{})
	first, _, err := q.claimFor("y", opts, true)
	require.NoError(t, err)
	go q.handOver(t.Context(), first, make(chan Message)) // never read
	parked, _, err := q.claim("x", l)
	require.NoError(t, err)
	require.Nil(t, parked.d)
	time.Sleep(60 * time.Millisecond) // the unread send outlives its lease

	x := q.state("x")
	x.mu.Lock()
	done := make(chan claimed, 1)
	go func() {
		// Takes the first send over, which wakes x, and returns a pending claim.
		c, _, err := q.claimFor("y", opts, true)
		assert.NoError(t, err)
		done <- c
	}()
	var c claimed
	select {
	case c = <-done:
	case <-time.After(2 * time.Second):
		x.mu.Unlock()
		t.Fatal("a pending claim waits for another namespace lock")
	}
	x.mu.Unlock()
	require.Equal(t, "y/0", c.msg.ID)
	close(c.d.handover.done)
	require.Eventually(t, func() bool {
		vk, _, err := q.head("x")
		at, _ := splitVisKey(vk)
		return err == nil && at <= time.Now().UnixMilli()
	}, time.Second, time.Millisecond, "x woken")
}

func TestLateHandoverKeepsFIFOSingle(t *testing.T) {
	t.Parallel()
	q := newQueue(t, openTestDB(t), Options{AckTimeout: 200 * time.Millisecond})
	publishCheck(t, q, fifo, time.Time{})
	a, err := q.Consume(t.Context(), ConsumeOptions{}, fifo)
	require.NoError(t, err)
	time.Sleep(220 * time.Millisecond)
	st := q.state(fifo)
	st.mu.Lock()
	b, err := q.Consume(t.Context(), ConsumeOptions{}, fifo)
	require.NoError(t, err)
	time.Sleep(50 * time.Millisecond) // b waits for the lock
	msg := recv(t, a)
	st.mu.Unlock()
	assert.Equal(t, "test.fifo/0", msg.ID)
	assertNoMessage(t, b)
}

func TestFollowerWakesPastExpiringFollower(t *testing.T) {
	t.Parallel()
	q := newTestQueue(t, openTestDB(t))
	exp := time.Now().Truncate(time.Second).Add(3 * time.Second)
	for _, e := range []time.Time{{}, exp, exp.Add(-time.Second), {}} {
		publishCheck(t, q, fifo, e)
	}
	require.NoError(t, q.Ack(claimCheck(t, q).ID))
	require.Equal(t, "test.fifo/1", claimCheck(t, q).ID)
	time.Sleep(time.Until(exp) + 20*time.Millisecond)
	c, w, err := q.claim(fifo, nil)
	require.NoError(t, err)
	require.Equal(t, "test.fifo/3", c.msg.ID, "remaining delay %s", time.Until(time.UnixMilli(w)))
}

func TestKeyParkingThawsOnReopen(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	db := openDB(t, dir, false)
	for _, ns := range []string{"s", fifo} {
		q, err := NewQueue(db, Options{AckTimeout: time.Minute})
		require.NoError(t, err)
		l := newLimiter(t, Limit{N: 1, Per: time.Hour})
		publishCheck(t, q, ns, time.Time{})
		_, err = q.Publish(t.Context(), Message{Namespace: ns, GroupID: "other"})
		require.NoError(t, err)
		a, _, err := q.claim(ns, l)
		require.NoError(t, err)
		require.NoError(t, q.Ack(a.msg.ID))
		parked, _, err := q.claim(ns, l)
		require.NoError(t, err)
		require.Nil(t, parked.d, "parked on the key")
		require.NoError(t, q.Close())
	}
	require.NoError(t, db.Close())

	q := newQueue(t, openDB(t, dir, false), Options{AckTimeout: time.Minute})
	for _, ns := range []string{"s", fifo} {
		l := newLimiter(t, Limit{N: 1, Per: time.Hour})
		c, w, err := q.claim(ns, l)
		require.NoError(t, err)
		require.NotNil(t, c.d, "%s: remaining delay %s", ns, time.Until(time.UnixMilli(w)))
	}
}

func TestSharedKeyLimiterWakesOtherQueue(t *testing.T) {
	t.Parallel()
	db := openTestDB(t)
	qa := newQueue(t, db, Options{Prefix: "a", AckTimeout: time.Minute})
	qb := newQueue(t, db, Options{Prefix: "b", AckTimeout: time.Minute})
	l := newLimiter(t, Limit{N: 1, Per: time.Hour})
	publishCheck(t, qa, "s", time.Time{})
	publishCheck(t, qb, "s", time.Time{})
	a, _, err := qa.claim("s", l)
	require.NoError(t, err)
	b, _, err := qb.claim("s", l)
	require.NoError(t, err)
	require.Nil(t, b.d)
	require.NoError(t, qa.unclaim(a))
	b, w, err := qb.claim("s", l)
	require.NoError(t, err)
	require.NotNil(t, b.d, "remaining delay %s", time.Until(time.UnixMilli(w)))
}

func TestLimitedRoundRobin(t *testing.T) {
	t.Parallel()
	q := newTestQueue(t, openTestDB(t))
	for range 5 {
		publishCheck(t, q, "a", time.Time{})
	}
	publishCheck(t, q, "b", time.Time{})
	l := newLimiter(t, Limit{N: 1, Per: 30 * time.Millisecond})
	msgs, err := q.Consume(t.Context(), ConsumeOptions{Limiter: l}, "a", "b")
	require.NoError(t, err)
	got := make([]string, 0, 3)
	for range 3 {
		got = append(got, recv(t, msgs).Namespace)
	}
	assert.Equal(t, []string{"a", "b", "a"}, got)
}

// crashChildEnv names the database a child process of TestCrashKeepsRetries
// claims from before it exits.
const crashChildEnv = "LITEQUEUE_CRASH_CHILD"

func TestCrashKeepsRetries(t *testing.T) {
	t.Parallel()
	opts := Options{AckTimeout: 100 * time.Millisecond, MaxRetries: 1}
	if dir := os.Getenv(crashChildEnv); dir != "" {
		o := levisdb.DefaultOptions(dir)
		o.NoSync = true // a process exit keeps the page cache; no fsync needed
		db, err := levisdb.Open(o)
		require.NoError(t, err)
		q, err := NewQueue(db, opts)
		require.NoError(t, err)
		_, err = q.Consume(context.Background(), ConsumeOptions{}, "s")
		require.NoError(t, err)
		require.Eventually(t, func() bool { return inflightCount(q) == 1 }, 2*time.Second, time.Millisecond)
		return // exit with an unread channel and no Close
	}
	dir := t.TempDir()
	db := openDB(t, dir, false)
	q := newQueue(t, db, opts)
	publishCheck(t, q, "s", time.Time{})
	require.NoError(t, q.Close())
	require.NoError(t, db.Close())
	for range 2 {
		cmd := exec.Command(os.Args[0], "-test.run=^TestCrashKeepsRetries$", "-test.timeout=5s")
		cmd.Env = append(os.Environ(), fmt.Sprintf("%s=%s", crashChildEnv, dir))
		output, err := cmd.CombinedOutput()
		require.NoError(t, err, string(output))
		time.Sleep(130 * time.Millisecond) // the lease ends
	}
	q = newQueue(t, openDB(t, dir, false), opts)
	assert.Zero(t, storedCount(t, q, "s"), "an unsent claim is no receive")
	c, _, err := q.claim("s", nil)
	require.NoError(t, err)
	require.Equal(t, "s/0", c.msg.ID)
}

func TestLateNackAfterActsForReceiver(t *testing.T) {
	q := newQueue(t, openTestDB(t), Options{AckTimeout: 80 * time.Millisecond, MaxRetries: 1})
	l1 := newLimiter(t, Limit{N: 1, Per: time.Millisecond})
	l2 := newLimiter(t, Limit{N: 1, Per: time.Millisecond})
	publishCheck(t, q, "s", time.Time{})
	ctx, cancel := context.WithCancel(t.Context())
	ch, err := q.Consume(ctx, ConsumeOptions{KeyLimiter: l1}, "s")
	require.NoError(t, err)
	a := recv(t, ch)
	cancel()
	assertClosed(t, ch)
	_, err = q.Consume(t.Context(), ConsumeOptions{KeyLimiter: l2}, "s")
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		v, ok := q.inflight.Load(a.ID)
		return ok && v.(*delivery).pending() && v.(*delivery).count == 1
	}, time.Second, time.Millisecond)
	require.NoError(t, q.NackAfter(a.ID, time.Hour))
	require.NoError(t, q.Close())
	assert.Greater(t, waitFor(l1, limKey{}), 59*time.Minute, "the receiver's key waits")
	assert.Zero(t, waitFor(l2, limKey{}), "the pending claim's key is free")
	assert.Zero(t, storedCount(t, q, "s"), "a deferred delivery is no retry")
}

func TestUnreceivedSettleNotFound(t *testing.T) {
	t.Parallel()
	q := newTestQueue(t, openTestDB(t))
	publishCheck(t, q, "s", time.Time{})
	_, err := q.Consume(t.Context(), ConsumeOptions{}, "s")
	require.NoError(t, err)
	require.Eventually(t, func() bool { return inflightCount(q) == 1 }, time.Second, time.Millisecond)
	require.ErrorIs(t, q.Ack("s/0"), ErrNotFound, "nobody received it")
	_, err = q.db.Get(q.msgKey("s", 0))
	require.NoError(t, err, "the message stays")
}

func TestFollowerWakesAfterSuccessiveExpiries(t *testing.T) {
	t.Parallel()
	q := newTestQueue(t, openTestDB(t))
	exp := time.Now().Truncate(time.Second).Add(2 * time.Second)
	for _, e := range []time.Time{{}, exp, exp.Add(time.Second), {}} {
		publishCheck(t, q, fifo, e)
	}
	require.NoError(t, q.Ack(claimCheck(t, q).ID))
	require.Equal(t, "test.fifo/1", claimCheck(t, q).ID)
	// No claim between the two expiries.
	time.Sleep(time.Until(exp.Add(time.Second)) + 20*time.Millisecond)
	c, w, err := q.claim(fifo, nil)
	require.NoError(t, err)
	require.Equal(t, "test.fifo/3", c.msg.ID, "remaining delay %v", time.Until(time.UnixMilli(w)))
}

func TestCloseForgetsParkedMessages(t *testing.T) {
	db := openTestDB(t)
	l := newLimiter(t, Limit{N: 1, Per: time.Hour})
	take(t, l, limKey{})
	for range 5 {
		q := newTestQueue(t, db)
		publishCheck(t, q, "s", time.Time{})
		c, _, err := q.claim("s", l)
		require.NoError(t, err)
		require.Nil(t, c.d)
		require.NotEmpty(t, l.parked[limKey{}])
		require.NoError(t, q.Close())
	}
	assert.Empty(t, l.parked, "no waiter outlives its queue")
}

func TestThawRejectsMalformedKey(t *testing.T) {
	t.Parallel()
	q := newQueue(t, openTestDB(t), Options{AckTimeout: time.Minute})
	bad := append(q.visPrefix("s"), 0xff)
	require.NoError(t, q.db.Put(levisdb.PutOptions{Key: bad, Value: visValue(0, keyParked)}))
	require.NotPanics(t, func() {
		_, _, err := q.claim("s", nil)
		require.ErrorIs(t, err, errCorrupt)
	})
}

func TestRefundDuringParkingWakes(t *testing.T) {
	q := newTestQueue(t, openTestDB(t))
	l := newLimiter(t, Limit{N: 1, Per: time.Hour})
	publishCheck(t, q, "a", time.Time{})
	a, _, err := q.claim("a", l)
	require.NoError(t, err)
	// A large group ID lengthens the parking write.
	_, err = q.Publish(t.Context(), Message{Namespace: fifo, GroupID: strings.Repeat("x", 256<<10)})
	require.NoError(t, err)
	st := q.state(fifo)
	l.mu.Lock()
	done := make(chan error, 1)
	go func() {
		_, _, err := q.claim(fifo, l)
		done <- err
	}()
	until := time.Now().Add(time.Second)
	for st.mu.TryLock() {
		st.mu.Unlock()
		if time.Now().After(until) {
			l.mu.Unlock()
			t.Fatal("no claim started")
		}
		time.Sleep(100 * time.Microsecond)
	}
	time.Sleep(30 * time.Millisecond)
	l.mu.Unlock()
	require.NoError(t, q.unclaim(a))
	require.NoError(t, <-done)
	l.mu.Lock()
	active := len(l.slots[limKey{}])
	l.mu.Unlock()
	if active != 0 {
		t.Skip("the claim got the refunded send before parking")
	}
	c, w, err := q.claim(fifo, l)
	require.NoError(t, err)
	require.Equal(t, "test.fifo/0", c.msg.ID, "wait %v", time.Until(time.UnixMilli(w)))
}

func TestExpiredHandoverNotSent(t *testing.T) {
	t.Parallel()
	q := newTestQueue(t, openTestDB(t))
	l := newLimiter(t, Limit{N: 1, Per: time.Hour, Burst: 32})
	exp := time.Now().Truncate(time.Second).Add(2 * time.Second)
	claims := make([]claimed, 0, 32)
	for i := range 32 {
		ns := fmt.Sprint(i)
		publishCheck(t, q, ns, exp)
		c, _, err := q.claimFor(ns, ConsumeOptions{Limiter: l}, true)
		require.NoError(t, err)
		require.NotNil(t, c.d)
		claims = append(claims, c)
	}
	out := make(chan Message)
	count := make(chan int, 1)
	go func() {
		n := 0
		for range out {
			n++
		}
		count <- n
	}()
	time.Sleep(time.Until(exp) + 20*time.Millisecond)
	for _, c := range claims {
		q.handOver(t.Context(), c, out)
	}
	close(out)
	require.Zero(t, <-count, "delivered after expiry")
	for range 32 {
		take(t, l, globalLim) // every unsent claim gave its send back
	}
}

func TestReapLeavesUnsentRefundToOwner(t *testing.T) {
	t.Parallel()
	q := newTestQueue(t, openTestDB(t))
	global := newLimiter(t, Limit{N: 1, Per: time.Hour})
	keys := newLimiter(t, Limit{N: 1, Per: time.Hour})
	exp := time.Now().Truncate(time.Second).Add(2 * time.Second)
	publishCheck(t, q, "a", exp)
	publishCheck(t, q, "b", time.Time{})
	ch, err := q.Consume(t.Context(), ConsumeOptions{Limiter: global, KeyLimiter: keys}, "a")
	require.NoError(t, err)
	require.Eventually(t, func() bool { return inflightCount(q) == 1 }, time.Second, time.Millisecond)
	v, _ := q.inflight.Load("a/0")
	h := v.(*delivery).handover
	_, _, err = q.claim("b", keys)
	require.NoError(t, err)
	st := q.state("a")
	st.mu.Lock()
	func() {
		defer st.mu.Unlock()
		<-h.done            // expiry resolves the unread send before unclaim locks a
		q.nextReap.Store(0) // make the periodic sweep due
		_, _, err = q.claim("other", nil)
		require.NoError(t, err)
	}()
	require.NoError(t, q.Close())
	assertClosed(t, ch)
	assert.Zero(t, waitFor(global, globalLim))
	assert.Zero(t, waitFor(keys, limKey{}))
	vk, _, err := q.head("b")
	require.NoError(t, err)
	require.NotNil(t, vk)
	at, _ := splitVisKey(vk)
	assert.LessOrEqual(t, at, time.Now().UnixMilli(), "b woken")
}

func TestLimitedNamespaceKeepsTurn(t *testing.T) {
	q := newTestQueue(t, openTestDB(t))
	l := newLimiter(t, Limit{N: 1, Per: 200 * time.Millisecond})
	for _, ns := range []string{"a", "b", "c"} {
		publishCheck(t, q, ns, time.Time{})
	}
	b, c := q.state("b"), q.state("c")
	c.mu.Lock()
	ch, err := q.Consume(t.Context(), ConsumeOptions{Limiter: l}, "a", "b", "c")
	func() {
		defer c.mu.Unlock()
		require.NoError(t, err)
		require.Equal(t, "a", recv(t, ch).Namespace)
		require.Eventually(t, func() bool {
			b.mu.Lock()
			defer b.mu.Unlock()
			return b.thawed
		}, time.Second, time.Millisecond)
		time.Sleep(250 * time.Millisecond) // the interval passes while c is locked
	}()
	require.Equal(t, "b", recv(t, ch).Namespace)
}

func TestLateReceiptLeaseFromReceipt(t *testing.T) {
	q := newQueue(t, openTestDB(t), Options{AckTimeout: 150 * time.Millisecond})
	publishCheck(t, q, "s", time.Time{})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	ch, err := q.Consume(ctx, ConsumeOptions{}, "s")
	require.NoError(t, err)
	require.Eventually(t, func() bool { return inflightCount(q) == 1 }, time.Second, time.Millisecond)
	v, _ := q.inflight.Load("s/0")
	d := v.(*delivery)
	time.Sleep(time.Until(time.UnixMilli(d.lease)) + 10*time.Millisecond)
	st := q.state("s")
	st.mu.Lock()
	func() {
		defer st.mu.Unlock()
		require.Equal(t, "s/0", recv(t, ch).ID)
		<-d.handover.done
		cancel()
		time.Sleep(250 * time.Millisecond) // confirm waits past the renewed lease
	}()
	assertClosed(t, ch)
	c, w, err := q.claim("s", nil)
	require.NoError(t, err)
	require.Equal(t, "s/0", c.msg.ID, "still hidden %v", time.Until(time.UnixMilli(w)))
}

func TestGlobalSpacingUnderLimiterContention(t *testing.T) {
	q := newTestQueue(t, openTestDB(t))
	l := newLimiter(t, Limit{N: 1, Per: 150 * time.Millisecond})
	for range 2 {
		publishCheck(t, q, "s", time.Time{})
	}
	st := q.state("s")
	opts := ConsumeOptions{Limiter: l}
	l.mu.Lock()
	first := make(chan claimed, 1)
	go func() {
		c, _, _ := q.claimFor("s", opts, false)
		first <- c
	}()
	func() {
		defer l.mu.Unlock()
		require.Eventually(t, func() bool {
			if !st.mu.TryLock() {
				return true
			}
			st.mu.Unlock()
			return false
		}, time.Second, time.Millisecond)
		time.Sleep(240 * time.Millisecond) // the claim waits for the limiter
	}()
	a := <-first
	require.NotNil(t, a.d)
	b, _, err := q.claimFor("s", opts, false)
	require.NoError(t, err)
	if b.d != nil {
		require.GreaterOrEqual(t, b.d.lease-a.d.lease, int64(149), "gap between claims in ms")
	}
}

func TestQueueReleasesIdleLimiters(t *testing.T) {
	q := newTestQueue(t, openTestDB(t))
	for range 20 {
		l := newLimiter(t, Limit{N: 1, Per: time.Hour})
		for _, ns := range []string{"a", "b"} {
			publishCheck(t, q, ns, time.Time{})
		}
		ctxA, cancelA := context.WithCancel(t.Context())
		a, err := q.Consume(ctxA, ConsumeOptions{KeyLimiter: l}, "a")
		require.NoError(t, err)
		require.Eventually(t, func() bool { return inflightCount(q) == 1 }, time.Second, time.Millisecond)
		ctxB, cancelB := context.WithCancel(t.Context())
		b, err := q.Consume(ctxB, ConsumeOptions{KeyLimiter: l}, "b")
		require.NoError(t, err)
		require.Eventually(t, func() bool {
			l.mu.Lock()
			defer l.mu.Unlock()
			return len(l.parked) > 0
		}, time.Second, time.Millisecond)
		cancelB()
		assertClosed(t, b)
		cancelA()
		require.Eventually(t, func() bool { return inflightCount(q) == 0 }, time.Second, time.Millisecond)
		assertClosed(t, a)
		for _, ns := range []string{"a", "b"} {
			c, _, err := q.claim(ns, nil)
			require.NoError(t, err)
			require.NoError(t, q.Ack(c.msg.ID))
		}
		require.Empty(t, l.parked)
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	assert.Empty(t, q.limiters, "no message waits on any limiter")
}

func TestCancelledConsumerSendsNothing(t *testing.T) {
	q := newQueue(t, openTestDB(t), Options{AckTimeout: time.Minute, AutoAck: true})
	l := newLimiter(t, Limit{N: 1, Per: time.Millisecond})
	n := 0
	for i := range 32 {
		ns := fmt.Sprint(i)
		publishCheck(t, q, ns, time.Time{})
		st := q.state(ns)
		ctx, cancel := context.WithCancel(t.Context())
		l.mu.Lock()
		ch, err := q.Consume(ctx, ConsumeOptions{KeyLimiter: l}, ns)
		func() {
			defer l.mu.Unlock()
			defer cancel()
			require.NoError(t, err)
			require.Eventually(t, func() bool {
				if !st.mu.TryLock() {
					return true
				}
				st.mu.Unlock()
				return false
			}, time.Second, time.Millisecond)
			cancel() // before the claim, blocked on the limiter, finishes
			time.Sleep(time.Millisecond)
		}()
		for range ch {
			n++
		}
	}
	assert.Zero(t, n, "received and auto-acked after cancellation")
	assert.Equal(t, 32, countKeys(t, q.db, "\x00m/"), "every message kept")
}

func TestFailedConfirmStopsConsumer(t *testing.T) {
	t.Parallel()
	db := openTestDB(t)
	q := newTestQueue(t, db)
	publishCheck(t, q, "s", time.Time{})
	ch, err := q.Consume(t.Context(), ConsumeOptions{}, "s")
	require.NoError(t, err)
	require.Eventually(t, func() bool { return inflightCount(q) == 1 }, time.Second, time.Millisecond)
	require.NoError(t, db.Close()) // the receipt cannot be stored
	require.Equal(t, "s/0", recv(t, ch).ID)
	assertClosed(t, ch)
}

func TestWithdrawnSendNotOffered(t *testing.T) {
	q := newQueue(t, openTestDB(t), Options{AckTimeout: 30 * time.Millisecond})
	for i := range 32 {
		ns := fmt.Sprint(i)
		publishCheck(t, q, ns, time.Time{})
		a, _, err := q.claim(ns, nil)
		require.NoError(t, err)
		require.NotNil(t, a.d)
	}
	time.Sleep(40 * time.Millisecond) // every lease ends
	out := make(chan Message)
	count := make(chan int, 1)
	go func() {
		n := 0
		for range out {
			n++
		}
		count <- n
	}()
	for i := range 32 {
		c, _, err := q.claimFor(fmt.Sprint(i), ConsumeOptions{}, true)
		require.NoError(t, err)
		require.NotNil(t, c.d)
		done := make(chan error, 1)
		go func() { done <- q.NackAfter(c.msg.ID, time.Hour) }()
		<-c.d.handover.withdraw // the first receiver defers before the handover
		q.handOver(t.Context(), c, out)
		require.NoError(t, <-done)
	}
	close(out)
	assert.Zero(t, <-count, "redeliveries offered after withdrawal")
	for i := range 32 {
		assert.Zero(t, storedCount(t, q, fmt.Sprint(i)), "a deferral charges nothing")
	}
}

func TestDrainedUnsentSendRefunds(t *testing.T) {
	q := newTestQueue(t, openTestDB(t))
	l := newLimiter(t, Limit{N: 1, Per: 500 * time.Millisecond, Burst: 2})
	opts := ConsumeOptions{Limiter: l}
	for _, ns := range []string{"a", "b", "c", "d"} {
		publishCheck(t, q, ns, time.Time{})
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	unread, err := q.Consume(ctx, opts, "a")
	require.NoError(t, err)
	require.Eventually(t, func() bool { return inflightCount(q) == 1 }, time.Second, time.Millisecond)
	b, err := q.Consume(t.Context(), opts, "b")
	require.NoError(t, err)
	require.NoError(t, q.Ack(recv(t, b).ID))
	time.Sleep(600 * time.Millisecond) // a's interval has drained; b's alone would have
	cancel()
	require.Eventually(t, func() bool { return inflightCount(q) == 0 }, time.Second, time.Millisecond)
	assertClosed(t, unread)
	c, _, err := q.claimFor("c", opts, false)
	require.NoError(t, err)
	require.NotNil(t, c.d)
	d, w, err := q.claimFor("d", opts, false)
	require.NoError(t, err)
	require.Equal(t, "d/0", d.msg.ID, "wait %v", time.Until(time.UnixMilli(w)))
}

func TestOtherConsumerDetachesWaiter(t *testing.T) {
	q := newTestQueue(t, openTestDB(t))
	for i := range 20 {
		ns := fmt.Sprint(i)
		publishCheck(t, q, ns, time.Time{})
		l := newLimiter(t, Limit{N: 1, Per: 150 * time.Millisecond})
		take(t, l, limKey{})
		c, _, err := q.claim(ns, l)
		require.NoError(t, err)
		require.Nil(t, c.d)
	}
	time.Sleep(200 * time.Millisecond) // every park time passes
	for i := range 20 {
		c, _, err := q.claim(fmt.Sprint(i), nil) // claimed without the limiter
		require.NoError(t, err)
		require.NoError(t, q.Ack(c.msg.ID))
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	assert.Empty(t, q.limiters, "no message waits on any limiter")
}

func TestReapDetachesPassedWaiters(t *testing.T) {
	q := newTestQueue(t, openTestDB(t))
	l := newLimiter(t, Limit{N: 1, Per: 50 * time.Millisecond})
	take(t, l, limKey{})
	publishCheck(t, q, "s", time.Time{})
	c, _, err := q.claim("s", l)
	require.NoError(t, err)
	require.Nil(t, c.d)
	require.NoError(t, q.db.Delete(q.msgKey("s", 0))) // gone without a claim
	time.Sleep(60 * time.Millisecond)
	q.nextReap.Store(0)
	_, _, err = q.claim("other", nil)
	require.NoError(t, err)
	assert.Empty(t, l.parked)
	q.mu.Lock()
	defer q.mu.Unlock()
	assert.Empty(t, q.limiters)
}

func TestFailedParkDetaches(t *testing.T) {
	q := readOnlyQueue(t, Options{AckTimeout: time.Minute}, func(q *Queue) { publishCheck(t, q, "s", time.Time{}) })
	for range 20 {
		l := newLimiter(t, Limit{N: 1, Per: time.Hour})
		take(t, l, limKey{})
		_, _, err := q.claim("s", l)
		require.ErrorIs(t, err, levisdb.ErrReadOnly)
		assert.Empty(t, l.parked)
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	assert.Empty(t, q.limiters, "no parking write succeeded")
}

func TestFollowerScheduleInBatches(t *testing.T) {
	t.Parallel()
	q := newQueue(t, openTestDB(t), Options{AckTimeout: time.Hour})
	publishCheck(t, q, fifo, time.Time{})
	// Each follower outlives the one before it, so each is rescheduled.
	base := time.Now().Add(30 * time.Minute).Truncate(time.Second)
	exp := func(off uint64) time.Time { return base.Add(time.Duration(off) * time.Second) }
	const followers = 2*followerBatch + 1
	for off := uint64(1); off <= followers; off++ {
		publishCheck(t, q, fifo, exp(off))
	}
	pulled := func() int {
		n := 0
		for off := uint64(2); off <= followers; off++ {
			r, err := q.db.Get(q.groupKey(fifo, Message{}, off))
			require.NoError(t, err)
			at, kind, err := splitGroupValue(r.Value)
			require.NoError(t, err)
			if at < exp(off).UnixMilli() && kind == groupDormant {
				n++ // checks again before it expires, not after the hour
			}
		}
		return n
	}
	require.NoError(t, q.Ack(claimCheck(t, q).ID))
	assert.Equal(t, followerBatch, pulled(), "one bounded batch after the promotion")
	// The last follower rescheduled carries on when it checks again.
	wakeFollower(t, q, fifo, "", 1+followerBatch)
	_, _, err := q.claim(fifo, nil)
	require.NoError(t, err)
	assert.Equal(t, 2*followerBatch, pulled())
}

func TestExpiryChainReachesTail(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		reopen bool
		tail   time.Duration // the tail's deadline after the common one; 0 never
	}{
		{name: "plain"},
		{name: "reopen", reopen: true},
		{name: "expiring tail", tail: time.Minute},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			db := openDB(t, dir, false)
			opts := Options{AckTimeout: time.Hour}
			q, err := NewQueue(db, opts)
			require.NoError(t, err)
			exp := time.Now().Truncate(time.Second).Add(2 * time.Second)
			publishCheck(t, q, fifo, time.Time{})
			// More expiring followers than one write reschedules, all at once.
			for range followerBatch + 1 {
				publishCheck(t, q, fifo, exp)
			}
			var tail time.Time
			if tc.tail > 0 {
				tail = exp.Add(tc.tail)
			}
			publishCheck(t, q, fifo, tail)
			require.NoError(t, q.Ack(claimCheck(t, q).ID))
			require.Equal(t, "test.fifo/1", claimCheck(t, q).ID)
			if tc.reopen {
				require.NoError(t, q.Close())
				require.NoError(t, db.Close())
				db = openDB(t, dir, false)
			}
			q = newQueue(t, db, opts)
			time.Sleep(time.Until(exp) + 20*time.Millisecond)
			c, w, err := q.claim(fifo, nil)
			require.NoError(t, err)
			require.Equal(t, "test.fifo/18", c.msg.ID, "still hidden %v", time.Until(time.UnixMilli(w)))
		})
	}
}

func TestScheduleOutlivesFollowers(t *testing.T) {
	t.Parallel()
	for _, reopen := range []bool{false, true} {
		t.Run(fmt.Sprintf("reopen %v", reopen), func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			db := openDB(t, dir, false)
			opts := Options{AckTimeout: time.Hour}
			q := newQueue(t, db, opts)
			// A group this long fills a write with one follower.
			m := Message{Namespace: fifo, GroupID: strings.Repeat("g", 512<<10)}
			_, err := q.Publish(t.Context(), m)
			require.NoError(t, err)
			exp := time.Now().Truncate(time.Second).Add(2 * time.Second)
			for _, at := range []time.Time{exp, exp.Add(time.Second), exp.Add(time.Minute)} {
				m.ExpiresAt = at
				_, err = q.Publish(t.Context(), m)
				require.NoError(t, err)
			}
			require.NoError(t, q.Ack(claimCheck(t, q).ID))
			claimCheck(t, q) // in flight until it expires
			// Offset 2, rescheduled, expires before it checks; offset 3 must
			// not wait out its hour.
			if reopen {
				require.NoError(t, q.Close())
				require.NoError(t, db.Close())
				time.Sleep(time.Until(exp.Add(time.Second)) + 20*time.Millisecond)
				q = newQueue(t, openDB(t, dir, false), opts)
				c, w, err := q.claim(fifo, nil)
				require.NoError(t, err)
				require.Equal(t, "test.fifo/3", c.msg.ID, "still hidden %v", time.Until(time.UnixMilli(w)))
				return
			}
			ch, err := q.Consume(t.Context(), ConsumeOptions{}, fifo)
			require.NoError(t, err)
			// Nobody reads until offset 2 has expired.
			time.Sleep(time.Until(exp.Add(time.Second)) + 20*time.Millisecond)
			select {
			case got := <-ch:
				require.Equal(t, "test.fifo/3", got.ID)
			case <-time.After(time.Second):
				t.Fatal("the waiting consumer got nothing")
			}
		})
	}
}

func TestFIFOAckAtDeadline(t *testing.T) {
	t.Parallel()
	for _, later := range []bool{false, true} {
		t.Run(fmt.Sprintf("later follower %v", later), func(t *testing.T) {
			t.Parallel()
			q := newQueue(t, openTestDB(t), Options{AckTimeout: time.Hour})
			deadline := time.Now().Truncate(time.Second).Add(2 * time.Second)
			last := deadline
			publishCheck(t, q, fifo, time.Time{})
			if later {
				last = deadline.Add(time.Second)
				publishCheck(t, q, fifo, last)
			}
			// A large payload widens the gap between its read and the next one.
			_, err := q.Publish(t.Context(), Message{Namespace: fifo, ExpiresAt: deadline, Value: make([]byte, 6<<20)})
			require.NoError(t, err)
			publishCheck(t, q, fifo, last.Add(3*time.Second))
			head := claimCheck(t, q)
			require.Equal(t, "test.fifo/0", head.ID)
			// The Ack's reads straddle the deadline.
			time.Sleep(time.Until(deadline) - 10*time.Millisecond)
			for time.Until(deadline) > 700*time.Microsecond {
				runtime.Gosched()
			}
			require.NoError(t, q.Ack(head.ID))
			time.Sleep(time.Until(last) + 20*time.Millisecond)
			c, w, err := q.claim(fifo, nil)
			require.NoError(t, err)
			require.NotEmpty(t, c.msg.ID, "hidden for %v", time.Until(time.UnixMilli(w)))
		})
	}
}

func TestDrainedSendsRefundInBurst(t *testing.T) {
	q := newTestQueue(t, openTestDB(t))
	l := newLimiter(t, Limit{N: 1, Per: 300 * time.Millisecond, Burst: 3})
	opts := ConsumeOptions{Limiter: l}
	for _, ns := range []string{"a", "b", "c", "d", "e", "f"} {
		publishCheck(t, q, ns, time.Time{})
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	a, err := q.Consume(ctx, opts, "a")
	require.NoError(t, err)
	require.Eventually(t, func() bool { return inflightCount(q) == 1 }, time.Second, time.Millisecond)
	for _, ns := range []string{"b", "c"} {
		c, _, err := q.claimFor(ns, opts, false)
		require.NoError(t, err)
		require.NoError(t, q.Ack(c.msg.ID))
	}
	time.Sleep(680 * time.Millisecond) // b and c alone would have drained
	cancel()
	require.Eventually(t, func() bool { return inflightCount(q) == 0 }, time.Second, time.Millisecond)
	assertClosed(t, a)
	for _, ns := range []string{"d", "e", "f"} {
		c, w, err := q.claimFor(ns, opts, false)
		require.NoError(t, err)
		require.Equal(t, fmt.Sprintf("%s/0", ns), c.msg.ID, "delay %v", time.Until(time.UnixMilli(w)))
	}
}

func TestPruneKeepsNewRegistration(t *testing.T) {
	q := newTestQueue(t, openTestDB(t))
	slow := newLimiter(t, Limit{N: 1, Per: 150 * time.Millisecond})
	old := newLimiter(t, Limit{N: 1, Per: 150 * time.Millisecond})
	fresh := newLimiter(t, Limit{N: 1, Per: time.Hour})
	publishCheck(t, q, "holder", time.Time{})
	holder, _, err := q.claim("holder", fresh)
	require.NoError(t, err)
	for i := range 32 {
		publishCheck(t, q, fmt.Sprint(i), time.Time{})
	}
	for i := range 32 {
		l := old
		if i%2 == 0 {
			l = slow
		}
		l.block(limKey{}, 150*time.Millisecond) // full for the claim, however slow this loop runs
		c, _, err := q.claim(fmt.Sprint(i), l)
		require.NoError(t, err)
		require.Nil(t, c.d)
	}
	time.Sleep(180 * time.Millisecond) // every registration is due
	slow.mu.Lock()
	done := make(chan struct{})
	go func() { q.pruneWaits(time.Now().UnixMilli()); close(done) }()
	func() {
		defer slow.mu.Unlock()
		time.Sleep(20 * time.Millisecond) // cleanup pauses on an even ID
		for i := 1; i < 32; i += 2 {
			c, _, err := q.claim(fmt.Sprint(i), fresh) // parked again, newly
			require.NoError(t, err)
			require.Nil(t, c.d)
		}
	}()
	<-done
	require.NoError(t, q.unclaim(holder))
	for i := 1; i < 32; i += 2 {
		c, w, err := q.claim(fmt.Sprint(i), nil)
		require.NoError(t, err)
		require.NotNil(t, c.d, "%d still hidden %v after the refund", i, time.Until(time.UnixMilli(w)))
	}
}

func TestExpiredParkedMessageDetaches(t *testing.T) {
	t.Parallel()
	q := newTestQueue(t, openTestDB(t))
	exp := time.Now().Truncate(time.Second).Add(2 * time.Second)
	for i := range 20 {
		ns := fmt.Sprint(i)
		publishCheck(t, q, ns, exp)
		l := newLimiter(t, Limit{N: 1, Per: 24 * time.Hour})
		take(t, l, limKey{})
		c, _, err := q.claim(ns, l)
		require.NoError(t, err)
		require.Nil(t, c.d)
	}
	time.Sleep(time.Until(exp) + 20*time.Millisecond)
	require.Zero(t, countKeys(t, q.db, "queue/\x00m/"))
	q.nextReap.Store(0)
	_, _, err := q.claim("other", nil)
	require.NoError(t, err)
	q.mu.Lock()
	defer q.mu.Unlock()
	assert.Empty(t, q.limiters, "registrations kept past the messages' expiry")
}

func TestPublishRejectsOversizedGroupID(t *testing.T) {
	t.Parallel()
	q := newTestQueue(t, openTestDB(t))
	wide := strings.Repeat("g", maxGroupID+1)
	_, err := q.Publish(t.Context(), Message{Namespace: fifo, GroupID: wide})
	require.ErrorIs(t, err, levisdb.ErrEntryTooLarge)
	_, err = q.Publish(t.Context(), Message{Namespace: "s", GroupID: wide})
	require.NoError(t, err, "a standard namespace only stores it")
}
