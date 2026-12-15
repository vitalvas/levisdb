package litequeue

import (
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newLimiter(tb testing.TB, l Limit) *Limiter {
	tb.Helper()
	lim, err := NewLimiter(l)
	require.NoError(tb, err)
	return lim
}

// take reserves one send for key k and fails the test when it has to wait.
func take(tb testing.TB, l *Limiter, k limKey) *slot {
	tb.Helper()
	wait, token := l.reserve(k)
	require.Zero(tb, wait)
	return token
}

// waitFor returns how long k must wait, taking nothing.
func waitFor(l *Limiter, k limKey) time.Duration {
	wait, _ := l.reserve(k)
	return wait
}

func TestNewLimiter(t *testing.T) {
	t.Parallel()
	for _, l := range []Limit{
		{},
		{N: 1},
		{Per: time.Second},
		{N: -1, Per: time.Second},
		{N: 1, Per: -time.Second},
	} {
		_, err := NewLimiter(l)
		require.ErrorIs(t, err, ErrInvalidOptions, "%+v", l)
	}

	// Extreme limits stay overflow safe.
	huge := newLimiter(t, Limit{N: 1, Per: math.MaxInt64, Burst: math.MaxInt})
	assert.Equal(t, maxInterval, huge.interval)
	assert.Equal(t, maxTau, huge.tau)
	fast := newLimiter(t, Limit{N: math.MaxInt, Per: time.Nanosecond})
	assert.Equal(t, int64(1), fast.interval)
}

func TestLimiterReserve(t *testing.T) {
	t.Parallel()
	a, b := limKey{key: "a"}, limKey{key: "b"}

	t.Run("strict spacing at burst 1", func(t *testing.T) {
		t.Parallel()
		l := newLimiter(t, Limit{N: 1, Per: time.Hour})
		take(t, l, a)
		wait := waitFor(l, a)
		assert.Greater(t, wait, 59*time.Minute)
		assert.LessOrEqual(t, wait, time.Hour)
		take(t, l, b) // keys are independent
	})

	t.Run("burst then spacing", func(t *testing.T) {
		t.Parallel()
		l := newLimiter(t, Limit{N: 1, Per: time.Hour, Burst: 3})
		for range 3 {
			take(t, l, globalLim)
		}
		assert.Greater(t, waitFor(l, globalLim), 59*time.Minute)
	})

	t.Run("global and empty key buckets are separate", func(t *testing.T) {
		t.Parallel()
		l := newLimiter(t, Limit{N: 1, Per: time.Hour})
		take(t, l, globalLim)
		take(t, l, limKey{})
	})

	t.Run("paces at the rate", func(t *testing.T) {
		t.Parallel()
		l := newLimiter(t, Limit{N: 1, Per: 20 * time.Millisecond})
		start := time.Now()
		for sent := 0; sent < 5; {
			if wait := waitFor(l, a); wait > 0 {
				time.Sleep(wait)
				continue
			}
			sent++
		}
		assert.GreaterOrEqual(t, time.Since(start), 80*time.Millisecond)
	})

	t.Run("refund returns its own send", func(t *testing.T) {
		t.Parallel()
		l := newLimiter(t, Limit{N: 1, Per: time.Hour})
		freed := l.changed()
		l.refund(a, take(t, l, a))
		select {
		case <-freed:
		default:
			t.Fatal("refund did not signal")
		}
		take(t, l, a)
		assert.False(t, l.refund(b, &slot{end: 1})) // untracked key: no-op
		take(t, l, b)
	})

	t.Run("refunds work in any order", func(t *testing.T) {
		t.Parallel()
		l := newLimiter(t, Limit{N: 1, Per: time.Hour, Burst: 2})
		first := take(t, l, a)
		second := take(t, l, a)
		assert.True(t, l.refund(a, first))
		assert.True(t, l.refund(a, second))
		take(t, l, a)
		take(t, l, a)
	})

	t.Run("refund keeps later sends counted", func(t *testing.T) {
		t.Parallel()
		l := newLimiter(t, Limit{N: 1, Per: time.Hour, Burst: 2})
		first := take(t, l, a)
		take(t, l, a) // sent: stays counted
		assert.True(t, l.refund(a, first))
		take(t, l, a)
		assert.Positive(t, waitFor(l, a))
	})

	t.Run("a drained send refunds nothing", func(t *testing.T) {
		t.Parallel()
		l := newLimiter(t, Limit{N: 1, Per: 10 * time.Millisecond})
		token := take(t, l, a)
		time.Sleep(20 * time.Millisecond)
		take(t, l, a)
		assert.False(t, l.refund(a, token))
		assert.Positive(t, waitFor(l, a))
	})

	t.Run("a refund moves later sends up", func(t *testing.T) {
		t.Parallel()
		l := newLimiter(t, Limit{N: 1, Per: 300 * time.Millisecond, Burst: 2})
		first := take(t, l, a)
		second := take(t, l, a)
		assert.True(t, l.refund(a, first))
		time.Sleep(340 * time.Millisecond) // second, moved up, has drained
		take(t, l, a)
		assert.False(t, l.refund(a, second))
		take(t, l, a)
		assert.Greater(t, waitFor(l, a), 200*time.Millisecond, "burst of two used")
	})

	t.Run("a partial refund keeps the time later sends used", func(t *testing.T) {
		t.Parallel()
		l := newLimiter(t, Limit{N: 1, Per: 400 * time.Millisecond, Burst: 2})
		first := take(t, l, a)
		take(t, l, a)
		time.Sleep(240 * time.Millisecond)
		assert.True(t, l.refund(a, first))
		take(t, l, a)
		assert.Less(t, waitFor(l, a), 220*time.Millisecond, "as if first was never taken")
	})

	t.Run("a drained send moves up the sends placed behind it", func(t *testing.T) {
		t.Parallel()
		for _, reserveFirst := range []bool{true, false} {
			l := newLimiter(t, Limit{N: 1, Per: 200 * time.Millisecond, Burst: 2})
			first := take(t, l, a)
			take(t, l, a)
			time.Sleep(240 * time.Millisecond) // first drained; the second alone would have
			if reserveFirst {
				take(t, l, a) // drops first as drained
			}
			assert.True(t, l.refund(a, first), "reserve first: %v", reserveFirst)
			assert.False(t, l.refund(a, first), "refunds once")
			if !reserveFirst {
				take(t, l, a)
			}
			take(t, l, a)
			assert.Positive(t, waitFor(l, a))
		}
	})

	t.Run("refunds of several drained sends, in either order", func(t *testing.T) {
		t.Parallel()
		for _, firstFirst := range []bool{true, false} {
			l := newLimiter(t, Limit{N: 1, Per: 200 * time.Millisecond, Burst: 3})
			first, second := take(t, l, a), take(t, l, a)
			l.commit(a, take(t, l, a)) // the third is sent
			time.Sleep(450 * time.Millisecond)
			take(t, l, a) // the first two drained before it
			if firstFirst {
				l.refund(a, first)
				l.refund(a, second)
			} else {
				l.refund(a, second)
				l.refund(a, first)
			}
			take(t, l, a)
			take(t, l, a)
			assert.Positive(t, waitFor(l, a), "first first: %v", firstFirst)
		}
	})

	t.Run("a made send goes once drained", func(t *testing.T) {
		t.Parallel()
		l := newLimiter(t, Limit{N: 1, Per: 10 * time.Millisecond})
		l.commit(a, take(t, l, a))
		time.Sleep(20 * time.Millisecond)
		take(t, l, a)
		l.mu.Lock()
		defer l.mu.Unlock()
		assert.Len(t, l.slots[a], 1)
	})

	t.Run("a token refunds once", func(t *testing.T) {
		t.Parallel()
		l := newLimiter(t, Limit{N: 1, Per: time.Hour, Burst: 2})
		token := take(t, l, a)
		take(t, l, a)
		assert.True(t, l.refund(a, token))
		assert.False(t, l.refund(a, token))
		take(t, l, a)
		assert.Positive(t, waitFor(l, a))
	})

	t.Run("block delays the next send and survives refunds", func(t *testing.T) {
		t.Parallel()
		l := newLimiter(t, Limit{N: 1, Per: time.Minute, Burst: 2})
		take(t, l, a)
		second := take(t, l, a)
		l.block(a, 5*time.Minute)
		l.refund(a, second)
		wait := waitFor(l, a)
		assert.Greater(t, wait, 4*time.Minute+59*time.Second)
		assert.LessOrEqual(t, wait, 5*time.Minute)

		l.block(a, time.Second) // never shortens an existing wait
		assert.Greater(t, waitFor(l, a), 4*time.Minute)

		l.block(b, time.Duration(math.MaxInt64)) // clamped, no overflow
		assert.Positive(t, waitFor(l, b))
	})

	t.Run("nil limiter never limits", func(t *testing.T) {
		t.Parallel()
		var l *Limiter
		assert.Zero(t, waitFor(l, a))
		l.refund(a, nil)
		l.block(a, time.Hour)
		assert.Nil(t, l.changed())
	})
}

func TestLimiterSweep(t *testing.T) {
	t.Parallel()
	l := newLimiter(t, Limit{N: 1, Per: time.Nanosecond}) // keys drain at once
	for i := range minSweep - 1 {
		take(t, l, limKey{key: fmt.Sprintf("k%d", i)})
	}
	l.block(limKey{key: "short"}, time.Nanosecond)
	time.Sleep(time.Millisecond)
	assert.Len(t, l.slots, minSweep-1)
	take(t, l, limKey{key: "new"})
	assert.Len(t, l.slots, 1, "drained keys swept")
	assert.Empty(t, l.blocked, "passed blocks swept")
	assert.Equal(t, minSweep, l.sweepAt)

	l.block(limKey{key: "blocked"}, time.Hour)
	assert.Contains(t, l.blocked, limKey{key: "blocked"})
}
