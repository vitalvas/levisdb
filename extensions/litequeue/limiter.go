package litequeue

import (
	"fmt"
	"math"
	"slices"
	"sync"
	"time"
)

// Caps keeping all TAT arithmetic free of int64 overflow: a key's TAT never
// leads now by more than tau + interval, and a block by more than maxInterval.
const (
	maxInterval = int64(math.MaxInt64 / 4)
	maxTau      = int64(math.MaxInt64 / 4)

	// minSweep is the key count below which drained keys are never swept.
	minSweep = 1024
)

// limKey names a bucket: the one global bucket, or the bucket of a message
// key. The two never collide, even for an empty message key.
type limKey struct {
	global bool
	key    string
}

var globalLim = limKey{global: true}

// Limit allows N sends per Per, with up to Burst of them at once.
type Limit struct {
	N   int
	Per time.Duration
	// Burst is how many sends a key may make at once; below 1 means 1, which
	// spaces sends at least Per/N apart.
	Burst int
}

// slot is one send a reservation took at at: it holds the bucket until end,
// both in monotonic nanoseconds since base. It is the token that refunds the
// send, until final marks the send as made.
type slot struct {
	at    int64
	end   int64
	final bool
}

// keepSlots bounds the slots a key keeps after they drained because an earlier
// send may still be given back. Past it the oldest drained ones go, and their
// refund returns nothing.
const keepSlots = 1024

// parkID names a message of a queue parked on a key.
type parkID struct {
	q  *Queue
	id string
}

// Limiter caps sends with the Generic Cell Rate Algorithm (GCRA), adapted from
// go.vitalvas.com/gokit/gcra. Per key it keeps its sends, oldest first, from
// the first one that is undrained or may still be given back; the last one
// ends at the theoretical arrival time (TAT). As a global cap it uses one
// bucket; as a per-key cap one bucket per Message.Key. Pass the same Limiter to
// several Consume calls, of one queue or several, to share its budget. State
// lives in memory only.
type Limiter struct {
	mu sync.Mutex
	// ponytail: a key keeps one slot per send for up to Burst intervals, so a
	// huge Burst under heavy traffic holds many; compact made sends if that grows.
	slots    map[limKey][]*slot
	blocked  map[limKey]int64 // explicit waits from NackAfter, ns since base
	base     time.Time
	interval int64 // ns between sends: Per / N
	tau      int64 // burst tolerance in ns: (Burst - 1) * interval
	sweepAt  int   // key count that triggers the next drained-key sweep
	// freed is closed and replaced when a refund returns capacity; refunds
	// counts them.
	freed   chan struct{}
	refunds uint64
	// parked records the messages waiting for each key, of every open queue,
	// so a refund of the key wakes them.
	parked map[limKey]map[parkID]parkRef
}

func NewLimiter(l Limit) (*Limiter, error) {
	if l.N <= 0 || l.Per <= 0 {
		return nil, fmt.Errorf("%w: Limit needs positive N and Per", ErrInvalidOptions)
	}
	interval := min(max(int64(l.Per)/int64(l.N), 1), maxInterval)
	burst := int64(max(l.Burst, 1))
	tau := maxTau
	if burst-1 <= maxTau/interval {
		tau = (burst - 1) * interval
	}
	return &Limiter{
		slots:    map[limKey][]*slot{},
		blocked:  map[limKey]int64{},
		base:     time.Now(),
		interval: interval,
		tau:      tau,
		sweepAt:  minSweep,
		freed:    make(chan struct{}),
		parked:   map[limKey]map[parkID]parkRef{},
	}, nil
}

func (l *Limiter) now() int64 { return int64(time.Since(l.base)) }

// live returns the slots of k still needed, dropping the drained ones before
// the first send that may yet be given back: its refund moves up every send
// placed behind it, drained or not. The caller holds l.mu.
func (l *Limiter) live(k limKey, now int64) []*slot {
	s := l.slots[k]
	i := 0
	for i < len(s) && s[i].end <= now && (s[i].final || len(s)-i > keepSlots) {
		i++
	}
	if i > 0 {
		s = s[i:]
		l.slots[k] = s
	}
	return s
}

// commit marks the send reserve took with token as made: it is never given
// back, so it may go once drained.
func (l *Limiter) commit(k limKey, token *slot) {
	if l == nil || token == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	token.final = true
	l.live(k, l.now())
}

// reserve takes one send for k and returns 0 with a token for refund, or
// returns how long until k may send and takes nothing. A nil Limiter never
// limits; its other methods are no-ops.
func (l *Limiter) reserve(k limKey) (wait time.Duration, token *slot) {
	if l == nil {
		return 0, nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now() // read under the lock: waiting for it must not age the bucket
	if until := l.blocked[k]; until > now {
		return time.Duration(until - now), nil
	}
	if _, ok := l.slots[k]; !ok {
		l.sweep(now)
	}
	s := l.live(k, now)
	tat := now
	if len(s) > 0 {
		tat = max(tat, s[len(s)-1].end)
	}
	if d := tat - l.tau - now; d > 0 {
		return time.Duration(d), nil
	}
	token = &slot{at: now, end: tat + l.interval}
	l.slots[k] = append(s, token)
	return 0, token
}

// refund returns the send reserve took with token and reports whether any
// capacity came back. The send leaves its bucket as if never taken: the later
// sends of k are placed again from their own times, so refunds work in any
// order and later sends stay counted. A send already drained still moves up
// the sends placed behind it; it returns nothing when none moves, or once
// refunded.
func (l *Limiter) refund(k limKey, token *slot) bool {
	if l == nil || token == nil {
		return false
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	s := l.live(k, now)
	i := slices.Index(s, token)
	if i < 0 {
		return false
	}
	changed := token.end > now
	// Where the refunded send started: the end of the send before it, or its
	// own time when that came later, which no later send precedes.
	prev := token.end - l.interval
	for _, later := range s[i+1:] {
		end := max(prev, later.at) + l.interval
		changed = changed || end != later.end
		later.end, prev = end, end
	}
	l.slots[k] = slices.Delete(s, i, i+1)
	if !changed {
		return false
	}
	l.refunds++
	close(l.freed)
	l.freed = make(chan struct{})
	return true
}

// refunded counts the refunds so far: park takes it to notice one that came
// after a reserve failed.
func (l *Limiter) refunded() uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.refunds
}

// park records that message id of q waits at r for key k, unless a refund
// came since refunded returned seen: then it reports false and the caller
// checks the key again.
func (l *Limiter) park(k limKey, id string, r parkRef, seen uint64) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.refunds != seen {
		return false
	}
	nowMs := time.Now().UnixMilli()
	for pid, old := range l.parked[k] {
		if old.at <= nowMs {
			l.dropWaiter(k, pid) // visible by now: nothing left to wake
		}
	}
	m := l.parked[k]
	if m == nil {
		m = map[parkID]parkRef{}
		l.parked[k] = m
	}
	m[parkID{r.q, id}] = r
	r.q.noteWait(id, waitRec{
		l:   l,
		k:   k,
		at:  r.at,
		reg: r.reg,
	})
	return true
}

// unparkReg forgets that message id of q waits for key k, if registration reg
// is still the one in place: a newer one is kept.
func (l *Limiter) unparkReg(k limKey, q *Queue, id string, reg uint64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	pid := parkID{q, id}
	if r, ok := l.parked[k][pid]; ok && r.reg == reg {
		l.dropWaiter(k, pid)
	}
}

// dropWaiter forgets waiter pid of key k, on both sides, so neither the
// limiter nor the queue holds the other once none is left. The caller holds
// l.mu, which comes before Queue.mu.
func (l *Limiter) dropWaiter(k limKey, pid parkID) {
	m := l.parked[k]
	r, ok := m[pid]
	if !ok {
		return
	}
	delete(m, pid)
	if len(m) == 0 {
		delete(l.parked, k)
	}
	pid.q.dropWait(pid.id, r.reg)
}

// forget drops every message of q from the waiters, once q is closed.
func (l *Limiter) forget(q *Queue) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for k, m := range l.parked {
		for pid := range m {
			if pid.q == q {
				l.dropWaiter(k, pid)
			}
		}
	}
}

// unpark forgets that message id of q waits for key k.
func (l *Limiter) unpark(k limKey, q *Queue, id string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.dropWaiter(k, parkID{q, id})
}

// unparkAll forgets and returns every message waiting for key k.
func (l *Limiter) unparkAll(k limKey) []parkRef {
	l.mu.Lock()
	defer l.mu.Unlock()
	m := l.parked[k]
	refs := make([]parkRef, 0, len(m))
	for pid, r := range m {
		refs = append(refs, r)
		l.dropWaiter(k, pid)
	}
	return refs
}

// changed returns a channel closed by the next refund.
func (l *Limiter) changed() <-chan struct{} {
	if l == nil {
		return nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.freed
}

// block makes k wait at least d before its next send. Refunds never shorten it.
func (l *Limiter) block(k limKey, d time.Duration) {
	if l == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	until := now + min(int64(d), maxInterval)
	if cur, ok := l.blocked[k]; !ok || until > cur {
		if !ok {
			l.sweep(now)
		}
		l.blocked[k] = until
	}
}

// sweep drops drained keys, passed blocks and waiters already visible, which
// are indistinguishable from untracked ones, once the maps have doubled since
// the last sweep. A waiter whose message was taken some other way, say through
// another limiter, goes once its time passes. The caller holds l.mu.
func (l *Limiter) sweep(now int64) {
	if len(l.slots)+len(l.blocked)+len(l.parked) < l.sweepAt {
		return
	}
	nowMs := time.Now().UnixMilli()
	for k, m := range l.parked {
		for pid, r := range m {
			if r.at <= nowMs {
				l.dropWaiter(k, pid)
			}
		}
	}
	for k, s := range l.slots {
		if len(s) == 0 || s[len(s)-1].end <= now {
			delete(l.slots, k) // a later send starts afresh: no refund can move it
		}
	}
	for k, until := range l.blocked {
		if until <= now {
			delete(l.blocked, k)
		}
	}
	l.sweepAt = max(2*(len(l.slots)+len(l.blocked)+len(l.parked)), minSweep)
}
