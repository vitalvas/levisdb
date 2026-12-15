package litequeue

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/fnv"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.vitalvas.com/levisdb"
)

var (
	ErrClosed           = errors.New("litequeue: queue closed")
	ErrNotFound         = errors.New("litequeue: message not in flight")
	ErrInvalidNamespace = errors.New("litequeue: invalid namespace")
	ErrInvalidOptions   = errors.New("litequeue: invalid options")

	errCorrupt = errors.New("litequeue: corrupt record")
)

const (
	dlqSuffix  string = ".dlq"
	fifoSuffix string = ".fifo"

	dedupWindow time.Duration = 5 * time.Minute

	// minDormant bounds how long a FIFO follower stays parked behind its group's
	// first message before it checks again. Removing the first message promotes
	// the follower at once; the bound only heals a promotion that was skipped.
	minDormant time.Duration = time.Minute
	// reapEvery is how often claims drop deliveries whose message expired.
	reapEvery time.Duration = time.Minute
	// followerBytes bounds the bytes of FIFO follower rows one write
	// reschedules.
	followerBytes = 1 << 20
	// followerBatch bounds how many FIFO followers one write reschedules.
	followerBatch = 16
	// maxGroupID bounds a FIFO GroupID, which every row of its group repeats,
	// so the write that removes a message and reschedules its followers stays
	// far below the database's batch limit.
	maxGroupID = 1 << 20
)

// Why a message waits, kept in its visibility entry and FIFO group entry.
const (
	groupOwn     byte = 0 // visible, in flight, or delayed
	groupDormant byte = 1 // parked behind an earlier live message of its group
	// keyParked: parked on a full key. The limiter keeps its state in memory,
	// so a new Queue makes such messages visible again.
	keyParked byte = 2
)

type Options struct {
	// Prefix namespaces all queue state in the database. It must not contain
	// a NUL byte, which ends it inside keys.
	Prefix     string
	AckTimeout time.Duration
	// MaxRetries counts redeliveries after the first; 0 retries forever.
	MaxRetries   int
	RetryBackoff time.Duration
	// AutoAck deletes a message as soon as it is handed to a consumer.
	AutoAck bool
	// DeadLetter moves a message past MaxRetries to "<namespace>.dlq" instead
	// of deleting it.
	DeadLetter bool
	// Retention is the default message lifetime when Message.ExpiresAt is
	// zero; 0 keeps messages until acked.
	Retention time.Duration
	// ContentDeduplication deduplicates FIFO messages without a
	// DeduplicationID by a hash of Key and Value.
	ContentDeduplication bool
}

type Message struct {
	ID        string
	Namespace string
	Key       []byte
	Value     []byte
	// ExpiresAt is kept in whole seconds, rounded up; zero never expires.
	ExpiresAt time.Time
	// GroupID orders messages in a ".fifo" namespace; empty groups by Key.
	GroupID string
	// DeduplicationID drops a repeat publish to a ".fifo" namespace within
	// five minutes.
	DeduplicationID string
}

// delivery is one claim of a message: it locates the claim's visibility entry
// so Ack, Nack and the undo of an unsent claim can rewrite it. Every claim gets
// a new delivery, and inflight holds the current one per message ID, so a
// late undo or auto-ack of a superseded claim is recognised by pointer. count
// is the receive count before this claim, and the one stored until a consumer
// receives the message, so a process exit never counts an unsent claim;
// expiresAt is the stored deadline in unix seconds; lease is when the claim
// stops hiding the message, in unix ms. groupKey is nil outside FIFO
// namespaces. keys and global are the limiters the claim took one send from,
// under token and gtoken; nil if none.
type delivery struct {
	id        string
	ns        string
	off       uint64
	msgKey    []byte
	visKey    []byte
	groupKey  []byte
	count     uint64
	expiresAt int64
	lease     int64
	keys      *Limiter
	key       limKey
	token     *slot
	global    *Limiter
	gtoken    *slot
	// handover is the pending send of a claim made for a consumer; nil for a
	// claim that is handed over by its caller.
	handover *handover
	// prev is the last delivery of the message that reached a consumer, when
	// this claim replaced it: an Ack or Nack while this send is pending comes
	// from that consumer.
	prev *receipt
}

// receipt is what a delivery that reached its consumer leaves for a later
// Ack or Nack of that consumer: its receive count before it and its key limit.
type receipt struct {
	count uint64
	keys  *Limiter
	key   limKey
}

// handover is a claimed message on its way to a consumer's channel. Until done
// is closed the consumer may still give the send up: whoever changes the
// delivery first asks it to, by closing withdraw, and waits for done.
type handover struct {
	withdraw chan struct{}
	done     chan struct{}
	sent     bool  // written before done is closed
	sentAt   int64 // when it was sent, in unix ms; written before done is closed
	asked    bool  // withdraw is closed; guarded by the namespace lock
}

// late reports whether the resolved send of d reached its consumer after the
// lease ended, which starts a new lease.
func (d *delivery) late() bool {
	return d.handover != nil && d.handover.sent && d.handover.sentAt >= d.lease
}

// settle resolves the pending send of d and reports whether d reached a
// consumer. The caller holds the lock of d.ns; the consumer resolves without
// it, so the wait is short.
func (d *delivery) settle() bool {
	h := d.handover
	if h == nil {
		return true
	}
	if !h.asked {
		h.asked = true
		close(h.withdraw)
	}
	<-h.done
	return h.sent
}

// pending reports whether the send of d is still unresolved.
func (d *delivery) pending() bool {
	if d.handover == nil {
		return false
	}
	select {
	case <-d.handover.done:
		return false
	default:
		return true
	}
}

// expired reports whether the message of d has passed its deadline, by the
// same rule levisdb uses to reject a write.
func (d *delivery) expired() bool {
	return d.expiresAt > 0 && d.expiresAt <= time.Now().Unix()
}

// parkRef locates a message of q parked on a full key under registration reg.
// at is when the registration stops mattering, in unix ms: the message is
// visible or expired by then.
type parkRef struct {
	q        *Queue
	ns       string
	off      uint64
	at       int64
	reg      uint64
	visKey   []byte
	groupKey []byte
}

// regSeq numbers parking registrations, so cleanup never drops a newer one.
var regSeq atomic.Uint64

// Queue is safe for concurrent use. Namespaces are locked independently, so
// work on different namespaces runs in parallel. Lock order: a namespace, then
// its ".dlq" namespace, then Limiter.mu, then Queue.mu; the last two are never
// held during database I/O. Settling a pending send waits for its consumer while
// holding a namespace lock, so a consumer with a pending send takes no
// namespace lock until the send resolves.
type Queue struct {
	db   *levisdb.DB
	opts Options
	// hideMs is how long a claim hides its message; dormantMs how long a FIFO
	// follower stays parked at most.
	hideMs    int64
	dormantMs int64

	// inflight maps a message ID to its current *delivery; an entry changes
	// only under the lock of the message's namespace, except that the reaper
	// drops expired ones by compare-and-delete.
	inflight sync.Map
	nextReap atomic.Int64

	mu  sync.Mutex
	nss map[string]*nsState
	// limiters maps each message of q parked on a key to that key's limiter,
	// so any later claim, the reaper or Close detaches it; guarded by mu, kept
	// in step by the limiter, nil once closed.
	limiters map[string]waitRec
	// wake is closed and replaced whenever a message may have become visible.
	wake     chan struct{}
	isClosed bool
	closed   chan struct{}
	wg       sync.WaitGroup // consumers
	ops      sync.WaitGroup // Publish, Ack, Nack, NackAfter and Namespaces calls
}

// nsState serialises publish, claim, ack and nack within one namespace.
type nsState struct {
	name string
	mu   sync.Mutex
	// next is the next offset, valid once loaded.
	next   uint64
	loaded bool
	// thawed is set once messages a previous Queue parked on a key are visible.
	thawed bool
}

func NewQueue(db *levisdb.DB, opts Options) (*Queue, error) {
	switch {
	case strings.IndexByte(opts.Prefix, 0) >= 0:
		return nil, fmt.Errorf("%w: Prefix must not contain NUL", ErrInvalidOptions)
	// AutoAck needs it too: it hides a claimed message until the handover.
	case opts.AckTimeout <= 0:
		return nil, fmt.Errorf("%w: AckTimeout must be positive", ErrInvalidOptions)
	case opts.MaxRetries < 0:
		return nil, fmt.Errorf("%w: MaxRetries must not be negative", ErrInvalidOptions)
	case opts.RetryBackoff < 0:
		return nil, fmt.Errorf("%w: RetryBackoff must not be negative", ErrInvalidOptions)
	case opts.RetryBackoff > math.MaxInt64-opts.AckTimeout:
		return nil, fmt.Errorf("%w: AckTimeout plus RetryBackoff overflows", ErrInvalidOptions)
	case opts.Retention < 0:
		return nil, fmt.Errorf("%w: Retention must not be negative", ErrInvalidOptions)
	}
	hideMs := ceilMs(opts.AckTimeout + opts.RetryBackoff)
	return &Queue{
		db:        db,
		opts:      opts,
		hideMs:    hideMs,
		dormantMs: max(hideMs, minDormant.Milliseconds()),
		nss:       map[string]*nsState{},
		limiters:  map[string]waitRec{},
		wake:      make(chan struct{}),
		closed:    make(chan struct{}),
	}, nil
}

// ceilMs rounds a non-negative d up to whole milliseconds.
func ceilMs(d time.Duration) int64 {
	ms := int64(d / time.Millisecond)
	if d%time.Millisecond != 0 {
		ms++
	}
	return ms
}

// state returns the lock and offset cache of namespace name.
func (q *Queue) state(name string) *nsState {
	q.mu.Lock()
	defer q.mu.Unlock()
	st, ok := q.nss[name]
	if !ok {
		st = &nsState{name: name}
		q.nss[name] = st
	}
	return st
}

// enter admits an operation that Close waits for. On success the caller calls
// q.ops.Done.
func (q *Queue) enter() error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.isClosed {
		return ErrClosed
	}
	q.ops.Add(1)
	return nil
}

// Publish stores msg and returns the next offset of its namespace. A ctx done
// before the write starts aborts it with ctx.Err(); a started write completes.
func (q *Queue) Publish(ctx context.Context, msg Message) (uint64, error) {
	if err := validateNamespace(msg.Namespace); err != nil {
		return 0, err
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if strings.HasSuffix(msg.Namespace, fifoSuffix) && len(msg.GroupID) > maxGroupID {
		return 0, fmt.Errorf("litequeue: publish: GroupID over %d bytes: %w", maxGroupID, levisdb.ErrEntryTooLarge)
	}
	if err := q.enter(); err != nil {
		return 0, err
	}
	defer q.ops.Done()
	st := q.state(msg.Namespace)
	st.mu.Lock()
	defer st.mu.Unlock()
	// Checked again: ctx may have ended while the lock was busy.
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	now := time.Now()
	deadline := msg.ExpiresAt
	if !deadline.IsZero() && !deadline.After(now) {
		return 0, fmt.Errorf("litequeue: publish: %w", levisdb.ErrInvalidTTL)
	}
	if deadline.IsZero() && q.opts.Retention > 0 {
		deadline = now.Add(q.opts.Retention)
	}
	var expiresAt int64
	if !deadline.IsZero() {
		expiresAt = unixCeil(deadline)
	}
	var b levisdb.Batch
	if dk := q.dedupKey(msg); dk != nil {
		off, found, err := q.duplicate(dk)
		if err != nil {
			return 0, err
		}
		if found {
			return off + 1, nil
		}
		// enqueue allocates this same offset: both run under st.mu.
		off, err = q.nextOffset(st)
		if err != nil {
			return 0, err
		}
		b.Put(levisdb.PutOptions{
			Key:       dk,
			Value:     binary.BigEndian.AppendUint64(nil, off),
			ExpiresAt: unixCeil(now.Add(dedupWindow)),
		})
	}
	off, err := q.enqueue(ctx, &b, st, msg, expiresAt)
	if err != nil {
		return 0, err
	}
	return off + 1, nil
}

// dedupKey is the deduplication record of a FIFO message, or nil when the
// message is not deduplicated. A leading mode byte keeps an explicit ID from
// ever hashing like some Key and Value.
func (q *Queue) dedupKey(msg Message) []byte {
	if !strings.HasSuffix(msg.Namespace, fifoSuffix) {
		return nil
	}
	var input []byte
	switch {
	case msg.DeduplicationID != "":
		input = append([]byte{'i'}, msg.DeduplicationID...)
	case q.opts.ContentDeduplication:
		input = binary.AppendUvarint([]byte{'c'}, uint64(len(msg.Key)))
		input = append(input, msg.Key...)
		input = append(input, msg.Value...)
	default:
		return nil
	}
	digest := sha256.Sum256(input)
	return append(append(q.key("d", msg.Namespace), 0), digest[:]...)
}

// duplicate returns the offset of the message already published under dk
// within the deduplication window.
func (q *Queue) duplicate(dk []byte) (off uint64, found bool, err error) {
	r, err := q.db.Get(dk)
	if errors.Is(err, levisdb.ErrNotFound) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf("litequeue: deduplicate: %w", err)
	}
	if len(r.Value) != 8 {
		return 0, false, errCorrupt
	}
	return binary.BigEndian.Uint64(r.Value), true, nil
}

// unixCeil rounds t up to whole unix seconds: levisdb keeps deadlines in
// seconds and rejects one in the current second.
func unixCeil(t time.Time) int64 {
	s := t.Unix()
	if t.Nanosecond() > 0 {
		s++
	}
	return s
}

// enqueue commits b together with msg as a new message in namespace st that
// expires at expiresAt unix seconds (0 never), and returns its offset. A FIFO
// message behind a live message of its group starts parked, so claims never
// see more than one message per group. A ctx done before the write aborts it.
// The caller holds st.mu.
func (q *Queue) enqueue(ctx context.Context, b *levisdb.Batch, st *nsState, msg Message, expiresAt int64) (uint64, error) {
	ns := st.name
	off, err := q.nextOffset(st)
	if err != nil {
		return 0, err
	}
	now := time.Now().UnixMilli()
	visibleAt, kind := now, groupOwn
	if strings.HasSuffix(ns, fifoSuffix) {
		gk := q.groupKey(ns, msg, off)
		blocked, until, err := q.blocked(ns, gk, now)
		if err != nil {
			return 0, err
		}
		if blocked {
			visibleAt, kind = until, groupDormant
		}
		b.Put(levisdb.PutOptions{Key: gk, Value: groupValue(visibleAt, kind), ExpiresAt: expiresAt})
	}
	b.Put(levisdb.PutOptions{Key: q.msgKey(ns, off), Value: encodeMessage(msg), ExpiresAt: expiresAt})
	b.Put(levisdb.PutOptions{
		Key:       q.visKey(ns, visibleAt, off),
		Value:     visValue(0, kind),
		ExpiresAt: expiresAt,
	})
	b.Put(levisdb.PutOptions{Key: q.key("n", ns), Value: binary.BigEndian.AppendUint64(nil, off+1)})
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if err := q.db.Write(b); err != nil {
		return 0, fmt.Errorf("litequeue: enqueue: %w", err)
	}
	st.next, st.loaded = off+1, true
	q.notify()
	return off, nil
}

// ConsumeOptions limits what one Consume call hands out. A nil limiter does
// not limit. Pass the same Limiter to several Consume calls to share it.
type ConsumeOptions struct {
	// Limiter caps all sends; while it is full the consumer waits.
	Limiter *Limiter
	// KeyLimiter caps sends per Message.Key. A message whose key is full is
	// parked until the key may send, without counting a receive.
	KeyLimiter *Limiter
}

// Consume streams visible messages of namespaces, one from each in turn, until
// ctx is cancelled, the queue is closed, or the database fails.
func (q *Queue) Consume(ctx context.Context, opts ConsumeOptions, namespaces ...string) (<-chan Message, error) {
	if len(namespaces) == 0 {
		return nil, ErrInvalidNamespace
	}
	namespaces = slices.Clone(namespaces)
	for _, ns := range namespaces {
		if err := validateNamespace(ns); err != nil {
			return nil, err
		}
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.isClosed {
		return nil, ErrClosed
	}
	out := make(chan Message)
	q.wg.Add(1)
	go q.consume(ctx, opts, namespaces, out)
	return out, nil
}

func (q *Queue) consume(ctx context.Context, opts ConsumeOptions, namespaces []string, out chan<- Message) {
	defer q.wg.Done()
	defer close(out)
	// next is the namespace whose turn is next; a pass that claims nothing,
	// say while the limiter is full, keeps it.
	next := 0
	for {
		// Taken before scanning so a publish or refund during the scan still
		// wakes us.
		q.mu.Lock()
		wake := q.wake
		q.mu.Unlock()
		freed := opts.Limiter.changed()

		claimed := false
		var wakeAt int64
		start := next
		for i := range namespaces {
			if ctx.Err() != nil {
				return
			}
			turn := (start + i) % len(namespaces)
			c, nsWakeAt, err := q.claimFor(namespaces[turn], opts, true)
			if err != nil {
				return
			}
			if c.d == nil {
				if nsWakeAt > 0 && (wakeAt == 0 || nsWakeAt < wakeAt) {
					wakeAt = nsWakeAt
				}
				if c.limited {
					// Ready but the limiter is full: it keeps its turn, and no
					// later namespace may take the next send.
					next = turn
					break
				}
				continue
			}
			claimed = true
			next = (turn + 1) % len(namespaces)
			if !q.handOver(ctx, c, out) {
				return
			}
		}
		if claimed {
			continue
		}
		var timer <-chan time.Time
		if wakeAt > 0 {
			timer = time.After(time.Until(time.UnixMilli(wakeAt)))
		}
		select {
		case <-wake:
		case <-timer:
		case <-freed:
		case <-ctx.Done():
			return
		case <-q.closed:
			return
		}
	}
}

// handOver sends the claim c to out and resolves its pending send. A send
// given up puts the message back uncounted, unless a later claim or a
// settlement took the delivery over. It reports false when the consumer must
// stop.
func (q *Queue) handOver(ctx context.Context, c claimed, out chan<- Message) bool {
	h := c.d.handover
	var expiry <-chan time.Time
	if !c.msg.ExpiresAt.IsZero() {
		expiry = time.After(time.Until(c.msg.ExpiresAt))
	}
	stop := false
	// Never hand out an expired or withdrawn message, nor one to a consumer
	// already stopped: such a send is not offered, and the select ends one that
	// waits past it.
	switch {
	case ctx.Err() != nil || isClosed(q.closed):
		stop = true
	case isClosed(h.withdraw):
	case !c.msg.ExpiresAt.IsZero() && !time.Now().Before(c.msg.ExpiresAt):
	default:
		select {
		case out <- c.msg:
			h.sent, h.sentAt = true, time.Now().UnixMilli()
		case <-h.withdraw:
		case <-expiry:
		case <-ctx.Done():
			stop = true
		case <-q.closed:
			stop = true
		}
	}
	close(h.done)
	// A failed write means the database failed: the consumer stops, and the
	// message comes back when its lease ends.
	if !h.sent {
		return q.unclaim(c) == nil && !stop
	}
	// Sent: its rate-limit sends are made and never given back. Nothing else
	// changes the tokens of a sent claim.
	c.d.global.commit(globalLim, c.d.gtoken)
	c.d.keys.commit(c.d.key, c.d.token)
	// AutoAck deletes only after the handover, so a cancelled send above keeps
	// the message and a crash before this point redelivers it.
	if q.opts.AutoAck {
		return q.drop(c) == nil
	}
	return q.confirm(c.d) == nil
}

// isClosed reports whether ch is closed.
func isClosed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

// claimed is a claim not yet handed over. Without one, limited reports that
// a message was ready but the global limiter was full.
type claimed struct {
	msg     Message
	d       *delivery
	limited bool
}

// claim is claimFor with only a per-key limit, for a caller that hands the
// message over itself.
func (q *Queue) claim(ns string, keys *Limiter) (claimed, int64, error) {
	return q.claimFor(ns, ConsumeOptions{KeyLimiter: keys}, false)
}

// claimFor takes the first visible message of ns and hides it for AckTimeout +
// RetryBackoff, taking one send from opts.Limiter and one from
// opts.KeyLimiter for its key. A message whose key is full is parked until the
// key may send. With pending the claim is a pending send to a consumer, which
// a later claim or settlement can withdraw. When nothing can be claimed it
// returns an empty claim, limited when the global limiter is full, and when to
// look again in unix ms, or 0 to wait for a publish.
func (q *Queue) claimFor(ns string, opts ConsumeOptions, pending bool) (c claimed, wakeAt int64, err error) {
	var refs []parkRef
	defer func() {
		if c.d == nil || c.d.handover == nil {
			wakeParked(q, refs)
		} else if len(refs) > 0 {
			// Waking takes namespace locks, whose holders may wait for this
			// pending send: it must stay withdrawable meanwhile.
			go wakeParked(nil, refs)
		}
	}()
	st := q.state(ns)
	st.mu.Lock()
	defer st.mu.Unlock()
	q.reap()
	if err := q.thaw(st); err != nil {
		return claimed{}, 0, err
	}
	// Due FIFO schedules come first, before a look at what is visible.
	resumeAt, err := q.resume(ns, time.Now().UnixMilli())
	if err != nil {
		return claimed{}, 0, err
	}
	for {
		select {
		case <-q.closed:
			return claimed{}, 0, nil
		default:
		}
		vk, count, err := q.head(ns)
		if err != nil || vk == nil {
			return claimed{}, resumeAt, err
		}
		now := time.Now().UnixMilli()
		if visibleAt, _ := splitVisKey(vk); visibleAt > now {
			if resumeAt > 0 {
				visibleAt = min(visibleAt, resumeAt)
			}
			return claimed{}, visibleAt, nil
		}
		// Taken only with a message to claim, and given back when it turns out
		// unsendable, so the global spacing holds between actual claims.
		wait, token := opts.Limiter.reserve(globalLim)
		if wait > 0 {
			return claimed{limited: true}, time.Now().UnixMilli() + ceilMs(wait), nil
		}
		c, back, err := q.claimHead(ns, vk, count, opts.KeyLimiter, pending)
		refs = append(refs, back...)
		if err != nil || c.d == nil {
			opts.Limiter.refund(globalLim, token)
			if err != nil {
				return claimed{}, 0, err
			}
			continue
		}
		c.d.global, c.d.gtoken = opts.Limiter, token
		if pending {
			c.d.handover = &handover{withdraw: make(chan struct{}), done: make(chan struct{})}
		}
		q.inflight.Store(c.d.id, c.d)
		return c, 0, nil
	}
}

// claimHead leases the message of vk, the visible first entry of ns received
// count times, or retires, parks or drops it and returns an empty claim. A
// pending claim stores the count unchanged until its consumer receives the
// message. It returns messages to wake once no namespace lock is held. The
// caller holds the lock of ns.
func (q *Queue) claimHead(ns string, vk []byte, count uint64, keys *Limiter, pending bool) (_ claimed, refs []parkRef, err error) {
	_, off := splitVisKey(vk)
	now := time.Now().UnixMilli()
	mk := q.msgKey(ns, off)
	r, err := q.db.Get(mk)
	if errors.Is(err, levisdb.ErrNotFound) {
		if err := q.db.Delete(vk); err != nil {
			return claimed{}, nil, fmt.Errorf("litequeue: drop orphan: %w", err)
		}
		return claimed{}, nil, nil
	}
	if err != nil {
		return claimed{}, nil, fmt.Errorf("litequeue: claim: %w", err)
	}
	msg, err := decodeMessage(r.Value)
	if err != nil {
		return claimed{}, nil, err
	}
	id := fmt.Sprintf("%s/%d", ns, off)
	q.leaveWait(id) // visible, so no longer parked on any key
	var prev *receipt
	if v, ok := q.inflight.Load(id); ok {
		// The entry is visible, so the earlier claim's lease has ended. Its
		// stored count may not show its receive yet.
		old := v.(*delivery)
		sent, back := q.takeOver(old)
		refs = back
		count, prev = old.count, old.prev // a send given up is no receive
		switch {
		case !sent:
		case q.opts.AutoAck:
			// Its consumer is about to delete it: do that instead of redelivering.
			return claimed{}, refs, q.remove(old)
		case old.late() && old.handover.sentAt+q.hideMs > now:
			// Received after the lease ended, which started a new lease that
			// its consumer has yet to write.
			return claimed{}, refs, q.revisit(old, old.handover.sentAt+q.hideMs, old.count+1, groupOwn)
		default:
			count++
			prev = &receipt{count: old.count, keys: old.keys, key: old.key}
		}
		q.inflight.Delete(id)
	}
	d := &delivery{
		id:        id,
		ns:        ns,
		off:       off,
		msgKey:    mk,
		visKey:    vk,
		count:     count,
		expiresAt: r.ExpiresAt,
		prev:      prev,
	}
	if strings.HasSuffix(ns, fifoSuffix) {
		d.groupKey = q.groupKey(ns, msg, off)
	}
	if q.exhausted(ns, count) {
		return claimed{}, refs, q.retire(d, msg)
	}
	if d.groupKey != nil {
		blocked, until, err := q.blocked(ns, d.groupKey, now)
		if err != nil {
			return claimed{}, refs, err
		}
		if blocked {
			// The followers behind it cannot come first before it expires
			// either: carry the schedule on from here, a batch at a time.
			var more func(b *levisdb.Batch) error
			if d.expiresAt > 0 {
				atMs := max(until, d.expiresAt*1000)
				more = func(b *levisdb.Batch) error { return q.wakeFollowerBy(b, ns, d.groupKey, atMs) }
			}
			return claimed{}, refs, q.revisitWith(d, until, count, groupDormant, more)
		}
	}
	if keys != nil {
		// ponytail: in a standard namespace every waiting message of a full key
		// is re-parked each time the key wakes; a ".fifo" namespace exposes only
		// one message per group, or add per-message slot reservations if that
		// write rate matters.
		k := limKey{key: string(msg.Key)}
		token, err := q.reserveKey(keys, k, d)
		if err != nil || token == nil {
			return claimed{}, refs, err
		}
		d.keys, d.key, d.token = keys, k, token
	}
	d.lease = now + q.hideMs
	newVK := q.visKey(ns, d.lease, off)
	stored := count + 1
	if pending {
		stored = count
	}
	expired, err := q.commitLive(d, func(b *levisdb.Batch) error {
		b.Delete(vk)
		b.Put(levisdb.PutOptions{Key: newVK, Value: visValue(stored, groupOwn), ExpiresAt: r.ExpiresAt})
		if d.groupKey == nil {
			return nil
		}
		b.Put(levisdb.PutOptions{Key: d.groupKey, Value: groupValue(d.lease, groupOwn), ExpiresAt: r.ExpiresAt})
		if r.ExpiresAt == 0 {
			return nil
		}
		return q.wakeFollowerBy(b, ns, d.groupKey, r.ExpiresAt*1000)
	})
	if err != nil || expired {
		refs = append(refs, q.giveBack(d)...)
		if err != nil {
			return claimed{}, refs, fmt.Errorf("litequeue: claim: %w", err)
		}
		return claimed{}, refs, nil
	}
	d.visKey = newVK
	msg.ID = id
	msg.Namespace = ns
	if r.ExpiresAt > 0 {
		msg.ExpiresAt = time.Unix(r.ExpiresAt, 0)
	}
	return claimed{msg: msg, d: d}, refs, nil
}

// reserveKey takes one send of key k from keys for the claim d, or parks its
// message until k may send and returns a nil token. The message is registered
// as a waiter before it is parked, and a refund between the failed reserve and
// the registration makes it check the key again, so a refund always finds a
// message parked on a key it frees. The caller holds the lock of d.ns.
func (q *Queue) reserveKey(keys *Limiter, k limKey, d *delivery) (*slot, error) {
	for {
		seen := keys.refunded()
		wait, token := keys.reserve(k)
		if wait == 0 {
			keys.unpark(k, q, d.id)
			return token, nil
		}
		at := time.Now().UnixMilli() + ceilMs(wait)
		stale := at
		if d.expiresAt > 0 {
			stale = min(stale, d.expiresAt*1000)
		}
		r := parkRef{
			q:        q,
			ns:       d.ns,
			off:      d.off,
			at:       stale,
			reg:      regSeq.Add(1),
			visKey:   q.visKey(d.ns, at, d.off),
			groupKey: d.groupKey,
		}
		if !keys.park(k, d.id, r, seen) {
			continue
		}
		err := q.revisit(d, at, d.count, keyParked)
		if err != nil || d.expired() {
			// Not parked after all: the write failed, or the message expired
			// and was deleted instead.
			keys.unparkReg(k, q, d.id, r.reg)
		}
		return nil, err
	}
}

// takeOver resolves the pending send of d for a caller about to change d. A
// send given up reached nobody, so its rate-limit sends are given back; it
// returns messages to wake once no namespace lock is held. The caller holds
// the lock of d.ns.
func (q *Queue) takeOver(d *delivery) (sent bool, refs []parkRef) {
	if d.settle() {
		return true, nil
	}
	return false, q.giveBack(d)
}

// giveBack refunds the sends the claim of d took, once. When its key got a send
// back it returns the messages parked on that key, to wake once no namespace
// lock is held. The caller holds the lock of d.ns.
func (q *Queue) giveBack(d *delivery) []parkRef {
	d.global.refund(globalLim, d.gtoken)
	returned := d.keys.refund(d.key, d.token)
	d.token, d.gtoken = nil, nil
	if !returned {
		return nil
	}
	return d.keys.unparkAll(d.key)
}

// wakeParked makes messages parked on a key that got a send back visible now,
// in whichever queue parked them, so their claims check the key again. A
// message moved or deleted meanwhile is left alone, and a failed write leaves
// it parked until its time. self is a queue whose Close waits for the caller,
// so its messages wake even while it closes; another queue's wake only while it
// is open. The caller holds no namespace lock.
func wakeParked(self *Queue, refs []parkRef) {
	now := time.Now().UnixMilli()
	for _, r := range refs {
		if r.q == self {
			r.q.wakeAt(r, now)
		} else if r.q.enter() == nil {
			r.q.wakeAt(r, now)
			r.q.ops.Done()
		}
	}
}

// wakeAt makes the message r of q, parked on a key, visible at atMs.
func (q *Queue) wakeAt(r parkRef, atMs int64) {
	st := q.state(r.ns)
	st.mu.Lock()
	defer st.mu.Unlock()
	v, err := q.db.Get(r.visKey)
	if err != nil {
		return
	}
	count, _, err := splitVisValue(v.Value)
	if err != nil {
		return
	}
	d := &delivery{
		ns:        r.ns,
		off:       r.off,
		msgKey:    q.msgKey(r.ns, r.off),
		visKey:    r.visKey,
		groupKey:  r.groupKey,
		expiresAt: v.ExpiresAt,
	}
	if q.revisit(d, atMs, count, groupOwn) == nil {
		q.notify()
	}
}

// thaw makes the messages of st that an earlier Queue parked on a full key
// visible now, once: the limiter that parked them kept its state in memory,
// so their claims check the current limiter instead. The caller holds st.mu.
func (q *Queue) thaw(st *nsState) error {
	if st.thawed {
		return nil
	}
	ns := st.name
	now := time.Now().UnixMilli()
	end := q.visPrefix(ns)
	end[len(end)-1]++
	it, err := q.db.NewRangeIterator(levisdb.IterOptions{Start: q.visKey(ns, now, 0), End: end})
	if err != nil {
		return fmt.Errorf("litequeue: thaw: %w", err)
	}
	var frozen []*delivery
	var corrupt error
	for it.Next() {
		if len(it.Key()) != len(end)+16 {
			corrupt = errCorrupt
			break
		}
		count, kind, err := splitVisValue(it.Value())
		if err != nil || kind != keyParked {
			continue // a corrupt value is reported when it comes first
		}
		vk := bytes.Clone(it.Key())
		_, off := splitVisKey(vk)
		frozen = append(frozen, &delivery{
			ns:        ns,
			off:       off,
			msgKey:    q.msgKey(ns, off),
			visKey:    vk,
			count:     count,
			expiresAt: it.ExpiresAt(),
		})
	}
	if err := errors.Join(it.Error(), it.Close()); err != nil {
		return fmt.Errorf("litequeue: thaw: %w", err)
	}
	if corrupt != nil {
		return corrupt
	}
	for _, d := range frozen {
		r, err := q.db.Get(d.msgKey)
		if errors.Is(err, levisdb.ErrNotFound) {
			continue // an orphan: the claim that reaches it drops it
		}
		if err != nil {
			return fmt.Errorf("litequeue: thaw: %w", err)
		}
		if strings.HasSuffix(ns, fifoSuffix) {
			msg, err := decodeMessage(r.Value)
			if err != nil {
				return err
			}
			d.groupKey = q.groupKey(ns, msg, d.off)
		}
		if err := q.revisit(d, now, d.count, groupOwn); err != nil {
			return err
		}
	}
	st.thawed = true
	return nil
}

// reap drops deliveries whose message expired, at most once per reapEvery. A
// pending send ends itself at the message's expiry, and the consumer of a send
// given up still owns its delivery until it gives the sends back.
func (q *Queue) reap() {
	now := time.Now()
	next := q.nextReap.Load()
	if now.UnixMilli() < next || !q.nextReap.CompareAndSwap(next, now.Add(reapEvery).UnixMilli()) {
		return
	}
	q.pruneWaits(now.UnixMilli())
	q.inflight.Range(func(id, v any) bool {
		d := v.(*delivery)
		// sent is safe to read once pending is false: done is closed after it.
		if d.expired() && !d.pending() && (d.handover == nil || d.handover.sent) {
			q.inflight.CompareAndDelete(id, v)
		}
		return true
	})
}

// commitLive writes the batch build makes, which rewrites the live message of
// d. When levisdb rejects it because a deadline passed meanwhile, the message
// is deleted if it is the one that expired, and expired is true; otherwise the
// batch is rebuilt from the current state and written again.
func (q *Queue) commitLive(d *delivery, build func(b *levisdb.Batch) error) (expired bool, err error) {
	for {
		var b levisdb.Batch
		if err := build(&b); err != nil {
			return false, err
		}
		err := q.db.Write(&b)
		if !errors.Is(err, levisdb.ErrInvalidTTL) {
			return false, err
		}
		if d.expired() {
			return true, q.remove(d)
		}
	}
}

// exhausted reports whether a message received count times has used its last
// retry. Dead-letter namespaces never exhaust, so a message is moved at most once.
func (q *Queue) exhausted(ns string, count uint64) bool {
	return q.opts.MaxRetries > 0 && count > uint64(q.opts.MaxRetries) && !strings.HasSuffix(ns, dlqSuffix)
}

// retire removes an exhausted message, moving its stored record to the
// dead-letter namespace when DeadLetter is set. Only a message past its own
// deadline is removed without the move. The caller holds the lock of d.ns.
func (q *Queue) retire(d *delivery, msg Message) error {
	if !q.opts.DeadLetter {
		return q.remove(d)
	}
	dlq := q.state(fmt.Sprintf("%s%s", d.ns, dlqSuffix))
	for {
		if d.expired() {
			return q.remove(d)
		}
		var b levisdb.Batch
		deleteMessage(&b, d)
		promoted, err := q.promotion(&b, d)
		if err != nil {
			return err
		}
		dlq.mu.Lock()
		_, err = q.enqueue(context.Background(), &b, dlq, msg, d.expiresAt)
		dlq.mu.Unlock()
		if errors.Is(err, levisdb.ErrInvalidTTL) {
			continue // a deadline passed meanwhile: rebuild from the current state
		}
		if err != nil {
			return err
		}
		if promoted {
			q.notify()
		}
		return nil
	}
}

// unclaim makes a claimed but never delivered message visible now without
// counting the claim as a receive, and gives its sends back. A claim
// superseded meanwhile, by a later claim or a settlement, is left alone.
func (q *Queue) unclaim(c claimed) error {
	var refs []parkRef
	defer func() { wakeParked(q, refs) }()
	st := q.state(c.d.ns)
	st.mu.Lock()
	defer st.mu.Unlock()
	if !q.owns(c.d) {
		return nil
	}
	refs = q.giveBack(c.d)
	return q.requeue(c.d, 0, c.d.count)
}

// confirm stores the receive of a delivery its consumer got, unless another
// claim or a settlement took the message meanwhile. A receive after the lease
// ended starts a new lease at the receive, as a claim taking it over would,
// however long confirm waited for the lock.
func (q *Queue) confirm(d *delivery) error {
	st := q.state(d.ns)
	st.mu.Lock()
	defer st.mu.Unlock()
	if !q.owns(d) {
		return nil
	}
	lease := d.lease
	if d.late() {
		lease = d.handover.sentAt + q.hideMs
	}
	return q.revisit(d, lease, d.count+1, groupOwn)
}

// owns reports whether d is still the current delivery of its message. The
// caller holds the lock of d.ns.
func (q *Queue) owns(d *delivery) bool {
	v, ok := q.inflight.Load(d.id)
	return ok && v.(*delivery) == d
}

// settleInflight runs settle on the current delivery of in-flight message id
// under its namespace lock, once its pending send is resolved, with the
// receipt of the delivery its caller got: the current one when it was sent,
// else the one it replaced. With neither, no consumer holds the message, and
// it returns ErrNotFound; the given-up send puts the message back.
func (q *Queue) settleInflight(id string, settle func(d *delivery, got receipt) error) error {
	if err := q.enter(); err != nil {
		return err
	}
	defer q.ops.Done()
	if q.opts.AutoAck {
		return ErrNotFound
	}
	v, ok := q.inflight.Load(id)
	if !ok {
		return ErrNotFound
	}
	var refs []parkRef
	defer func() { wakeParked(q, refs) }()
	st := q.state(v.(*delivery).ns)
	st.mu.Lock()
	defer st.mu.Unlock()
	// Reloaded: an ack or redelivery may have changed it while we waited.
	if v, ok = q.inflight.Load(id); !ok {
		return ErrNotFound
	}
	d := v.(*delivery)
	sent, refs := q.takeOver(d)
	switch {
	case sent:
		return settle(d, receipt{count: d.count, keys: d.keys, key: d.key})
	case d.prev != nil:
		return settle(d, *d.prev)
	default:
		return ErrNotFound
	}
}

// Nack makes a delivered message visible again after RetryBackoff.
func (q *Queue) Nack(id string) error {
	return q.settleInflight(id, func(d *delivery, got receipt) error {
		return q.requeue(d, q.opts.RetryBackoff, got.count+1)
	})
}

// NackAfter makes a delivered message visible again after d without counting
// the delivery toward MaxRetries, and makes its key wait d in the KeyLimiter of
// the consumer that delivered it, as when a rate-limited API says retry after d.
func (q *Queue) NackAfter(id string, d time.Duration) error {
	if d < 0 {
		return fmt.Errorf("%w: NackAfter delay must not be negative", ErrInvalidOptions)
	}
	return q.settleInflight(id, func(f *delivery, got receipt) error {
		if err := q.requeue(f, d, got.count); err != nil {
			return err
		}
		got.keys.block(got.key, d)
		return nil
	})
}

// requeue moves an in-flight message to visible after delay with the given
// receive count and ends its delivery. The caller holds the lock of f.ns.
func (q *Queue) requeue(f *delivery, delay time.Duration, count uint64) error {
	if err := q.revisit(f, time.Now().UnixMilli()+ceilMs(delay), count, groupOwn); err != nil {
		return err
	}
	q.inflight.CompareAndDelete(f.id, f)
	q.notify()
	return nil
}

// revisit moves the visibility entry of d to visibleAtMs with the given
// receive count, keeping its deadline; kind says why a FIFO message waits.
// The caller holds the lock of d.ns.
func (q *Queue) revisit(d *delivery, visibleAtMs int64, count uint64, kind byte) error {
	return q.revisitWith(d, visibleAtMs, count, kind, nil)
}

// revisitWith is revisit that also adds the writes of more, when not nil, to
// the same batch.
func (q *Queue) revisitWith(d *delivery, visibleAtMs int64, count uint64, kind byte, more func(b *levisdb.Batch) error) error {
	vk := q.visKey(d.ns, visibleAtMs, d.off)
	_, err := q.commitLive(d, func(b *levisdb.Batch) error {
		if !bytes.Equal(vk, d.visKey) {
			b.Delete(d.visKey)
		}
		b.Put(levisdb.PutOptions{Key: vk, Value: visValue(count, kind), ExpiresAt: d.expiresAt})
		if d.groupKey != nil {
			b.Put(levisdb.PutOptions{Key: d.groupKey, Value: groupValue(visibleAtMs, kind), ExpiresAt: d.expiresAt})
		}
		if more == nil {
			return nil
		}
		return more(b)
	})
	if err != nil {
		return fmt.Errorf("litequeue: revisit: %w", err)
	}
	d.visKey = vk
	return nil
}

// Ack deletes a delivered message.
func (q *Queue) Ack(id string) error {
	return q.settleInflight(id, func(d *delivery, _ receipt) error {
		return q.remove(d)
	})
}

// Namespaces lists every namespace ever published to, sorted, drained ones
// included: it reads the offset counters, which are never deleted.
func (q *Queue) Namespaces() (namespaces []string, err error) {
	if err := q.enter(); err != nil {
		return nil, err
	}
	defer q.ops.Done()
	start := q.key("n", "")
	end := bytes.Clone(start)
	end[len(end)-1]++
	it, err := q.db.NewRangeIterator(levisdb.IterOptions{Start: start, End: end})
	if err != nil {
		return nil, fmt.Errorf("litequeue: namespaces: %w", err)
	}
	defer func() {
		err = errors.Join(err, it.Close())
	}()
	for it.Next() {
		namespaces = append(namespaces, string(it.Key()[len(start):]))
	}
	return namespaces, it.Error()
}

// drop deletes a message handed over under AutoAck, unless its claim was
// superseded meanwhile.
func (q *Queue) drop(c claimed) error {
	st := q.state(c.d.ns)
	st.mu.Lock()
	defer st.mu.Unlock()
	if !q.owns(c.d) {
		return nil
	}
	return q.remove(c.d)
}

// remove deletes the message of d and, in the same batch, promotes its FIFO
// successor, then ends the delivery. A batch rejected because a deadline
// passed meanwhile is rebuilt from the current state. The caller holds the
// lock of d.ns.
func (q *Queue) remove(d *delivery) error {
	for {
		var b levisdb.Batch
		deleteMessage(&b, d)
		promoted, err := q.promotion(&b, d)
		if err != nil {
			return err
		}
		err = q.db.Write(&b)
		if errors.Is(err, levisdb.ErrInvalidTTL) {
			continue
		}
		if err != nil {
			return fmt.Errorf("litequeue: remove: %w", err)
		}
		q.inflight.CompareAndDelete(d.id, d)
		if promoted {
			q.notify()
		}
		return nil
	}
}

func deleteMessage(b *levisdb.Batch, d *delivery) {
	b.Delete(d.msgKey)
	b.Delete(d.visKey)
	if d.groupKey != nil {
		b.Delete(d.groupKey)
	}
}

// blocked reports whether an earlier message of the same FIFO group is live,
// so the message at gk must wait, and until when it parks: the earlier
// message's expiry, but no later than dormantMs from now. Group entries whose
// message is gone are deleted on the way.
func (q *Queue) blocked(ns string, gk []byte, now int64) (bool, int64, error) {
	start, end := groupRange(gk)
	for {
		first, _, err := q.first(start, end)
		if err != nil || first == nil || bytes.Equal(first, gk) {
			return false, 0, err
		}
		r, err := q.db.Get(q.msgKey(ns, binary.BigEndian.Uint64(first[len(first)-8:])))
		if errors.Is(err, levisdb.ErrNotFound) {
			if err := q.db.Delete(first); err != nil {
				return false, 0, fmt.Errorf("litequeue: drop orphan: %w", err)
			}
			continue
		}
		if err != nil {
			return false, 0, fmt.Errorf("litequeue: group: %w", err)
		}
		until := now + q.dormantMs
		if r.ExpiresAt > 0 {
			until = min(until, r.ExpiresAt*1000)
		}
		return true, max(until, now+1), nil
	}
}

// gone reports whether the message at off of ns is gone, once a read of
// another of its rows found nothing. The rows of a message share its deadline,
// which can pass between two reads, so a message read live a moment ago may
// have expired since.
func (q *Queue) gone(ns string, off uint64) (bool, error) {
	_, err := q.db.Get(q.msgKey(ns, off))
	if errors.Is(err, levisdb.ErrNotFound) {
		return true, nil
	}
	if err != nil {
		return false, fmt.Errorf("litequeue: read: %w", err)
	}
	return false, nil
}

// promotion adds to b the writes that make the successor of d in its FIFO
// group visible now, when d heads the group and the successor is parked behind
// it, and reports whether it did. A successor delayed, parked on a full key or
// in flight keeps its schedule. Group entries whose message is gone are
// deleted in b. The caller holds the lock of d.ns.
func (q *Queue) promotion(b *levisdb.Batch, d *delivery) (promoted bool, err error) {
	if d.groupKey == nil {
		return false, nil
	}
	start, end := groupRange(d.groupKey)
	it, err := q.db.NewRangeIterator(levisdb.IterOptions{Start: start, End: end})
	if err != nil {
		return false, fmt.Errorf("litequeue: scan: %w", err)
	}
	defer func() {
		err = errors.Join(err, it.Close())
	}()
	nowMs := time.Now().UnixMilli()
	for it.Next() {
		gk := bytes.Clone(it.Key())
		off := binary.BigEndian.Uint64(gk[len(gk)-8:])
		if off == d.off {
			continue
		}
		visibleAt, kind, err := splitGroupValue(it.Value())
		if err != nil {
			return false, err
		}
		if _, err := q.db.Get(q.msgKey(d.ns, off)); errors.Is(err, levisdb.ErrNotFound) {
			b.Delete(gk)
			continue
		} else if err != nil {
			return false, fmt.Errorf("litequeue: promote: %w", err)
		}
		// The first live message: before d, d never headed the group.
		if off < d.off || kind != groupDormant {
			return false, nil
		}
		vk := q.visKey(d.ns, visibleAt, off)
		r, err := q.db.Get(vk)
		if errors.Is(err, levisdb.ErrNotFound) {
			if gone, err := q.gone(d.ns, off); err != nil || !gone {
				return false, err
			}
			b.Delete(gk)
			continue
		}
		if err != nil {
			return false, fmt.Errorf("litequeue: promote: %w", err)
		}
		count, _, err := splitVisValue(r.Value)
		if err != nil {
			return false, err
		}
		b.Delete(vk)
		b.Put(levisdb.PutOptions{Key: q.visKey(d.ns, nowMs, off), Value: visValue(count, groupOwn), ExpiresAt: r.ExpiresAt})
		b.Put(levisdb.PutOptions{Key: gk, Value: groupValue(nowMs, groupOwn), ExpiresAt: r.ExpiresAt})
		if r.ExpiresAt > 0 {
			if err := q.wakeFollowerBy(b, d.ns, gk, r.ExpiresAt*1000); err != nil {
				return false, err
			}
		}
		return true, nil
	}
	return false, it.Error()
}

// wakeFollowerBy adds to b the writes that make the live messages after gk in
// its FIFO group, when parked behind it, check again by the time every message
// before them has expired: atMs, when the message at gk expires, or a later
// follower's expiry. A follower that expires by the time it would check is
// left alone: it never checks, and the next one takes its place. It stops at
// the first follower that never expires, which only removal ends and
// promotion follows, and after rescheduling followerBatch followers or
// followerBytes of writes, so b stays small: the last one rescheduled outlives
// its check and carries on then. Group entries whose message is gone are
// deleted in b.
// ponytail: followers expiring before their check are read but not counted,
// so a long run of them is read in full; count reads too if that shows up.
func (q *Queue) wakeFollowerBy(b *levisdb.Batch, ns string, gk []byte, atMs int64) (err error) {
	_, end := groupRange(gk)
	it, err := q.db.NewRangeIterator(levisdb.IterOptions{Start: append(bytes.Clone(gk), 0), End: end})
	if err != nil {
		return fmt.Errorf("litequeue: scan: %w", err)
	}
	defer func() {
		err = errors.Join(err, it.Close())
	}()
	written, size := 0, 0
	for written < followerBatch && size < followerBytes && it.Next() {
		fk := bytes.Clone(it.Key())
		off := binary.BigEndian.Uint64(fk[len(fk)-8:])
		visibleAt, kind, err := splitGroupValue(it.Value())
		if err != nil {
			return err
		}
		if _, err := q.db.Get(q.msgKey(ns, off)); errors.Is(err, levisdb.ErrNotFound) {
			b.Delete(fk)
			size += len(fk)
			continue
		} else if err != nil {
			return fmt.Errorf("litequeue: follower: %w", err)
		}
		if kind != groupDormant {
			return nil
		}
		vk := q.visKey(ns, visibleAt, off)
		r, err := q.db.Get(vk)
		if errors.Is(err, levisdb.ErrNotFound) {
			if gone, err := q.gone(ns, off); err != nil || !gone {
				return err
			}
			b.Delete(fk)
			size += len(fk)
			continue
		}
		if err != nil {
			return fmt.Errorf("litequeue: follower: %w", err)
		}
		if r.ExpiresAt > 0 && r.ExpiresAt*1000 <= atMs {
			continue // gone before it would check
		}
		if visibleAt > atMs {
			b.Delete(vk)
			b.Put(levisdb.PutOptions{Key: q.visKey(ns, atMs, off), Value: r.Value, ExpiresAt: r.ExpiresAt})
			b.Put(levisdb.PutOptions{Key: fk, Value: groupValue(atMs, groupDormant), ExpiresAt: r.ExpiresAt})
			written++
			size += 2*len(vk) + 2*len(fk) + len(r.Value) + 64
		}
		if r.ExpiresAt == 0 {
			return nil
		}
		atMs = r.ExpiresAt * 1000
	}
	if (written >= followerBatch || size >= followerBytes) && it.Next() {
		// Work remains. The followers just rescheduled may all expire before a
		// claim runs, so the group's next check is a row of its own, without a
		// deadline, that the next claim of ns processes once due.
		b.Put(levisdb.PutOptions{Key: q.resumeKey(ns, atMs, it.Key()), Value: []byte{}})
	}
	return it.Error()
}

// resumeKey is the continuation of a FIFO group's schedule: at atMs, carry on
// from the group entry gk.
func (q *Queue) resumeKey(ns string, atMs int64, gk []byte) []byte {
	k := binary.BigEndian.AppendUint64(append(q.key("r", ns), 0), uint64(atMs))
	return append(k, gk...)
}

// resume carries on the FIFO schedules of ns due by nowMs, up to followerBatch
// of them, and returns when the next one is due, or 0 for none. The caller
// holds the lock of ns.
func (q *Queue) resume(ns string, nowMs int64) (int64, error) {
	start := append(q.key("r", ns), 0)
	end := bytes.Clone(start)
	end[len(end)-1]++
	for range followerBatch {
		rk, _, err := q.first(start, end)
		if err != nil || rk == nil {
			return 0, err
		}
		if len(rk) <= len(start)+16 {
			return 0, errCorrupt
		}
		if at := int64(binary.BigEndian.Uint64(rk[len(start):])); at > nowMs {
			return at, nil
		}
		if err := q.carryOn(ns, rk, rk[len(start)+8:]); err != nil {
			return 0, err
		}
	}
	return nowMs + 1, nil // more are due: look again at once
}

// carryOn processes the continuation rk of the FIFO group of gk: the group's
// first live message, when it waits only on its group, becomes visible now,
// and the schedule of the ones behind it carries on from there. A delay,
// key limit or lease is left alone. The caller holds the lock of ns.
func (q *Queue) carryOn(ns string, rk, gk []byte) error {
	for {
		var b levisdb.Batch
		b.Delete(rk)
		promoted, err := q.restart(&b, ns, gk)
		if err != nil {
			return err
		}
		err = q.db.Write(&b)
		if errors.Is(err, levisdb.ErrInvalidTTL) {
			continue // a deadline passed meanwhile: rebuild from the current state
		}
		if err != nil {
			return fmt.Errorf("litequeue: resume: %w", err)
		}
		if promoted {
			q.notify()
		}
		return nil
	}
}

// restart adds to b the writes of carryOn for the group of gk and reports
// whether a message became visible. Group entries whose message is gone are
// deleted in b.
func (q *Queue) restart(b *levisdb.Batch, ns string, gk []byte) (promoted bool, err error) {
	start, end := groupRange(gk)
	it, err := q.db.NewRangeIterator(levisdb.IterOptions{Start: start, End: end})
	if err != nil {
		return false, fmt.Errorf("litequeue: scan: %w", err)
	}
	defer func() {
		err = errors.Join(err, it.Close())
	}()
	nowMs := time.Now().UnixMilli()
	for it.Next() {
		fk := bytes.Clone(it.Key())
		off := binary.BigEndian.Uint64(fk[len(fk)-8:])
		visibleAt, kind, err := splitGroupValue(it.Value())
		if err != nil {
			return false, err
		}
		r, err := q.db.Get(q.msgKey(ns, off))
		if errors.Is(err, levisdb.ErrNotFound) {
			b.Delete(fk)
			continue
		}
		if err != nil {
			return false, fmt.Errorf("litequeue: resume: %w", err)
		}
		// The first live message: nothing before it holds it back.
		if kind == groupDormant {
			vk := q.visKey(ns, visibleAt, off)
			v, err := q.db.Get(vk)
			if errors.Is(err, levisdb.ErrNotFound) {
				if gone, err := q.gone(ns, off); err != nil || !gone {
					return false, err
				}
				b.Delete(fk)
				continue
			}
			if err != nil {
				return false, fmt.Errorf("litequeue: resume: %w", err)
			}
			count, _, err := splitVisValue(v.Value)
			if err != nil {
				return false, err
			}
			b.Delete(vk)
			b.Put(levisdb.PutOptions{Key: q.visKey(ns, nowMs, off), Value: visValue(count, groupOwn), ExpiresAt: v.ExpiresAt})
			b.Put(levisdb.PutOptions{Key: fk, Value: groupValue(nowMs, groupOwn), ExpiresAt: v.ExpiresAt})
			promoted = true
		}
		if r.ExpiresAt > 0 {
			err = q.wakeFollowerBy(b, ns, fk, r.ExpiresAt*1000)
		}
		return promoted, err
	}
	return false, it.Error()
}

// groupRange spans every entry of the FIFO group of gk; the 9-byte 0xff tail
// sorts after any 8-byte offset.
func groupRange(gk []byte) (start, end []byte) {
	start = gk[:len(gk)-8]
	return start, append(bytes.Clone(start), bytes.Repeat([]byte{0xff}, 9)...)
}

// groupValue is a FIFO group entry: the visibility time in unix ms, then why
// the message waits.
func groupValue(visibleAtMs int64, kind byte) []byte {
	return append(binary.BigEndian.AppendUint64(nil, uint64(visibleAtMs)), kind)
}

func splitGroupValue(v []byte) (visibleAtMs int64, kind byte, err error) {
	if len(v) != 9 {
		return 0, 0, errCorrupt
	}
	return int64(binary.BigEndian.Uint64(v)), v[8], nil
}

// visValue is a visibility entry: the receive count, then why the message
// waits unless it is groupOwn.
func visValue(count uint64, kind byte) []byte {
	v := binary.AppendUvarint(nil, count)
	if kind != groupOwn {
		v = append(v, kind)
	}
	return v
}

func splitVisValue(v []byte) (count uint64, kind byte, err error) {
	count, n := binary.Uvarint(v)
	switch {
	case n <= 0 || len(v) > n+1:
		return 0, 0, errCorrupt
	case len(v) == n+1:
		kind = v[n]
	}
	return count, kind, nil
}

// Close stops every consumer and waits for them and for every Publish, Ack,
// Nack, NackAfter and Namespaces call in progress; it does not close the
// database.
func (q *Queue) Close() error {
	q.mu.Lock()
	if q.isClosed {
		q.mu.Unlock()
		return ErrClosed
	}
	q.isClosed = true
	close(q.closed)
	q.mu.Unlock()
	q.wg.Wait()
	q.ops.Wait()
	// No claim runs any more, so none parks: drop the waiters it left.
	q.mu.Lock()
	limiters := map[*Limiter]struct{}{}
	for _, w := range q.limiters {
		limiters[w.l] = struct{}{}
	}
	q.limiters = nil
	q.mu.Unlock()
	for l := range limiters {
		l.forget(q)
	}
	return nil
}

// waitRec is the key a parked message of a queue waits on under registration
// reg, which stops mattering at at, in unix ms.
type waitRec struct {
	l   *Limiter
	k   limKey
	at  int64
	reg uint64
}

// noteWait records that message id waits on w. The limiter calls it under its
// lock.
func (q *Queue) noteWait(id string, w waitRec) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.limiters != nil { // nil once closed
		q.limiters[id] = w
	}
}

// dropWait forgets that message id waits under registration reg. The limiter
// calls it under its lock.
func (q *Queue) dropWait(id string, reg uint64) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if w, ok := q.limiters[id]; ok && w.reg == reg {
		delete(q.limiters, id)
	}
}

// leaveWait detaches message id from the key it was parked on, whichever
// limiter that was: the message moves on, so nothing is left to wake. The
// caller holds the lock of the message's namespace, so no claim parks it
// meanwhile.
func (q *Queue) leaveWait(id string) {
	q.mu.Lock()
	w, ok := q.limiters[id]
	q.mu.Unlock()
	if ok {
		w.l.unparkReg(w.k, q, id, w.reg)
	}
}

// pruneWaits detaches the parked messages whose registration stopped
// mattering: they are visible or expired by now, so nothing is left to wake. A
// message parked again meanwhile keeps its new registration.
func (q *Queue) pruneWaits(nowMs int64) {
	q.mu.Lock()
	passed := map[string]waitRec{}
	for id, w := range q.limiters {
		if w.at <= nowMs {
			passed[id] = w
		}
	}
	q.mu.Unlock()
	for id, w := range passed {
		w.l.unparkReg(w.k, q, id, w.reg)
	}
}

func (q *Queue) notify() {
	q.mu.Lock()
	defer q.mu.Unlock()
	close(q.wake)
	q.wake = make(chan struct{})
}

// nextOffset returns the next offset of namespace st. The caller holds st.mu.
func (q *Queue) nextOffset(st *nsState) (uint64, error) {
	if st.loaded {
		return st.next, nil
	}
	r, err := q.db.Get(q.key("n", st.name))
	if errors.Is(err, levisdb.ErrNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("litequeue: read offset: %w", err)
	}
	if len(r.Value) != 8 {
		return 0, errCorrupt
	}
	return binary.BigEndian.Uint64(r.Value), nil
}

// head returns the first visibility entry of ns, or a nil key when there is none.
func (q *Queue) head(ns string) (vk []byte, count uint64, err error) {
	start := q.visPrefix(ns)
	end := bytes.Clone(start)
	end[len(end)-1]++
	vk, value, err := q.first(start, end)
	if err != nil || vk == nil {
		return nil, 0, err
	}
	if len(vk) != len(start)+16 {
		return nil, 0, errCorrupt
	}
	count, _, err = splitVisValue(value)
	if err != nil {
		return nil, 0, err
	}
	return vk, count, nil
}

// first returns copies of the first live entry in [start, end), or nil keys.
func (q *Queue) first(start, end []byte) (key, value []byte, err error) {
	it, err := q.db.NewRangeIterator(levisdb.IterOptions{Start: start, End: end})
	if err != nil {
		return nil, nil, fmt.Errorf("litequeue: scan: %w", err)
	}
	defer func() {
		err = errors.Join(err, it.Close())
	}()
	if !it.Next() {
		return nil, nil, it.Error()
	}
	return bytes.Clone(it.Key()), bytes.Clone(it.Value()), nil
}

// key is Prefix + NUL + family + "/" + ns. Prefix holds no NUL, so the NUL
// ends it: two queues with different prefixes never share a key.
func (q *Queue) key(family, ns string) []byte {
	k := make([]byte, 0, len(q.opts.Prefix)+len(family)+len(ns)+19)
	k = append(k, q.opts.Prefix...)
	k = append(k, 0)
	k = append(k, family...)
	k = append(k, '/')
	return append(k, ns...)
}

func (q *Queue) msgKey(ns string, off uint64) []byte {
	return binary.BigEndian.AppendUint64(append(q.key("m", ns), 0), off)
}

func (q *Queue) visPrefix(ns string) []byte {
	return append(q.key("v", ns), 0)
}

// groupKey places a FIFO message in its group's offset-ordered index. The group
// is GroupID, or a hash of Key only when GroupID is empty. It is length-prefixed
// so one group's key range never covers another's ("a" and "ab").
func (q *Queue) groupKey(ns string, msg Message, off uint64) []byte {
	group := msg.GroupID
	if group == "" {
		h := fnv.New128a()
		h.Write(msg.Key) // hash.Hash.Write never returns an error
		group = hex.EncodeToString(h.Sum(nil))
	}
	k := binary.AppendUvarint(append(q.key("g", ns), 0), uint64(len(group)))
	k = append(k, group...)
	return binary.BigEndian.AppendUint64(k, off)
}

// visKey sorts a namespace's entries by visibility time, then offset.
func (q *Queue) visKey(ns string, visibleAtMs int64, off uint64) []byte {
	k := binary.BigEndian.AppendUint64(q.visPrefix(ns), uint64(visibleAtMs))
	return binary.BigEndian.AppendUint64(k, off)
}

func splitVisKey(vk []byte) (visibleAtMs int64, off uint64) {
	tail := vk[len(vk)-16:]
	return int64(binary.BigEndian.Uint64(tail[:8])), binary.BigEndian.Uint64(tail[8:])
}

// encodeMessage stores Key, GroupID and DeduplicationID length-prefixed, then Value.
func encodeMessage(msg Message) []byte {
	b := make([]byte, 0, 3*binary.MaxVarintLen64+len(msg.Key)+len(msg.GroupID)+len(msg.DeduplicationID)+len(msg.Value))
	b = binary.AppendUvarint(b, uint64(len(msg.Key)))
	b = append(b, msg.Key...)
	b = binary.AppendUvarint(b, uint64(len(msg.GroupID)))
	b = append(b, msg.GroupID...)
	b = binary.AppendUvarint(b, uint64(len(msg.DeduplicationID)))
	b = append(b, msg.DeduplicationID...)
	return append(b, msg.Value...)
}

// decodeMessage fills Key, GroupID, DeduplicationID and Value; Key and Value alias b.
func decodeMessage(b []byte) (Message, error) {
	key, rest, err := cutPrefixed(b)
	if err != nil {
		return Message{}, err
	}
	group, rest, err := cutPrefixed(rest)
	if err != nil {
		return Message{}, err
	}
	dedup, value, err := cutPrefixed(rest)
	if err != nil {
		return Message{}, err
	}
	return Message{
		Key:             key,
		GroupID:         string(group),
		DeduplicationID: string(dedup),
		Value:           value,
	}, nil
}

// cutPrefixed splits a uvarint length-prefixed field off b. The field's
// capacity ends with it, so appending to it never overwrites rest.
func cutPrefixed(b []byte) (field, rest []byte, err error) {
	n, sz := binary.Uvarint(b)
	if sz <= 0 || n > uint64(len(b)-sz) {
		return nil, nil, errCorrupt
	}
	b = b[sz:]
	return b[:n:n], b[n:], nil
}

// validateNamespace rejects NUL because it terminates the namespace inside keys.
func validateNamespace(ns string) error {
	if ns == "" || strings.IndexByte(ns, 0) >= 0 {
		return ErrInvalidNamespace
	}
	return nil
}
