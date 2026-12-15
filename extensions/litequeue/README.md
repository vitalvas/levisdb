# litequeue

`go.vitalvas.com/levisdb/extensions/litequeue` is a work queue on top of an open
`*levisdb.DB`, modeled on Amazon Simple Queue Service (SQS). Consumers compete
for messages, and each message goes to one consumer at a time. Delivery is
at-least-once: the queue redelivers a message nobody acked in time, so your
consumers must be idempotent. Queue state lives in the database under
`Options.Prefix` and survives a restart.

## Usage

```go
opts := levisdb.DefaultOptions("./data")
db, err := levisdb.Open(opts)
if err != nil {
	log.Fatal(err)
}
defer db.Close()

queue, err := litequeue.NewQueue(db, litequeue.Options{
	Prefix:       "queue/",
	AckTimeout:   30 * time.Second,
	MaxRetries:   3,
	RetryBackoff: 5 * time.Second,
	AutoAck:      false,
})
if err != nil {
	log.Fatal(err)
}
defer queue.Close()

ctx, cancel := context.WithCancel(context.Background())
defer cancel()

publishNext, err := queue.Publish(ctx, litequeue.Message{
	Namespace: "namespace1",
	Key:       []byte("key1"),
	Value:     []byte("val1"),
})
if err != nil {
	log.Fatal(err)
}
fmt.Println("published, next offset:", publishNext)

msgs, err := queue.Consume(ctx, litequeue.ConsumeOptions{}, "namespace1", "namespace2", "namespace3")
if err != nil {
	log.Fatal(err)
}
for msg := range msgs {
	func(msg litequeue.Message) {
		defer func() {
			if err := queue.Ack(msg.ID); err != nil {
				log.Printf("ack %s: %v", msg.ID, err)
			}
		}()
		fmt.Printf("%s: %s = %s\n", msg.Namespace, msg.Key, msg.Value)
	}(msg)
}
```

## Delivery

Delivery works like this:

- Each namespace has its own offsets, starting at 0. `Publish` returns the next
  offset (the new message's offset + 1). A message ID is `<namespace>/<offset>`;
  treat it as opaque. `Key` is an opaque attribute, such as a chat or channel ID.
- `Publish(ctx, msg)` returns `ctx.Err()` and stores nothing when `ctx` is done
  before the write starts. A write that has started completes.
- `Consume(ctx, opts, namespaces...)` returns a channel and takes one message
  from each namespace in turn. A namespace keeps its turn while the consumer
  waits for its `Limiter`. `opts` sets its rate limits; see
  [Rate limits](#rate-limits). The channel closes when `ctx` is cancelled, when the queue
  closes, or when the database fails. The queue claims a message just before it
  sends it, and the send stays pending until someone reads the channel.
- A pending send ends without a delivery when `ctx` or `Close` cancels it, when
  the message expires, or when it's withdrawn. A send cancelled or withdrawn
  before the consumer starts it is never offered. Once the lease ends, another
  claim of the message withdraws it, and so does an `Ack`, `Nack` or
  `NackAfter` for the message at any time. A send that ends this way doesn't
  count as a delivery and gives its rate-limit sends back. A send received
  after its lease ended starts a new lease at the receive, and no other
  consumer can claim the message in between. An expired message is never handed out.
- The queue stores a delivery only once a consumer receives the message. If the
  process exits before that, or between the receive and that write, the claim
  uses no retry and the message comes back when its lease ends. If that write
  fails, the consumer's channel closes.
- A message nobody acks becomes visible again `AckTimeout + RetryBackoff` after
  its claim, rounded up to whole milliseconds. `Nack(id)` makes it visible again
  after `RetryBackoff` and counts as a delivery. `Ack(id)` deletes it.
- An `Ack`, `Nack` or `NackAfter` that comes after the lease ended can return
  `ErrNotFound`, because the queue may already have taken the message back for
  redelivery. While the redelivery's send is pending, the call withdraws it and
  acts for the consumer that received the message: `NackAfter` keeps that
  delivery's count and blocks that consumer's key. A call for a message nobody
  has received returns `ErrNotFound`.
- `MaxRetries` counts redeliveries after the first, so `3` allows 4 deliveries;
  `0` retries forever. After the last retry the queue deletes the message, or
  moves it to `<namespace>.dlq` when `DeadLetter` is set. The queue never moves
  a message out of a `.dlq` namespace.
- With `AutoAck`, the queue deletes a message once a consumer receives it, and
  `Ack`, `Nack` and `NackAfter` return `ErrNotFound` for it.
- A message expires at `Message.ExpiresAt`, or `Retention` after you publish it
  when `ExpiresAt` is zero. The queue keeps deadlines in whole seconds, rounded
  up. A deadline survives retries and dead-letter moves and comes back on
  delivery. `Publish` rejects a deadline that has already passed with
  `levisdb.ErrInvalidTTL`.
- `Namespaces()` lists every namespace that has ever been published to, sorted,
  drained ones included.
- `Close` stops every consumer and waits for it and for any `Publish`, `Ack`,
  `Nack`, `NackAfter` or `Namespaces` call in progress. It does not close the
  database.
- Close the queue before the database. A consumer with nothing to deliver
  notices a closed database only at its next database read, so its channel can
  stay open until then.
- A `Queue` is safe for concurrent use. Each namespace has its own lock, so work
  on different namespaces runs in parallel. Use one `Queue` per `Prefix` in a
  database: two would hand out the same offsets. Queues with different prefixes
  never see each other's state, even when one prefix starts with the other.

## Rate limits

`ConsumeOptions` caps how fast one `Consume` call hands out messages, for
consumers that call a rate-limited API:

- `Limiter` caps all sends. The consumer takes a send from it only when it has
  a message ready to claim. While the limiter is full, the consumer waits.
- `KeyLimiter` caps sends per `Message.Key`. When a message's key is full, the
  queue parks the message until the key may send again, and other keys keep
  flowing. Parking does not count as a receive. In a `.fifo` namespace the
  parked message stays first in its group. When a send given back frees the
  key, the queue wakes the messages parked on it at once, in every queue that
  shares the limiter. After a restart, the first claim in a namespace makes its
  parked messages visible again, so they check the new, empty limiter. `Close`
  removes the queue's parked messages from the limiters it shares, and a queue
  keeps no reference to a limiter none of its messages waits on.

`NewLimiter(Limit{N, Per, Burst})` allows `N` sends per `Per`, with up to `Burst`
of them at once. A `Burst` below 1 means 1, which spaces sends at least `Per/N`
apart. The limiter uses the Generic Cell Rate Algorithm (GCRA) and keeps its
state in memory, so it starts empty after a restart. To share a budget, pass the
same limiter to several `Consume` calls, of one queue or several. A send counts
when the consumer claims the message. If the handover ends without a delivery,
the send is given back as if never taken, whatever order those sends were taken
in: later sends are placed again from the time they were taken and stay
counted. That holds even after the given-back send's interval has passed, as
long as sends queued behind it are still waiting.

When the API says to retry later, call `NackAfter(id, d)`. The message becomes
visible again after `d`, the delivery does not count toward `MaxRetries`, and
the key waits `d` in the `KeyLimiter` of the consumer that delivered it.

For example, the Telegram Bot API allows about 30 messages per second overall, 1
per second per private chat, and 20 per minute per group:

```go
global, _ := litequeue.NewLimiter(litequeue.Limit{N: 30, Per: time.Second})
private, _ := litequeue.NewLimiter(litequeue.Limit{N: 1, Per: time.Second})
group, _ := litequeue.NewLimiter(litequeue.Limit{N: 20, Per: time.Minute})

pm, _ := queue.Consume(ctx, litequeue.ConsumeOptions{Limiter: global, KeyLimiter: private}, "tg.private")
gm, _ := queue.Consume(ctx, litequeue.ConsumeOptions{Limiter: global, KeyLimiter: group}, "tg.group")
// On a 429 response: queue.NackAfter(msg.ID, retryAfter)
```

Publish private chats to `tg.private` and groups to `tg.group`, with the chat ID
as `Key`. In a standard namespace, every waiting message of a full key is parked
again each time the key may send. Use `.fifo` namespaces to keep that to one
message per chat and to keep each chat's messages in order.

## FIFO namespaces

A namespace whose name ends in `.fifo` follows SQS FIFO rules. The queue delivers
the messages of one group in publish order, with at most one of them in flight.
It delivers the next one only after the current one is acked, auto-acked, moved
to the dead-letter namespace, deleted after its last retry, or expired. Other
groups keep flowing in parallel.

Messages waiting behind the first one of their group stay parked, so claims
don't scan them. The queue wakes the next message when it removes the current
one. If the current one stays, a parked message checks again at that message's
expiry, or after `max(AckTimeout + RetryBackoff, 1 minute)` at the latest. When
a new message becomes first, each message behind it checks again by the time
every message before it has expired, up to the first message that never
expires. A message that will have expired by then is skipped, and the next
one checks in its place. The queue reschedules at most 16 of them, or 1 MiB of
rows, in one write. When more remain, the same write stores when to carry on,
and that record outlives the messages. The first claim in the namespace after
that time carries the schedule on, even after a restart or when every
rescheduled message expired unclaimed. Removing a message wakes only a message
parked behind it. A message delayed by `Nack` or `NackAfter`, parked on a full
key, or in flight keeps its time.

- The group is `GroupID`. When `GroupID` is empty, the group is a hash of
  `Key`, so each chat or channel is its own ordered stream. Every row of a
  group repeats its `GroupID`, so `Publish` rejects one longer than 1 MiB with
  `levisdb.ErrEntryTooLarge`.
- A repeat `Publish` with the same `DeduplicationID` within 5 minutes stores
  nothing and returns the original message's next offset. With
  `ContentDeduplication`, a message without a `DeduplicationID` is deduplicated
  by a hash of its `Key` and `Value`. A `DeduplicationID` never matches a content
  hash. The window counts from the first publish, even if that message was
  already acked.
- Dead letters from `x.fifo` go to `x.fifo.dlq`, a standard namespace.
- Outside `.fifo` namespaces, `GroupID` and `DeduplicationID` are stored and
  returned but have no effect.

```go
for _, text := range []string{"hello", "how are you?"} {
	if _, err := queue.Publish(ctx, litequeue.Message{
		Namespace:       "chat.fifo",
		Key:             []byte("chat-42"), // group: one ordered stream per chat
		Value:           []byte(text),
		DeduplicationID: text,
	}); err != nil {
		log.Fatal(err)
	}
}
```

## Options

| Option | Default | Purpose |
| --- | --- | --- |
| `Prefix` | `""` | Key prefix for all queue state in the database; must not contain a NUL byte. |
| `AckTimeout` | (required) | How long a claimed message stays hidden before redelivery. Must be positive, also with `AutoAck`, and `AckTimeout + RetryBackoff` must fit in a `time.Duration`. |
| `MaxRetries` | `0` (forever) | Redeliveries after the first; must not be negative. |
| `RetryBackoff` | `0` | Extra delay before a redelivery or after `Nack`; must not be negative. |
| `AutoAck` | `false` | Delete each message once it is handed to a consumer. |
| `DeadLetter` | `false` | Move a message to `<namespace>.dlq` after its last retry instead of deleting it. |
| `Retention` | `0` (none) | Lifetime of a message whose `ExpiresAt` is zero; must not be negative. |
| `ContentDeduplication` | `false` | In `.fifo` namespaces, deduplicate messages without a `DeduplicationID` by `Key` and `Value`. |

## Errors

The sentinel errors, all matchable with `errors.Is`:

| Error | Returned when |
| --- | --- |
| `ErrClosed` | The queue was closed. |
| `ErrNotFound` | `Ack`, `Nack` or `NackAfter` names a message that is not in flight. |
| `ErrInvalidNamespace` | A namespace is empty or contains a NUL byte, or `Consume` gets no namespaces. |
| `ErrInvalidOptions` | `NewQueue` or `NewLimiter` gets an invalid option, or `NackAfter` a negative delay; the message names the field. |

The queue wraps database errors such as `levisdb.ErrClosed` and
`levisdb.ErrInvalidTTL` and passes them through.
