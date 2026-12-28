# ADR-0167 — Resume a non-durable Exclusive or Failover consumer behind its last message

- **Status**: Accepted (amends [ADR-0099](0099-nondurable-reattach-cursor-safety.md), whose rule now covers non-durable `Shared` and `Key_Shared` consumers only)
- **Date**: 2026-12-28
- **Decider**: Alexandre Burgoni
- **Tags**: reconnect, consumer, reader, non-durable-subscription, sans-io, issue-958

## Context

[ADR-0099](0099-nondurable-reattach-cursor-safety.md) makes every non-durable consumer re-send its original `start_message_id` on each re-attach.
It accepted duplicates as the cost and did not look at a start at the latest message, which is the default.
There the broker opens the new cursor at the end of the topic, so everything published since the last delivered message is skipped, and so is what was prefetched but not read ([issue #958](https://github.com/CleverCloud/magnetar/issues/958)).
No fault is needed: a `topics unload` on a healthy connection is enough, and no error is reported.
A `Reader` is such a consumer.

The broker keeps nothing for a detached non-durable consumer: `PersistentSubscription.removeConsumer` deletes its cursor.
The start position of the next `CommandSubscribe` is the only thing that says where delivery goes on.

What Pulsar does with that position, read from the 4.2.5 and 5.0.0 sources:

- `PersistentTopic.getNonDurableSubscription` steps back by one entry for any position with a non-negative ledger and entry, whatever its batch index, so the broker sends the named entry again.
- `NonDurableCursorImpl` replaces a position past the end of the topic with the `initial_position` of the subscribe, the latest message by default.
- After a seek the cursor outlives the consumer, and the next subscribe finds it by name and ignores the requested position.
- The Java client resumes before the first queued message, or behind the last dequeued one, or at the last seek target, and drops what comes twice from the entry it named.

ADR-0099's own reason still holds for `Shared` and `Key_Shared`: messages are handled out of order, so no single position separates what was handled from what was not.

Alternatives considered:

- **The highest message id received or acknowledged**, for every subscription type: brings back the loss ADR-0099 fixed.
- **The highest message id handed over**, for ordered subscriptions: after a redelivery the application is handed older messages again, and a cut in the middle of them would skip the rest.
- **Compare every arriving message with the last one handed over** to drop duplicates: also drops the redeliveries the application asked for.
- **Repeat a timestamp seek after a reconnect**: exact, but a second seek with its own failure modes, for a cut between the seek and its first message.

## Decision

A non-durable `Exclusive` or `Failover` consumer re-attaches at the first message it has not handed to the application.
`magnetar-proto`'s `resume::ResumeTracker` holds that position, so both engines share it.

**Position.**

- Handing a message over moves the position just behind it, backwards too when the message is a redelivery.
- The first message received sets the position when there is none, so a message that was prefetched and never read is not skipped.
- When the receive queue is dropped (a reconnect), the position moves back to the oldest message in it. When the queue is kept (an unload, a move to another broker), the consumer resumes behind its newest message.
- A seek moves the position to its target, which is included, once the broker has applied it. A rejected, expired or lost seek moves nothing.
- A seek to a publish time has no message id. Until a message arrives the consumer starts over from the earliest one, as the Java client does.
- Until a message arrives, a consumer that never sought re-sends the caller's own start position, with its rollback duration. The rollback duration is not sent with any later position, because the broker would let it override that position.

**On the wire** the position is the last entry that is not wanted any more, without a batch index, and entry `-1` when the first entry of a ledger is wanted.
A broker that sends the named entry again and one that starts strictly behind it both lose nothing.
A seek to entry `-1` of a ledger names no message and is sent unchanged.

**Past the end of the topic.**
A topic's ledger ids do not go down, over a rollover, a trim or a reload, so the position of a received message is past the end only when the client moved to a cluster that holds the topic under lower ids.
It means nothing there, so a re-attach from a position of the consumer's own sends `initial_position = Earliest` and the consumer reads that topic from its first message.
When the last start the application chose, with the subscribe or an applied seek, was the latest message, the request's own `initial_position` is kept: replaying a whole topic to an application that asked for new messages only is not wanted.
A seek to an id the application made up, two entries or more past the end, is the one way to be there on the same topic: a re-attach before any message arrives then replays the topic.

**Duplicates.**
What the re-attach can make the broker repeat is a range, fixed when the subscribe is emitted: from the start position, with one entry of margin, to the position.
A message in the range is discarded before it reaches the queue, the statistics, the unacked and batch-ack trackers or the dead-letter routing, and its permit is refunded.
The filter ends at the first message outside the range, or when the application asks for a message in it again.
The range has a lower bound because ledger ids can go down when a client moves to another cluster, and those messages are new.
It has one also for a subscription that outlived the consumer, such as a `Failover` one with another consumer attached: the broker then ignores the start position and goes back to its mark-delete position.
What it repeats from there was never acknowledged and can include a message the application asked to have redelivered, so it is delivered again rather than dropped, unless all of it is in the range, which holds the last two entries handed over at most.

**After a seek.**
Both engines follow the `CommandFlow` of the re-attach that ends an awaited seek with a request to redeliver everything unacknowledged.
`Connection::redeliver_unacked_after_seek` does not send it for these consumers: the broker has just attached them at the seek target and holds nothing unacknowledged for them.
The dispatcher of an `Exclusive` or `Failover` subscription answers any such request by rewinding its cursor, so the messages the `CommandFlow` had already made it send came twice, and the second copies left in the queue moved the position back at the next reconnect.
Every other consumer still sends the request.

**Chunked messages.**
A partly received chunked message keeps its chunks across a re-attach, until `expire_time_of_incomplete_chunked_message` evicts them, and a chunk the broker repeats is discarded like any other duplicate.
A complete one that was dropped with the queue is needed again from its first chunk, so the start position moves back to that chunk, and the range covers what lies in between.

**What a reconnect keeps.**
A message behind the position is not sent again, so [`Connection::reset`](../../crates/magnetar-proto/src/conn.rs) keeps this consumer's dead letters that are behind the position, and the acknowledgements recorded for the batch it is in the middle of.
A dead letter that is not behind it is sent again, so it is dropped, on a re-attach over a live connection too, and `restore_dead_letter` follows the same rule after a reset.
A dead letter that was chunked is always kept, because it is not sent again as a whole when its first chunk is behind the position.
So is every dead letter when no message has arrived since a seek to a publish time or to a sentinel: nothing tells then which ones the broker sends again.

**Not covered.**
Durable consumers still defer to the broker's cursor (ADR-0096).
Non-durable `Shared` and `Key_Shared` consumers keep ADR-0099's rule.
This limit by subscription type is a deliberate choice made because of [issue #403](https://github.com/CleverCloud/magnetar/issues/403), not Java parity: the Java client looks at durability alone.
The children of a scalable-topics aggregate are resynchronized by the aggregate.
The refusal to close and re-subscribe a non-durable consumer in place ([ADR-0108](0108-close-then-resubscribe-for-in-place-consumer-recovery.md)) stands: the close still discards the cursor and its acknowledgements.

## Consequences

**Safer.** A `Reader`, a `TableView` and a non-durable `Exclusive` or `Failover` consumer lose nothing over a reconnect, a topic unload or a move to another broker once they have received a message, except in the cases listed below.
A consumer that started at the earliest message or at an explicit id no longer reads everything again.

**Remaining limits.**

- A non-durable `Shared` or `Key_Shared` consumer that starts at the latest message still skips what is published while it is detached. Use a durable subscription when that matters.
- A consumer that never received a message has no position. One that starts at the latest message, or was moved there by a seek, still skips what is published before its re-attach. The Java client has the same limit.
- A message that was handed over and is waiting for its redelivery (a negative acknowledgement, an acknowledgement timeout) when the consumer is detached is behind the position and is not sent again, as in the Java client. ADR-0099's rule did repeat it, for a consumer that started before it.
- A partly received chunked message is lost when its chunks expire (60 s by default) before the rest of it arrives, which a long outage can cause: the position can be past its first chunk by then. The expiry is a configured bound and already loses such a message without a reconnect; `expire_time_of_incomplete_chunked_message` raises it.
- A consumer that started at the latest message, or was last moved there by a seek, still skips what a cluster with lower ledger ids already holds when it moves there.

**Duplicates** remain possible, and are recoverable: a dead letter that is chunked, or pending when a seek is followed by a re-attach before any message, can be both kept and sent again, a republish of dead letters that several reconnects interrupt can put back one that was sent again, and messages come twice when the application asks for a redelivery before the re-attach has repeated what it must, and when the broker still holds the old cursor and ignores the position.

**Cost.** One repeated entry per re-attach, or two for a consumer that resumes inside or before an entry; more when a dropped chunked message started earlier.
`magnetar-proto` gains one public method for the engines, `Connection::redeliver_unacked_after_seek`; no dependency, channel or clock read is added.

**Test contract.** `crates/magnetar-proto/tests/support/resume_broker.rs` holds the scenarios and a model of the broker's cursor; the proto, tokio, moonpool and differential targets run all of them.
`resume_sockets.rs` next to it runs each whole engine, driver and supervisor included, against a broker on a loopback socket, and `non_durable_resume_engine_equivalence.rs` compares what the two engines asked for and handed over.
`durable_resume_cursor.rs` in both runtimes keeps asserting ADR-0096's and ADR-0099's rules for the consumers they still cover.

## References

- Issue [#958](https://github.com/CleverCloud/magnetar/issues/958), issue [#403](https://github.com/CleverCloud/magnetar/issues/403).
- `crates/magnetar-proto/src/resume.rs` — the position, its wire form and the filter.
- [ADR-0024](0024-cross-runtime-test-and-coverage-policy.md) — mandatory cross-runtime test layers.
- [ADR-0096](0096-reconnect-batch-and-durable-cursor-safety.md), [ADR-0099](0099-nondurable-reattach-cursor-safety.md) — the rules for every other consumer.
- [ADR-0107](0107-refund-the-flow-permit-of-a-dead-lettered-dispatch-unit.md), [ADR-0112](0112-compress-and-decompress-a-batch-as-one-body.md) — the permit-refund rule the discarded messages follow.
- [ADR-0157](0157-reattach-established-handles-until-closed-and-rehome-on-ownership-move.md) — the move to another broker.
