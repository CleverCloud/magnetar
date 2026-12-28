// SPDX-License-Identifier: Apache-2.0

//! Where a non-durable `Exclusive` / `Failover` consumer resumes when it is re-attached
//! (issue #958, ADR-0167).
//!
//! The broker keeps no cursor for a detached non-durable consumer: the start position of the next
//! `CommandSubscribe` is the only thing that says where delivery continues. [`ResumeTracker`]
//! remembers that position on the client and discards what the broker sends a second time because
//! a start position names an entry, never a message inside a batch or a chunked message.
//!
//! Every rule about how a position is written on the wire is in
//! [`ResumePoint::start_message_id`].

use std::collections::VecDeque;
use std::ops::Range;

use crate::conn_types::{SeekTarget, SubscribeRequest};
use crate::pb;
use crate::types::{MessageId, RequestId};

/// The first message a consumer still wants, ordered by `(ledger, entry, member)`.
///
/// The derived order of [`MessageId`] is not used: it compares the partition, and it sorts an
/// unbatched id (`batch_index == -1`) below the members of the same entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct ResumePoint {
    ledger_id: u64,
    entry_id: u64,
    /// First wanted member of the entry, or [`Self::PAST_ENTRY`] when none is.
    member: u32,
}

impl ResumePoint {
    const PAST_ENTRY: u32 = u32::MAX;

    /// The point that still wants the message `id`.
    pub(crate) fn at(id: &MessageId) -> Self {
        Self {
            ledger_id: id.ledger_id,
            entry_id: id.entry_id,
            member: u32::try_from(id.batch_index).unwrap_or(0),
        }
    }

    /// The point just behind the message `id`: the next member of its batch, or the end of the
    /// entry when `id` is unbatched or the last member.
    fn after(id: &MessageId) -> Self {
        let has_next_member = (0..id.batch_size.saturating_sub(1)).contains(&id.batch_index);
        Self {
            member: if has_next_member {
                id.batch_index.cast_unsigned().saturating_add(1)
            } else {
                Self::PAST_ENTRY
            },
            ..Self::at(id)
        }
    }

    /// The `CommandSubscribe.start_message_id` that makes the broker dispatch this point next.
    ///
    /// This names the last entry that is not wanted any more, which is entry `-1` when the first
    /// entry of a ledger is still wanted. Pulsar 4.2 and 5.0 send the named entry again
    /// (`PersistentTopic.getNonDurableSubscription` steps back by one, whatever the batch index),
    /// and [`ResumeTracker`] discards it. A broker that started strictly behind the named entry
    /// would lose nothing either, which naming the wanted entry itself would not guarantee.
    fn start_message_id(self) -> MessageId {
        MessageId {
            ledger_id: self.ledger_id,
            entry_id: if self.member == Self::PAST_ENTRY {
                self.entry_id
            } else {
                self.entry_id.wrapping_sub(1)
            },
            partition: -1,
            batch_index: -1,
            batch_size: 0,
        }
    }

    /// The earliest message a broker started from [`Self::start_message_id`] can send, with one
    /// entry of margin.
    fn earliest_resend(self) -> Self {
        Self {
            entry_id: self.entry_id.saturating_sub(1),
            member: 0,
            ..self
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Position {
    /// Nothing has arrived since the subscribe or the last seek: start from this id, sent as is
    /// (`None` is the broker's default, the latest message). It names no message: it is the
    /// caller's own, a sentinel, or the entry `-1` that precedes a ledger's first one.
    Start(Option<MessageId>),
    /// The first message the application has not been handed.
    Next(ResumePoint),
}

impl Position {
    /// The position an applied seek leaves the consumer at. A seek includes its target.
    ///
    /// A publish time has no message id, so the consumer starts over from the earliest message
    /// until one arrives, as the Java client does.
    fn of_seek(target: &SeekTarget) -> Self {
        let id = match target {
            SeekTarget::MessageId(id) => *id,
            SeekTarget::MessageIdData(data) => MessageId::from_pb(first_chunk(data)),
            SeekTarget::PublishTime(_) => MessageId::EARLIEST,
        };
        // `EARLIEST`, `LATEST` and an entry `-1` name no entry.
        if id.ledger_id >= MessageId::LATEST.ledger_id || id.entry_id.cast_signed() < 0 {
            Self::Start(Some(id))
        } else {
            Self::Next(ResumePoint::at(&id))
        }
    }

    fn is_latest(self) -> bool {
        matches!(self, Self::Start(id) if id.is_none_or(|id| id.ledger_id == MessageId::LATEST.ledger_id))
    }
}

/// The id a chunked message starts at, or `id` itself when it names no first chunk.
fn first_chunk(mut id: &pb::MessageIdData) -> &pb::MessageIdData {
    while let Some(first) = id.first_chunk_message_id.as_deref() {
        id = first;
    }
    id
}

/// The resume state of one non-durable `Exclusive` / `Failover` consumer.
#[derive(Debug)]
pub(crate) struct ResumeTracker {
    position: Position,
    /// Whether [`Self::position`] is still the caller's own start position.
    at_requested_start: bool,
    /// Whether the last start the application chose, by the subscribe or by an applied seek, was
    /// the latest message.
    started_at_latest: bool,
    /// Where the last re-attach made the broker start sending again, or the last lost connection
    /// will: a dead letter from there on is sent again. `None` when that is not known.
    sent_again_from: Option<ResumePoint>,
    /// Targets of the seeks the broker has not answered, oldest first. A seek moves
    /// [`Self::position`] only once the broker applied it.
    seeks: Vec<(RequestId, Position)>,
    /// What the current attach may send again although it was already received. Fixed when the
    /// `CommandSubscribe` is emitted and dropped at the first message outside it: a later older
    /// message is a redelivery the application asked for.
    resent: Option<Range<ResumePoint>>,
    /// First chunk of the oldest reassembled message that was dropped with the receive queue.
    /// Kept until everything the re-attach repeats has gone by. A partly received chunked message
    /// needs no such entry: the consumer keeps its chunks across a re-attach.
    replay_from: Option<ResumePoint>,
    /// `(message id, first chunk)` of each reassembled message still in the receive queue.
    queued_chunked: VecDeque<(MessageId, ResumePoint)>,
    /// Permits spent on discarded messages of a zero-queue consumer, to be granted again.
    pub(crate) owed_permits: u32,
}

impl ResumeTracker {
    /// The tracker for `req`, or `None` when the consumer does not resume from a position: a
    /// durable cursor is the broker's, a `Shared` / `Key_Shared` consumer has no single position
    /// (ADR-0099), and a scalable aggregate resynchronizes its children itself.
    pub(crate) fn for_request(req: &SubscribeRequest) -> Option<Self> {
        use pb::command_subscribe::SubType;
        #[cfg(feature = "scalable-topics")]
        let aggregate_child = req.defer_payload_processing;
        #[cfg(not(feature = "scalable-topics"))]
        let aggregate_child = false;
        let ordered = matches!(req.sub_type, SubType::Exclusive | SubType::Failover);
        (ordered && !req.durable && !aggregate_child).then(|| Self {
            position: Position::Start(req.start_message_id),
            at_requested_start: true,
            started_at_latest: Position::Start(req.start_message_id).is_latest(),
            sent_again_from: None,
            seeks: Vec::new(),
            resent: None,
            replay_from: None,
            queued_chunked: VecDeque::new(),
            owed_permits: 0,
        })
    }

    /// The broker sent `id`. The first frame of a consumer that had no position gives it one, so
    /// a message that was received but never handed over is not skipped.
    pub(crate) fn received(&mut self, id: &MessageId) {
        if matches!(self.position, Position::Start(_)) {
            self.position = Position::Next(ResumePoint::at(id));
            self.at_requested_start = false;
        }
    }

    /// Whether the next subscribe repeats the caller's own start position. Only then does the
    /// caller's rollback duration apply: the broker lets it override the position.
    pub(crate) fn is_at_requested_start(&self) -> bool {
        self.at_requested_start
    }

    /// Whether the broker must start from the earliest message when the position is past the end of
    /// its topic. The ids of a topic do not go down, so a received message is only past the end on
    /// another cluster, where the position means nothing. (The target of a seek can also be, when
    /// the application made it up.) A consumer the application started at the latest message keeps
    /// the fallback of its request, which is the latest message too unless the caller chose the
    /// earliest.
    pub(crate) fn falls_back_to_earliest(&self) -> bool {
        !self.at_requested_start && !self.started_at_latest
    }

    /// The consumer is about to be, or will be, attached again behind `queue_tail`, the newest
    /// message still queued: remember what the broker sends again.
    ///
    /// A [`Position::Start`] does not tell. After a seek to a publish time it is the earliest
    /// message, but the broker still uses the cursor the seek moved while that cursor exists, and
    /// does not send what is before it.
    pub(crate) fn detached(&mut self, queue_tail: Option<&MessageId>) {
        self.sent_again_from = match self.position {
            Position::Next(point) => Some(queue_tail.map_or(point, ResumePoint::after)),
            Position::Start(_) => None,
        };
    }

    /// Whether the dead letter `id` has to be kept because the last re-attach does not make the
    /// broker send it again. A chunked message is always kept: its first chunk can be behind the
    /// position, and then it is not sent again as a whole.
    pub(crate) fn owes_dead_letter(&self, id: &MessageId, chunked: bool) -> bool {
        chunked
            || self
                .sent_again_from
                .is_none_or(|from| ResumePoint::at(id) < from)
    }

    /// A reassembled chunked message entered the receive queue.
    pub(crate) fn queued_chunked(&mut self, id: MessageId, first_chunk: Option<MessageId>) {
        self.queued_chunked
            .extend(first_chunk.map(|first| (id, ResumePoint::at(&first))));
    }

    /// The application was handed `id`. The position follows it backwards too: after a
    /// redelivery, what comes behind `id` is still to be handed over again.
    pub(crate) fn handed_over(&mut self, id: &MessageId) {
        self.position = Position::Next(ResumePoint::after(id));
        if self.queued_chunked.front().is_some_and(|(m, _)| m == id) {
            self.queued_chunked.pop_front();
        }
    }

    /// The receive queue is about to be emptied without handing `ids` over.
    pub(crate) fn queue_dropped<'a>(&mut self, ids: impl Iterator<Item = &'a MessageId>) {
        if let Position::Next(point) = self.position {
            self.position =
                Position::Next(ids.map(ResumePoint::at).fold(point, std::cmp::Ord::min));
        }
    }

    pub(crate) fn seek_sent(&mut self, request_id: RequestId, target: &SeekTarget) {
        self.seeks.push((request_id, Position::of_seek(target)));
    }

    /// The broker applied the seek `request_id`: what was received before it no longer matters.
    /// `false` when a later seek was answered first, so that nothing moves.
    pub(crate) fn seek_applied(&mut self, request_id: RequestId) -> bool {
        let answered = self.seeks.iter().position(|(id, _)| *id == request_id);
        let target = answered.and_then(|index| self.seeks.drain(..=index).next_back());
        if let Some((_, target)) = target {
            self.position = target;
            self.at_requested_start = false;
            self.started_at_latest = target.is_latest();
            self.resent = None;
            self.replay_from = None;
            self.queued_chunked.clear();
        }
        target.is_some()
    }

    /// The broker did not apply the seek `request_id`: the position before it stands.
    pub(crate) fn seek_failed(&mut self, request_id: RequestId) {
        self.seeks.retain(|(id, _)| *id != request_id);
    }

    /// The connection that carried the unanswered seeks is gone.
    pub(crate) fn forget_seeks(&mut self) {
        self.seeks.clear();
    }

    /// Fix the start position of the `CommandSubscribe` about to be emitted, and what it makes
    /// the broker repeat. `queue_tail` is the newest message still queued.
    ///
    /// Calling it again before anything arrives gives the same answer, so a rejected subscribe
    /// can be retried.
    pub(crate) fn reattach(&mut self, queue_tail: Option<&MessageId>) -> Option<MessageId> {
        self.resent = None;
        // The re-attach's initial flow grants a whole new window.
        self.owed_permits = 0;
        let wanted = match (queue_tail, self.position) {
            (Some(tail), _) => ResumePoint::after(tail),
            (None, Position::Next(point)) => point,
            (None, Position::Start(id)) => return id,
        };
        if queue_tail.is_none() {
            // Reassembled messages that were dropped with the queue need all their chunks again.
            let dropped = self.queued_chunked.drain(..).map(|(_, first)| first);
            self.replay_from = dropped.chain(self.replay_from).min();
        }
        let start = self.replay_from.map_or(wanted, |first| first.min(wanted));
        self.resent = Some(start.earliest_resend()..wanted);
        Some(start.start_message_id())
    }

    /// Whether `id` was already received before the current attach.
    pub(crate) fn is_resent(&self, id: &MessageId) -> bool {
        self.resent
            .as_ref()
            .is_some_and(|resent| resent.contains(&ResumePoint::at(id)))
    }

    /// [`Self::is_resent`] for every member of the batch entry `id`.
    pub(crate) fn is_whole_batch_resent(&self, id: &MessageId, num_in_batch: i32) -> bool {
        self.is_resent(id)
            && self.is_resent(&MessageId {
                batch_index: num_in_batch.saturating_sub(1),
                ..*id
            })
    }

    /// Whether the message `id` is to be delivered. The first one that is ends the filter:
    /// delivery is ordered, so everything the re-attach repeats has gone by.
    pub(crate) fn admits(&mut self, id: &MessageId) -> bool {
        if self.is_resent(id) {
            return false;
        }
        self.resent = None;
        self.replay_from = None;
        true
    }

    /// The application asked for `ids` again (all unacknowledged messages when empty). Stop
    /// filtering if that covers a message the filter would discard: a duplicate is recoverable, a
    /// discarded redelivery is not.
    pub(crate) fn redelivery_requested(&mut self, ids: &[pb::MessageIdData]) {
        let asks_for_resent = |resent: &mut Range<ResumePoint>| {
            ids.is_empty()
                || ids
                    .iter()
                    .any(|id| ResumePoint::at(&MessageId::from_pb(id)) < resent.end)
        };
        let _ = self.resent.take_if(asks_for_resent);
    }

    /// The batch entry the position is inside of, as a `batch_ack_tracker` key.
    pub(crate) fn partly_handed_entry(&self) -> Option<(u64, u64)> {
        match self.position {
            Position::Next(point) if (1..ResumePoint::PAST_ENTRY).contains(&point.member) => {
                Some((point.ledger_id, point.entry_id))
            }
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id(ledger_id: u64, entry_id: u64, batch_index: i32, batch_size: i32) -> MessageId {
        MessageId {
            ledger_id,
            entry_id,
            partition: 3,
            batch_index,
            batch_size,
        }
    }

    fn tracker() -> ResumeTracker {
        ResumeTracker::for_request(&SubscribeRequest {
            durable: false,
            sub_type: pb::command_subscribe::SubType::Exclusive,
            ..Default::default()
        })
        .expect("a non-durable Exclusive consumer is tracked")
    }

    #[test]
    fn points_order_by_ledger_entry_and_member() {
        // The partition and the batch size take no part, and an unbatched id is not below the
        // members of its entry.
        let ordered = [
            ResumePoint::at(&id(1, 9, -1, 0)),
            ResumePoint::at(&id(2, 0, 0, 3)),
            ResumePoint::after(&id(2, 0, 0, 3)),
            ResumePoint::after(&id(2, 0, 2, 3)),
            ResumePoint::at(&id(2, 1, -1, 0)),
            ResumePoint::after(&id(2, 1, -1, 0)),
        ];
        assert!(ordered.is_sorted_by(|a, b| a < b), "{ordered:?}");
        assert_eq!(
            ResumePoint::at(&id(2, 1, -1, 0)),
            ResumePoint::at(&id(2, 1, 0, 3))
        );
    }

    #[test]
    fn the_point_after_a_message_is_the_next_member_or_the_end_of_the_entry() {
        assert_eq!(
            ResumePoint::after(&id(2, 5, 0, 3)),
            ResumePoint::at(&id(2, 5, 1, 3))
        );
        for last in [id(2, 5, 2, 3), id(2, 5, -1, 0), id(2, 5, 0, i32::MIN)] {
            assert_eq!(
                ResumePoint::after(&last).member,
                ResumePoint::PAST_ENTRY,
                "{last:?}"
            );
        }
    }

    #[test]
    fn the_wire_position_names_the_last_entry_that_is_not_wanted() {
        let wire = |point: ResumePoint| {
            let start = point.start_message_id();
            (start.ledger_id, start.entry_id, start.batch_index)
        };
        assert_eq!(wire(ResumePoint::after(&id(2, 5, -1, 0))), (2, 5, -1));
        assert_eq!(wire(ResumePoint::at(&id(2, 5, -1, 0))), (2, 4, -1));
        assert_eq!(wire(ResumePoint::after(&id(2, 5, 0, 3))), (2, 4, -1));
        assert_eq!(wire(ResumePoint::at(&id(2, 0, -1, 0))), (2, u64::MAX, -1));
        // The entry before the first one of a ledger is not a message: it is sent unchanged.
        let head = id(2, u64::MAX, -1, 0);
        assert_eq!(
            Position::of_seek(&SeekTarget::MessageId(head)),
            Position::Start(Some(head))
        );
    }

    #[test]
    fn an_answered_seek_is_forgotten() {
        let mut tracker = tracker();
        let target = SeekTarget::MessageId(id(2, 5, -1, 0));
        for request in 1..=3 {
            tracker.seek_sent(RequestId(request), &target);
        }
        tracker.seek_failed(RequestId(3));
        assert_eq!(tracker.position, Position::Start(None));
        assert!(tracker.seek_applied(RequestId(2)));
        assert_eq!(tracker.seeks, [], "an older unanswered seek is superseded");
        assert_eq!(
            tracker.position,
            Position::Next(ResumePoint::at(&id(2, 5, -1, 0)))
        );
        tracker.handed_over(&id(2, 6, -1, 0));
        assert!(!tracker.seek_applied(RequestId(1)));
        assert_eq!(
            tracker.position,
            Position::Next(ResumePoint::after(&id(2, 6, -1, 0))),
            "a late reply to a superseded seek moves nothing"
        );
    }
}
