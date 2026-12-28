// SPDX-License-Identifier: Apache-2.0

//! Re-attach scenarios of a non-durable `Exclusive` / `Failover` consumer (issue #958,
//! ADR-0167), run against a model of the broker side.
//!
//! [`Broker`] keeps a topic log and applies `CommandSubscribe.start_message_id`, `CommandSeek`,
//! `CommandFlow` and `CommandRedeliverUnacknowledgedMessages` to it the way Pulsar 4.2 and 5.0 do
//! for a non-durable cursor, so a scenario asserts what the application reads and not only what is
//! on the wire. Every scenario ends by comparing both sides' permit count.
//!
//! The scenarios take a [`Connection`], and return a trace of start positions and reads. The proto,
//! tokio, moonpool and differential test targets all include this file.

#![allow(dead_code, unreachable_pub)]

use std::sync::Arc;
use std::time::{Instant, SystemTime};

use bytes::{BufMut, Bytes, BytesMut};
use magnetar_proto::pb::base_command::Type;
use magnetar_proto::pb::command_subscribe::{InitialPosition, SubType};
use magnetar_proto::{
    AckRequest, Connection, ConnectionConfig, ConsumerHandle, MessageId, RequestId, SeekTarget,
    SubscribeRequest, decode_one, encode_command, encode_payload, pb,
};
use prost::Message as _;

const LEDGER: u64 = 7;
const WINDOW: usize = 100;

pub type Trace = Vec<String>;
pub type Scenario = fn(&mut Connection) -> Trace;

/// Every scenario, for the test targets that run them all.
pub const SCENARIOS: &[(&str, Scenario)] = &[
    ("reconnect", reconnect),
    ("unload", unload),
    ("failover", failover),
    (
        "failover_kept_by_another_consumer",
        failover_kept_by_another_consumer,
    ),
    ("awaited_seek_delivers_once", awaited_seek_delivers_once),
    (
        "prefetched_messages_are_sent_again",
        prefetched_messages_are_sent_again,
    ),
    ("unload_keeps_the_queue", unload_keeps_the_queue),
    ("received_but_never_read", received_but_never_read),
    ("nothing_received", nothing_received),
    ("rollback_duration", rollback_duration),
    (
        "rejected_subscribe_is_retried",
        rejected_subscribe_is_retried,
    ),
    ("moved_to_another_connection", moved_to_another_connection),
    ("partly_read_batch", partly_read_batch),
    ("fully_read_batch", fully_read_batch),
    (
        "partly_read_batch_keeps_its_acks",
        partly_read_batch_keeps_its_acks,
    ),
    ("chunks_around_the_position", chunks_around_the_position),
    ("queued_chunked_message", queued_chunked_message),
    (
        "chunked_message_read_before_the_cut",
        chunked_message_read_before_the_cut,
    ),
    (
        "repeated_chunk_of_a_durable_consumer",
        repeated_chunk_of_a_durable_consumer,
    ),
    ("seek_targets", seek_targets),
    ("seek_inside_a_batch", seek_inside_a_batch),
    ("seek_to_a_chunked_message", seek_to_a_chunked_message),
    ("seek_drops_what_was_received", seek_drops_what_was_received),
    ("rejected_seek", rejected_seek),
    (
        "seek_lost_with_the_connection",
        seek_lost_with_the_connection,
    ),
    ("superseded_seek", superseded_seek),
    (
        "redelivery_after_the_reattach",
        redelivery_after_the_reattach,
    ),
    ("redelivery_before_the_cut", redelivery_before_the_cut),
    (
        "older_ledgers_are_not_filtered",
        older_ledgers_are_not_filtered,
    ),
    ("zero_queue", zero_queue),
    ("dead_letters_survive", dead_letters_survive),
    (
        "dead_letters_sent_again_are_dropped",
        dead_letters_sent_again_are_dropped,
    ),
    (
        "seek_before_the_first_entry_of_a_ledger",
        seek_before_the_first_entry_of_a_ledger,
    ),
    (
        "other_consumers_are_unchanged",
        other_consumers_are_unchanged,
    ),
];

fn id(ledger_id: u64, entry_id: u64, batch_index: i32, batch_size: i32) -> MessageId {
    MessageId {
        ledger_id,
        entry_id,
        partition: -1,
        batch_index,
        batch_size,
    }
}

/// An unbatched message of [`LEDGER`].
fn plain(entry_id: u64) -> MessageId {
    id(LEDGER, entry_id, -1, 0)
}

struct Entry {
    position: (i64, i64),
    metadata: pb::MessageMetadata,
    body: Bytes,
    /// Permits the entry costs.
    units: i64,
    redeliveries: u32,
}

/// How the broker answers the next request of a kind.
#[derive(Clone, Copy, PartialEq)]
enum Reply {
    Accept,
    Reject,
    Never,
}

struct Broker {
    log: Vec<Entry>,
    /// Index of the next entry to dispatch.
    cursor: usize,
    /// Index of the first entry of the subscription's cursor that is not acknowledged.
    mark_delete: usize,
    permits: i64,
    /// A seek keeps the cursor for the next subscribe, which then ignores its start position.
    cursor_kept_by_seek: bool,
    /// Another consumer keeps the subscription, and its cursor, while this one is detached.
    kept_by_another_consumer: bool,
    on_subscribe: Reply,
    on_seek: Reply,
}

impl Broker {
    fn index_after(&self, position: (i64, i64)) -> usize {
        self.log.partition_point(|entry| entry.position <= position)
    }

    /// `PersistentTopic.getNonDurableSubscription` + `NonDurableCursorImpl`.
    fn attach(&mut self, start: Option<&pb::MessageIdData>, initial: InitialPosition) {
        self.permits = 0;
        if std::mem::take(&mut self.cursor_kept_by_seek) {
            return;
        }
        if self.kept_by_another_consumer {
            // An existing subscription ignores the start position, and the dispatcher rewinds when
            // it makes a consumer the active one.
            self.cursor = self.mark_delete;
            return;
        }
        for entry in &mut self.log {
            entry.redeliveries = 0;
        }
        let latest = (i64::MAX, i64::MAX);
        let (ledger, entry) = start.map_or(latest, |id| {
            (id.ledger_id.cast_signed(), id.entry_id.cast_signed())
        });
        let after = if (ledger, entry) != latest && ledger >= 0 && entry >= 0 {
            (ledger, entry - 1)
        } else {
            (ledger, entry)
        };
        let last = self.log.last().map_or((0, -1), |entry| entry.position);
        self.cursor = if after > last {
            // Past the end of the topic, which the latest position is by definition.
            match initial {
                InitialPosition::Latest => self.log.len(),
                InitialPosition::Earliest => 0,
            }
        } else if after.0 >= 0 && after.1 < -1 {
            // An entry id below `-1` makes the broker skip the ledger.
            self.index_after((after.0, i64::MAX))
        } else {
            self.index_after(after)
        };
        self.mark_delete = self.cursor;
    }

    fn seek(&mut self, seek: &pb::CommandSeek) {
        self.cursor = match (&seek.message_id, seek.message_publish_time) {
            (Some(id), _) if id.ledger_id == MessageId::LATEST.ledger_id => self.log.len(),
            (Some(id), _) => {
                let target = (id.ledger_id.cast_signed(), id.entry_id.cast_signed());
                self.log.partition_point(|entry| entry.position < target)
            }
            (None, time) => self
                .log
                .partition_point(|entry| Some(entry.metadata.publish_time) < time),
        };
        self.mark_delete = self.cursor;
        self.cursor_kept_by_seek = true;
    }
}

/// One client connection and consumer attached to a [`Broker`].
struct Harness<'a> {
    conn: &'a mut Connection,
    now: Instant,
    handle: ConsumerHandle,
    broker: Broker,
    subscribes: Vec<RequestId>,
    rollbacks: Vec<Option<u64>>,
    ack_sets: Vec<Vec<i64>>,
    trace: Trace,
}

fn feed(conn: &mut Connection, now: Instant, kind: Type, fill: impl FnOnce(&mut pb::BaseCommand)) {
    let mut command = pb::BaseCommand {
        r#type: kind as i32,
        ..Default::default()
    };
    fill(&mut command);
    let mut frame = BytesMut::new();
    encode_command(&mut frame, &command).expect("encode");
    conn.handle_bytes(now, &frame).expect("handle_bytes");
}

fn handshake(conn: &mut Connection, now: Instant) {
    conn.begin_handshake().expect("begin_handshake");
    feed(conn, now, Type::Connected, |command| {
        command.connected = Some(pb::CommandConnected {
            server_version: "resume-broker".to_owned(),
            protocol_version: Some(21),
            ..Default::default()
        });
    });
    let _ = conn.poll_transmit();
}

fn reader(start: Option<MessageId>) -> SubscribeRequest {
    SubscribeRequest {
        topic: "persistent://public/default/resume".to_owned(),
        subscription: "reader-resume".to_owned(),
        sub_type: SubType::Exclusive,
        durable: false,
        start_message_id: start,
        receiver_queue_size: WINDOW,
        ..Default::default()
    }
}

impl<'a> Harness<'a> {
    fn open(conn: &'a mut Connection, request: SubscribeRequest) -> Self {
        let now = Instant::now();
        handshake(conn, now);
        let handle = conn.subscribe(request);
        let mut harness = Self {
            conn,
            now,
            handle,
            broker: Broker {
                log: Vec::new(),
                cursor: 0,
                mark_delete: 0,
                permits: 0,
                cursor_kept_by_seek: false,
                kept_by_another_consumer: false,
                on_subscribe: Reply::Accept,
                on_seek: Reply::Accept,
            },
            subscribes: Vec::new(),
            rollbacks: Vec::new(),
            ack_sets: Vec::new(),
            trace: Vec::new(),
        };
        harness.exchange();
        // What the engines do once their subscribe future resolves.
        assert!(
            harness
                .conn
                .consume_initial_consumer_subscribe_completion(handle)
        );
        let _ = harness.conn.initial_flow(handle, now);
        harness.exchange();
        harness
    }

    /// A reader on the latest message, the default start.
    fn latest(conn: &'a mut Connection) -> Self {
        Self::open(conn, reader(Some(MessageId::LATEST)))
    }

    fn append(&mut self, ledger: u64, entry: u64, metadata: pb::MessageMetadata, body: Bytes) {
        let units = i64::from(metadata.num_messages_in_batch.unwrap_or(1));
        self.broker.log.push(Entry {
            position: (ledger.cast_signed(), entry.cast_signed()),
            metadata: pb::MessageMetadata {
                producer_name: "p".to_owned(),
                sequence_id: entry,
                publish_time: entry,
                ..metadata
            },
            body,
            units,
            redeliveries: 0,
        });
    }

    /// Publish and dispatch unbatched messages, whose payload is their entry id.
    fn publish(&mut self, entries: impl IntoIterator<Item = u64>) {
        for entry in entries {
            let body = Bytes::from(entry.to_string());
            self.append(LEDGER, entry, pb::MessageMetadata::default(), body);
        }
        self.dispatch();
    }

    /// Publish and dispatch a batch, whose member payloads are `<entry>/<index>`.
    fn publish_batch(&mut self, entry: u64, members: i32) {
        let mut body = BytesMut::new();
        for index in 0..members {
            let payload = format!("{entry}/{index}");
            let single = pb::SingleMessageMetadata {
                payload_size: payload.len() as i32,
                ..Default::default()
            };
            body.put_u32(single.encoded_len() as u32);
            single.encode(&mut body).expect("encode single metadata");
            body.extend_from_slice(payload.as_bytes());
        }
        let metadata = pb::MessageMetadata {
            num_messages_in_batch: Some(members),
            ..Default::default()
        };
        self.append(LEDGER, entry, metadata, body.freeze());
        self.dispatch();
    }

    /// Publish and dispatch chunk `index` of the message `uuid`, whose payload is the chunks'
    /// `<uuid><index>` in order.
    fn publish_chunk(&mut self, entry: u64, uuid: &str, index: i32, total: i32) {
        let metadata = pb::MessageMetadata {
            uuid: Some(uuid.to_owned()),
            chunk_id: Some(index),
            num_chunks_from_msg: Some(total),
            total_chunk_msg_size: Some(2 * total),
            ..Default::default()
        };
        self.append(
            LEDGER,
            entry,
            metadata,
            Bytes::from(format!("{uuid}{index}")),
        );
        self.dispatch();
    }

    fn dispatch(&mut self) {
        while self.broker.permits > 0 && self.broker.cursor < self.broker.log.len() {
            let entry = &self.broker.log[self.broker.cursor];
            let command = pb::BaseCommand {
                r#type: Type::Message as i32,
                message: Some(pb::CommandMessage {
                    consumer_id: self.handle.0,
                    message_id: pb::MessageIdData {
                        ledger_id: entry.position.0.cast_unsigned(),
                        entry_id: entry.position.1.cast_unsigned(),
                        ..Default::default()
                    },
                    redelivery_count: Some(entry.redeliveries),
                    ..Default::default()
                }),
                ..Default::default()
            };
            let mut frame = BytesMut::new();
            encode_payload(&mut frame, &command, &entry.metadata, &entry.body).expect("encode");
            self.broker.cursor += 1;
            self.broker.permits -= entry.units;
            self.conn.handle_bytes(self.now, &frame).expect("deliver");
            self.exchange_requests();
        }
    }

    /// Answer everything the client sent, then dispatch.
    fn exchange(&mut self) {
        self.exchange_requests();
        self.dispatch();
    }

    fn exchange_requests(&mut self) {
        loop {
            let mut wire = self.conn.poll_transmit();
            if wire.is_empty() {
                break;
            }
            while !wire.is_empty() {
                let command = decode_one(&mut wire).expect("client frame").command;
                self.answer(command);
            }
        }
        while self.conn.poll_event().is_some() {}
    }

    fn answer(&mut self, command: pb::BaseCommand) {
        if let Some(subscribe) = command.subscribe {
            let initial = subscribe.initial_position();
            let start = subscribe.start_message_id;
            self.trace.push(match &start {
                None => "subscribe default".to_owned(),
                Some(id) => format!(
                    "subscribe {}:{}",
                    id.ledger_id.cast_signed(),
                    id.entry_id.cast_signed()
                ),
            });
            self.subscribes.push(RequestId(subscribe.request_id));
            self.rollbacks
                .push(subscribe.start_message_rollback_duration_sec);
            if self.reply(self.broker.on_subscribe, subscribe.request_id) {
                self.broker.attach(start.as_ref(), initial);
            }
        }
        if let Some(seek) = command.seek
            && self.reply(self.broker.on_seek, seek.request_id)
        {
            self.broker.seek(&seek);
        }
        if let Some(flow) = command.flow {
            self.broker.permits += i64::from(flow.message_permits);
        }
        if command.redeliver_unacknowledged_messages.is_some() {
            // The single-active-consumer dispatcher rewinds the cursor whatever the ids are.
            self.broker.cursor = self.broker.mark_delete;
            for entry in &mut self.broker.log {
                entry.redeliveries += 1;
            }
        }
        if let Some(ack) = command.ack {
            self.ack_sets
                .extend(ack.message_id.into_iter().map(|id| id.ack_set));
        }
    }

    /// Send `reply` for the request, and report whether it was accepted.
    fn reply(&mut self, reply: Reply, request_id: u64) -> bool {
        match reply {
            Reply::Accept => feed(self.conn, self.now, Type::Success, |command| {
                command.success = Some(pb::CommandSuccess {
                    request_id,
                    schema: None,
                });
            }),
            Reply::Reject => feed(self.conn, self.now, Type::Error, |command| {
                command.error = Some(pb::CommandError {
                    request_id,
                    error: pb::ServerError::ServiceNotReady as i32,
                    message: "not now".to_owned(),
                });
            }),
            Reply::Never => {}
        }
        reply == Reply::Accept
    }

    /// Lose the connection. Nothing is dispatched until [`Self::reconnect`].
    fn cut(&mut self) {
        self.conn.reset();
        self.broker.permits = 0;
        self.broker.cursor_kept_by_seek = false;
    }

    fn reconnect(&mut self) {
        handshake(self.conn, self.now);
        assert_eq!(self.conn.rebuild_consumers().len(), 1);
        self.exchange();
    }

    /// `pulsar-admin topics unload`: the broker closes the consumer on a live connection.
    fn unload(&mut self) {
        self.broker.permits = 0;
        self.broker.cursor_kept_by_seek = false;
        let consumer_id = self.handle.0;
        feed(self.conn, self.now, Type::CloseConsumer, |command| {
            command.close_consumer = Some(pb::CommandCloseConsumer {
                consumer_id,
                request_id: u64::MAX,
                ..Default::default()
            });
        });
        self.exchange();
    }

    /// Seek without awaiting it: the connection re-attaches the consumer itself.
    fn seek(&mut self, target: SeekTarget) -> RequestId {
        let request_id = self.conn.seek_at(self.handle, target, self.now);
        assert!(
            self.conn
                .abandon_consumer_seek_waiter(self.handle, request_id)
        );
        request_id
    }

    /// Seek as the engines do when the application awaits it.
    fn awaited_seek(&mut self, target: SeekTarget) {
        self.conn.seek_at(self.handle, target, self.now);
        self.exchange();
        let waiter = self
            .conn
            .resubscribe_consumer_after_seek(self.handle)
            .expect("the consumer re-attaches");
        self.exchange();
        assert!(
            self.conn
                .consume_consumer_subscribe_waiter_completion(self.handle, waiter)
        );
        // The broker dispatches on the flow before it reads the command behind it.
        let _ = self.conn.initial_flow(self.handle, self.now);
        self.exchange();
        let redeliver = self.conn.redeliver_unacked_after_seek(self.handle);
        self.trace.push(format!("redeliver after seek {redeliver}"));
        self.exchange();
    }

    /// Hand over what is queued, without any exchange with the broker.
    fn read_queued(&mut self) -> Vec<String> {
        std::iter::from_fn(|| self.conn.pop_message(self.handle, self.now))
            .map(|message| String::from_utf8(message.payload.to_vec()).expect("utf-8 payload"))
            .collect()
    }

    /// Hand up to `count` messages to the application.
    fn read(&mut self, count: usize) -> Vec<String> {
        let mut read = Vec::new();
        while read.len() < count
            && let Some(message) = self.conn.pop_message(self.handle, self.now)
        {
            read.push(String::from_utf8(message.payload.to_vec()).expect("utf-8 payload"));
            self.exchange();
        }
        self.trace.push(format!("read {}", read.join(" ")));
        read
    }

    fn read_all(&mut self) -> Vec<String> {
        self.read(usize::MAX)
    }

    fn last_start(&self) -> &str {
        self.trace
            .iter()
            .rfind(|line| line.starts_with("subscribe"))
            .expect("a CommandSubscribe")
    }

    /// Both sides must agree on the permits the broker still holds: a discarded message that is
    /// not refunded, or refunded twice, ends in a stall or an over-grant.
    fn finish(self) -> Trace {
        assert_eq!(
            i64::from(self.conn.consumer_available_permits(self.handle)),
            self.broker.permits,
            "permits: client (left) and broker (right)"
        );
        self.trace
    }
}

/// Run `scenario` on its own connection, for the parts of a scenario that need a fresh one.
fn on_new_connection(scenario: impl FnOnce(&mut Connection) -> Trace) -> Trace {
    let mut conn = Connection::new(ConnectionConfig::default(), Arc::new(SystemTime::now));
    scenario(&mut conn)
}

// --- Position --------------------------------------------------------------------------------

/// 1..=3 are read, 4..=6 are published while disconnected.
pub fn reconnect(conn: &mut Connection) -> Trace {
    let mut h = Harness::latest(conn);
    h.publish(1..=3);
    assert_eq!(h.read_all(), ["1", "2", "3"]);
    h.cut();
    h.publish(4..=6);
    h.reconnect();
    assert_eq!(h.last_start(), "subscribe 7:3");
    assert_eq!(h.read_all(), ["4", "5", "6"]);
    h.finish()
}

/// Another `Failover` consumer keeps the subscription, so the broker ignores the start position and
/// goes back to its first unacknowledged message. Nothing is lost, and only what was never
/// acknowledged comes twice.
pub fn failover_kept_by_another_consumer(conn: &mut Connection) -> Trace {
    let run = |conn: &mut Connection, acknowledged: usize, expected: &[&str]| {
        let request = SubscribeRequest {
            sub_type: SubType::Failover,
            ..reader(Some(MessageId::LATEST))
        };
        let mut h = Harness::open(conn, request);
        h.publish(1..=5);
        assert_eq!(h.read(4), ["1", "2", "3", "4"]);
        h.broker.kept_by_another_consumer = true;
        h.broker.mark_delete = acknowledged;
        h.cut();
        h.publish(6..=7);
        h.reconnect();
        assert_eq!(h.last_start(), "subscribe 7:4");
        assert_eq!(h.read_all(), expected);
        h.finish()
    };
    let mut trace = run(conn, 4, &["5", "6", "7"]);
    // The repeated range covers the last two entries handed over.
    trace.extend(on_new_connection(|conn| run(conn, 2, &["5", "6", "7"])));
    trace.extend(on_new_connection(|conn| {
        run(conn, 1, &["2", "3", "4", "5", "6", "7"])
    }));
    // The other consumer received and acknowledged up to 6 in the meantime.
    trace.extend(on_new_connection(|conn| run(conn, 6, &["7"])));
    trace
}

/// The same with the default start position and a topic unload, twice in a row.
pub fn unload(conn: &mut Connection) -> Trace {
    let mut h = Harness::open(conn, reader(None));
    h.publish(1..=3);
    assert_eq!(h.read_all(), ["1", "2", "3"]);
    h.unload();
    h.unload();
    assert_eq!(h.last_start(), "subscribe 7:3");
    h.publish(4..=6);
    assert_eq!(h.read_all(), ["4", "5", "6"]);
    h.finish()
}

pub fn failover(conn: &mut Connection) -> Trace {
    let request = SubscribeRequest {
        sub_type: SubType::Failover,
        ..reader(None)
    };
    let mut h = Harness::open(conn, request);
    h.publish(1..=2);
    assert_eq!(h.read_all(), ["1", "2"]);
    h.cut();
    h.publish(3..=3);
    h.reconnect();
    assert_eq!(h.read_all(), ["3"]);
    h.finish()
}

/// A reconnect empties the receive queue, so what it held is sent again.
pub fn prefetched_messages_are_sent_again(conn: &mut Connection) -> Trace {
    let mut h = Harness::latest(conn);
    h.publish(1..=6);
    assert_eq!(h.read(3), ["1", "2", "3"]);
    h.cut();
    h.publish(7..=8);
    h.reconnect();
    assert_eq!(h.last_start(), "subscribe 7:3");
    assert_eq!(h.read_all(), ["4", "5", "6", "7", "8"]);
    h.finish()
}

/// An unload keeps the receive queue, so the consumer resumes behind it.
pub fn unload_keeps_the_queue(conn: &mut Connection) -> Trace {
    let mut h = Harness::latest(conn);
    h.publish(1..=6);
    assert_eq!(h.read(3), ["1", "2", "3"]);
    h.unload();
    assert_eq!(h.last_start(), "subscribe 7:6");
    h.publish(7..=8);
    assert_eq!(h.read_all(), ["4", "5", "6", "7", "8"]);
    h.finish()
}

/// The first message received is a position even when the application never read it. Entry 0 has
/// no entry before it in its ledger.
pub fn received_but_never_read(conn: &mut Connection) -> Trace {
    let mut h = Harness::latest(conn);
    h.publish(0..=1);
    h.cut();
    h.publish(2..=2);
    h.reconnect();
    assert_eq!(h.last_start(), "subscribe 7:-1");
    assert_eq!(h.read_all(), ["0", "1", "2"]);
    h.finish()
}

/// Without any message the caller's own start position is all there is.
pub fn nothing_received(conn: &mut Connection) -> Trace {
    let expect = |conn: &mut Connection, start: Option<MessageId>, wire: &str| {
        let mut h = Harness::open(conn, reader(start));
        h.cut();
        h.reconnect();
        assert_eq!(h.last_start(), wire);
        h.finish()
    };
    let latest = format!("subscribe {0}:{0}", i64::MAX);
    let mut trace = expect(conn, None, "subscribe default");
    for (start, wire) in [
        (MessageId::LATEST, latest.as_str()),
        (MessageId::EARLIEST, "subscribe -1:-1"),
        (id(3, 4, 1, 5), "subscribe 3:4"),
    ] {
        trace.extend(on_new_connection(|conn| expect(conn, Some(start), wire)));
    }
    trace
}

/// The broker lets a rollback duration override the start position, so it is sent only with the
/// caller's own.
pub fn rollback_duration(conn: &mut Connection) -> Trace {
    let request = || SubscribeRequest {
        start_message_rollback_duration_sec: Some(60),
        ..reader(Some(MessageId::LATEST))
    };
    let mut h = Harness::open(conn, request());
    h.cut();
    h.reconnect();
    h.publish(1..=1);
    h.cut();
    h.reconnect();
    assert_eq!(h.read_all(), ["1"]);
    assert_eq!(h.rollbacks, [Some(60), Some(60), None]);
    let mut trace = h.finish();
    trace.extend(on_new_connection(|conn| {
        let mut h = Harness::open(conn, request());
        h.seek(SeekTarget::MessageId(MessageId::LATEST));
        h.exchange();
        assert_eq!(h.rollbacks, [Some(60), None]);
        h.finish()
    }));
    trace
}

/// The position does not depend on how many subscribes it takes.
pub fn rejected_subscribe_is_retried(conn: &mut Connection) -> Trace {
    let mut h = Harness::latest(conn);
    h.publish_batch(1, 3);
    assert_eq!(h.read(1), ["1/0"]);
    h.cut();
    h.broker.on_subscribe = Reply::Reject;
    h.reconnect();
    let first = h.last_start().to_owned();
    h.broker.on_subscribe = Reply::Accept;
    let rejected = *h.subscribes.last().expect("a subscribe");
    assert!(
        h.conn
            .retry_consumer_subscribe_if_current(h.handle, rejected)
            .is_some()
    );
    h.exchange();
    assert_eq!(h.last_start(), first);
    assert_eq!(h.read_all(), ["1/1", "1/2"]);
    h.finish()
}

/// A consumer moved to the topic's new owner (ADR-0157) resumes there, and forgets a seek the
/// old connection never answered.
pub fn moved_to_another_connection(conn: &mut Connection) -> Trace {
    let mut h = Harness::latest(conn);
    h.publish(1..=4);
    assert_eq!(h.read(2), ["1", "2"]);
    h.broker.on_subscribe = Reply::Reject;
    h.unload();
    h.broker.on_seek = Reply::Never;
    let unanswered = h.seek(SeekTarget::MessageId(plain(1)));
    h.seek(SeekTarget::MessageId(plain(2)));
    h.exchange();
    let rejected = *h.subscribes.last().expect("a subscribe");
    let transfer = h
        .conn
        .take_consumer_for_rehome(h.handle, rejected)
        .expect("an established consumer can move");

    let mut owner = Connection::new(ConnectionConfig::default(), Arc::new(SystemTime::now));
    handshake(&mut owner, h.now);
    assert!(owner.adopt_consumer(transfer).is_ok());
    h.broker.on_subscribe = Reply::Accept;
    let mut h = Harness {
        conn: &mut owner,
        ..h
    };
    h.exchange();
    assert_eq!(h.last_start(), "subscribe 7:4");
    h.publish(5..=5);
    assert_eq!(h.read_all(), ["3", "4", "5"]);
    // Request ids are per connection: reach the one the old connection gave its seek.
    while h.conn.peek_next_request_id_for_test() < unanswered.0 {
        let _ = h.conn.get_last_message_id(h.handle);
    }
    h.broker.on_seek = Reply::Accept;
    assert_eq!(h.seek(SeekTarget::MessageId(plain(5))), unanswered);
    h.exchange();
    assert_eq!(h.last_start(), "subscribe 7:4");
    assert_eq!(h.read_all(), ["5"]);
    h.finish()
}

// --- Batches ---------------------------------------------------------------------------------

/// The broker sends a partly read batch again as a whole; the application sees only the rest.
pub fn partly_read_batch(conn: &mut Connection) -> Trace {
    let mut h = Harness::latest(conn);
    h.publish(0..=0);
    h.publish_batch(1, 4);
    assert_eq!(h.read(3), ["0", "1/0", "1/1"]);
    h.cut();
    h.publish(2..=2);
    h.reconnect();
    assert_eq!(h.last_start(), "subscribe 7:0");
    assert_eq!(h.read(1), ["1/2"]);
    // Again, before the end of the same batch.
    h.cut();
    h.reconnect();
    assert_eq!(h.read_all(), ["1/3", "2"]);
    let received = h
        .conn
        .consumer_stats(h.handle)
        .expect("stats")
        .total_msgs_received;
    // 5 at first, then 1/2 1/3 2, then 1/3 2: a discarded message is not a received one.
    assert_eq!(received, 10);
    h.finish()
}

/// A batch whose last member was read is over: none of it comes back, and nothing is left in the
/// batch ack tracker for it.
pub fn fully_read_batch(conn: &mut Connection) -> Trace {
    let mut h = Harness::latest(conn);
    h.publish_batch(1, 3);
    assert_eq!(h.read_all(), ["1/0", "1/1", "1/2"]);
    h.cut();
    h.reconnect();
    assert_eq!(h.last_start(), "subscribe 7:1");
    assert_eq!(h.read_all(), [""; 0]);
    let stats = h.conn.consumer_stats(h.handle).expect("stats");
    assert_eq!(stats.pending_batch_acks, 0);
    h.publish(2..=2);
    assert_eq!(h.read_all(), ["2"]);
    h.finish()
}

/// Members acknowledged before the cut stay acknowledged, so the rest completes the entry.
pub fn partly_read_batch_keeps_its_acks(conn: &mut Connection) -> Trace {
    let mut h = Harness::latest(conn);
    h.publish_batch(1, 3);
    let ack = |h: &mut Harness<'_>, index| {
        let request = AckRequest {
            message_ids: vec![id(LEDGER, 1, index, 3)],
            ack_type: pb::command_ack::AckType::Individual,
            properties: Vec::new(),
            txn_id: None,
        };
        let _ = h.conn.ack(h.handle, request, h.now);
        h.exchange();
    };
    assert_eq!(h.read(1), ["1/0"]);
    ack(&mut h, 0);
    h.cut();
    h.reconnect();
    assert_eq!(h.read_all(), ["1/1", "1/2"]);
    ack(&mut h, 1);
    ack(&mut h, 2);
    assert_eq!(
        h.ack_sets,
        [vec![0b110], vec![0b100], vec![]],
        "the last ack must cover the whole entry"
    );
    h.finish()
}

// --- Chunks ----------------------------------------------------------------------------------

/// `B` is read while `A` is incomplete: `A0` is before the position, `A1` behind it. The chunks
/// the consumer kept are not counted twice when the broker repeats them.
pub fn chunks_around_the_position(conn: &mut Connection) -> Trace {
    let mut h = Harness::latest(conn);
    h.publish_chunk(1, "A", 0, 3);
    h.publish(2..=2);
    h.publish_chunk(3, "A", 1, 3);
    assert_eq!(h.read_all(), ["2"]);
    h.cut();
    h.publish_chunk(4, "A", 2, 3);
    h.reconnect();
    assert_eq!(h.last_start(), "subscribe 7:2");
    assert_eq!(h.read_all(), ["A0A1A2"]);
    h.finish()
}

/// `A` is complete but was still queued when the connection was lost, so all of its chunks are
/// needed again, from before the position. The message read in between is not repeated, nor is `B`,
/// whose last chunk is in the repeated range, and `C` keeps the chunk it had.
pub fn queued_chunked_message(conn: &mut Connection) -> Trace {
    let mut h = Harness::latest(conn);
    h.publish_chunk(1, "B", 0, 2);
    h.publish_chunk(2, "A", 0, 2);
    h.publish_chunk(3, "C", 0, 2);
    h.publish_chunk(4, "B", 1, 2);
    h.publish(5..=5);
    h.publish_chunk(6, "A", 1, 2);
    assert_eq!(h.read(2), ["B0B1", "5"]);
    h.cut();
    h.reconnect();
    assert_eq!(h.last_start(), "subscribe 7:1");
    // Once more before anything new is accepted: the first chunk is still remembered.
    h.cut();
    h.broker.on_subscribe = Reply::Never;
    h.reconnect();
    h.cut();
    h.broker.on_subscribe = Reply::Accept;
    h.publish_chunk(7, "C", 1, 2);
    h.reconnect();
    assert_eq!(h.last_start(), "subscribe 7:1");
    assert_eq!(h.read_all(), ["A0A1", "C0C1"]);
    let stats = h.conn.consumer_stats(h.handle).expect("stats");
    // `A` on each of the three attaches, `B` and `C` once: a discarded message is not a received
    // one.
    assert_eq!(stats.total_chunked_msgs_received, 5);
    // The chunks of `A` are not asked for again.
    h.cut();
    h.reconnect();
    assert_eq!(h.last_start(), "subscribe 7:7");
    h.finish()
}

/// A chunked message that was read is not repeated, even when a range that holds all of its chunks
/// is.
pub fn chunked_message_read_before_the_cut(conn: &mut Connection) -> Trace {
    let mut h = Harness::latest(conn);
    h.publish_chunk(1, "A", 0, 2);
    h.publish_chunk(2, "B", 0, 2);
    h.publish_chunk(3, "B", 1, 2);
    h.publish_batch(4, 2);
    h.publish_chunk(5, "A", 1, 2);
    assert_eq!(h.read(3), ["B0B1", "4/0", "4/1"]);
    h.cut();
    h.reconnect();
    assert_eq!(h.last_start(), "subscribe 7:0");
    assert_eq!(h.read_all(), ["A0A1"]);
    h.finish()
}

/// A chunk that comes twice is dropped for a consumer that does not resume by itself too.
pub fn repeated_chunk_of_a_durable_consumer(conn: &mut Connection) -> Trace {
    let request = SubscribeRequest {
        durable: true,
        ..reader(None)
    };
    let mut h = Harness::open(conn, request);
    h.publish_chunk(1, "A", 0, 3);
    h.publish_chunk(2, "A", 1, 3);
    h.publish_chunk(3, "A", 1, 3);
    h.publish_chunk(4, "A", 2, 3);
    assert_eq!(h.read_all(), ["A0A1A2"]);
    std::mem::take(&mut h.trace)
}

// --- Seeks -----------------------------------------------------------------------------------

/// A seek includes its target. When the connection is lost before anything arrives, the consumer
/// must still resume at the target and not at its original start position.
pub fn seek_targets(conn: &mut Connection) -> Trace {
    let expect = |conn: &mut Connection, target: SeekTarget, wire: &str, read: &[&str]| {
        let mut h = Harness::latest(conn);
        h.publish(1..=5);
        assert_eq!(h.read_all().len(), 5);
        // Applied, but nothing is dispatched on the new attach before the cut.
        h.seek(target);
        h.exchange_requests();
        h.cut();
        h.reconnect();
        assert_eq!(h.last_start(), wire);
        assert_eq!(h.read_all(), read);
        h.cut();
        h.publish(6..=6);
        h.reconnect();
        assert_eq!(h.last_start(), "subscribe 7:5");
        assert_eq!(h.read_all(), ["6"]);
        h.finish()
    };
    let all = ["1", "2", "3", "4", "5"];
    let mut trace = expect(
        conn,
        SeekTarget::MessageId(plain(4)),
        "subscribe 7:3",
        &["4", "5"],
    );
    for (target, wire, read) in [
        (SeekTarget::MessageId(plain(1)), "subscribe 7:0", &all[..]),
        (
            SeekTarget::MessageId(MessageId::EARLIEST),
            "subscribe -1:-1",
            &all[..],
        ),
        // A publish time is not a position: start over, as the Java client does.
        (SeekTarget::PublishTime(4), "subscribe -1:-1", &all[..]),
    ] {
        trace.extend(on_new_connection(|conn| expect(conn, target, wire, read)));
    }
    trace
}

/// Members before the target of a seek stay skipped after a reconnect.
pub fn seek_inside_a_batch(conn: &mut Connection) -> Trace {
    let mut h = Harness::latest(conn);
    h.publish_batch(1, 4);
    assert_eq!(h.read_all().len(), 4);
    h.seek(SeekTarget::MessageId(id(LEDGER, 1, 2, 4)));
    h.exchange_requests();
    h.cut();
    h.reconnect();
    assert_eq!(h.last_start(), "subscribe 7:0");
    assert_eq!(h.read_all(), ["1/2", "1/3"]);
    h.finish()
}

/// The id of a chunked message is its last chunk's; a seek goes to the first one.
pub fn seek_to_a_chunked_message(conn: &mut Connection) -> Trace {
    let mut h = Harness::latest(conn);
    h.publish_chunk(1, "A", 0, 2);
    h.publish_chunk(2, "A", 1, 2);
    assert_eq!(h.read_all(), ["A0A1"]);
    h.seek(SeekTarget::MessageIdData(pb::MessageIdData {
        first_chunk_message_id: Some(Box::new(plain(1).to_pb())),
        ..plain(2).to_pb()
    }));
    h.exchange_requests();
    h.cut();
    h.reconnect();
    assert_eq!(h.last_start(), "subscribe 7:0");
    assert_eq!(h.read_all(), ["A0A1"]);
    h.finish()
}

/// The broker sends each message once after an awaited seek, so none is left in the queue to be
/// asked for again. A consumer that does not resume by itself still asks for a redelivery.
pub fn awaited_seek_delivers_once(conn: &mut Connection) -> Trace {
    let run = |conn: &mut Connection, target: SeekTarget| {
        let mut h = Harness::latest(conn);
        h.publish(1..=3);
        assert_eq!(h.read_all(), ["1", "2", "3"]);
        h.awaited_seek(target);
        assert_eq!(h.read(3), ["1", "2", "3"]);
        h.cut();
        h.publish(4..=6);
        h.reconnect();
        assert_eq!(h.last_start(), "subscribe 7:3");
        assert_eq!(h.read_all(), ["4", "5", "6"]);
        h.finish()
    };
    let mut trace = run(conn, SeekTarget::MessageId(MessageId::EARLIEST));
    for target in [SeekTarget::PublishTime(1), SeekTarget::MessageId(plain(1))] {
        trace.extend(on_new_connection(|conn| run(conn, target)));
    }
    for (sub_type, durable) in [(SubType::Shared, false), (SubType::Exclusive, true)] {
        trace.extend(on_new_connection(|conn| {
            let request = SubscribeRequest {
                sub_type,
                durable,
                ..reader(None)
            };
            let mut h = Harness::open(conn, request);
            h.publish(1..=1);
            h.awaited_seek(SeekTarget::MessageId(MessageId::EARLIEST));
            let trace = h.finish();
            assert_eq!(trace.last().expect("a trace"), "redeliver after seek true");
            trace
        }));
    }
    trace
}

/// Neither the queue, nor an incomplete chunked message, nor what an earlier re-attach had to
/// repeat outlives an applied seek.
pub fn seek_drops_what_was_received(conn: &mut Connection) -> Trace {
    let mut h = Harness::latest(conn);
    h.publish(1..=3);
    h.publish_chunk(4, "A", 0, 2);
    assert_eq!(h.read(2), ["1", "2"]);
    h.cut();
    h.reconnect();
    h.seek(SeekTarget::MessageId(plain(1)));
    h.exchange();
    assert_eq!(h.last_start(), "subscribe 7:0");
    h.publish_chunk(5, "A", 1, 2);
    assert_eq!(h.read_all(), ["1", "2", "3", "A0A1"]);
    let mut trace = h.finish();

    // `A` is complete and unread. In the second run a re-attach already asked for its chunks.
    for reattach_pending in [false, true] {
        trace.extend(on_new_connection(|conn| {
            let mut h = Harness::latest(conn);
            h.publish_chunk(1, "A", 0, 2);
            h.publish(2..=2);
            h.publish_chunk(3, "A", 1, 2);
            h.publish_chunk(4, "B", 0, 2);
            h.publish(5..=6);
            assert_eq!(h.read(1), ["2"]);
            if reattach_pending {
                h.cut();
                h.broker.on_subscribe = Reply::Never;
                h.reconnect();
                assert_eq!(h.last_start(), "subscribe 7:0");
                h.broker.on_subscribe = Reply::Accept;
            }
            h.seek(SeekTarget::MessageId(plain(5)));
            h.exchange();
            assert_eq!(h.last_start(), "subscribe 7:4");
            // The seek skipped the first half of `B`.
            h.publish_chunk(7, "B", 1, 2);
            assert_eq!(h.read_all(), ["5", "6"]);
            h.finish()
        }));
    }
    trace
}

/// A seek the broker refuses changes nothing, whether it still holds the consumer or not.
pub fn rejected_seek(conn: &mut Connection) -> Trace {
    let run = |conn: &mut Connection, closed_meanwhile: bool| {
        let mut h = Harness::latest(conn);
        h.publish(1..=4);
        h.publish_chunk(5, "A", 0, 2);
        h.publish_chunk(6, "A", 1, 2);
        assert_eq!(h.read(2), ["1", "2"]);
        h.broker.on_seek = Reply::Never;
        let request_id = h.seek(SeekTarget::MessageId(plain(1)));
        h.exchange();
        if closed_meanwhile {
            h.unload();
        }
        h.reply(Reply::Reject, request_id.0);
        h.exchange();
        assert_eq!(h.read(1), ["3"]);
        h.cut();
        h.publish(7..=7);
        h.reconnect();
        assert_eq!(h.last_start(), "subscribe 7:3");
        assert_eq!(h.read_all(), ["4", "A0A1", "7"]);
        h.finish()
    };
    let mut trace = run(conn, false);
    trace.extend(on_new_connection(|conn| run(conn, true)));
    trace
}

/// The caller sees such a seek fail, so the consumer goes on from where it was, prefetched
/// messages included.
pub fn seek_lost_with_the_connection(conn: &mut Connection) -> Trace {
    let mut h = Harness::latest(conn);
    h.publish(1..=4);
    assert_eq!(h.read(2), ["1", "2"]);
    h.broker.on_seek = Reply::Never;
    h.seek(SeekTarget::MessageId(MessageId::LATEST));
    h.exchange();
    h.cut();
    h.reconnect();
    assert_eq!(h.last_start(), "subscribe 7:2");
    assert_eq!(h.read_all(), ["3", "4"]);
    h.finish()
}

/// The last applied seek decides, in the order of the replies.
pub fn superseded_seek(conn: &mut Connection) -> Trace {
    let mut h = Harness::latest(conn);
    h.publish(1..=5);
    assert_eq!(h.read_all().len(), 5);
    h.broker.on_seek = Reply::Never;
    let first = h.seek(SeekTarget::MessageId(plain(4)));
    let second = h.seek(SeekTarget::MessageId(plain(2)));
    h.exchange();
    for (request_id, target) in [(first, 4), (second, 2)] {
        h.broker.seek(&pb::CommandSeek {
            message_id: Some(plain(target).to_pb()),
            ..Default::default()
        });
        h.reply(Reply::Accept, request_id.0);
        // What the first seek made the broker send is dropped by the second.
        h.exchange();
    }
    assert_eq!(h.last_start(), "subscribe 7:1");
    assert_eq!(h.read(1), ["2"]);
    h.cut();
    h.reconnect();
    assert_eq!(h.last_start(), "subscribe 7:2");
    assert_eq!(h.read_all(), ["3", "4", "5"]);
    let mut trace = h.finish();

    // A reply to the first seek that comes after the second one was applied takes nothing back.
    trace.extend(on_new_connection(|conn| {
        let mut h = Harness::latest(conn);
        h.publish(1..=5);
        assert_eq!(h.read_all().len(), 5);
        h.broker.on_seek = Reply::Never;
        let first = h.seek(SeekTarget::MessageId(plain(4)));
        let second = h.seek(SeekTarget::MessageId(plain(2)));
        h.exchange();
        h.broker.permits = 0;
        h.broker.seek(&pb::CommandSeek {
            message_id: Some(plain(2).to_pb()),
            ..Default::default()
        });
        h.reply(Reply::Accept, second.0);
        h.exchange();
        h.reply(Reply::Accept, first.0);
        while h.conn.poll_event().is_some() {}
        let queued = h.read_queued();
        assert_eq!(queued, ["2", "3", "4", "5"]);
        std::mem::take(&mut h.trace)
    }));
    trace
}

// --- Redelivery ------------------------------------------------------------------------------

/// The filter must not swallow a redelivery: neither one of a message the re-attach repeats, nor
/// one of an older message once the stream moved on.
pub fn redelivery_after_the_reattach(conn: &mut Connection) -> Trace {
    let mut h = Harness::latest(conn);
    h.publish_batch(1, 3);
    assert_eq!(h.read(2), ["1/0", "1/1"]);
    h.cut();
    h.broker.on_subscribe = Reply::Never;
    h.reconnect();
    // The application gives back what it holds before the broker has sent anything.
    h.conn
        .negative_ack(h.handle, vec![id(LEDGER, 1, 1, 3)], h.now);
    let _ = h.conn.poll_transmit();
    h.cut();
    h.broker.on_subscribe = Reply::Accept;
    h.reconnect();
    assert_eq!(h.read_all(), ["1/2"]);
    h.publish(2..=3);
    assert_eq!(h.read_all(), ["2", "3"]);
    h.conn.negative_ack(h.handle, vec![plain(2)], h.now);
    h.exchange();
    // The model never moves the cursor on an ack, so the rewind repeats the whole attach.
    assert_eq!(h.read_all(), ["1/0", "1/1", "1/2", "2", "3"]);

    // A redelivery request that reaches the live attach before its first dispatch.
    h.publish_batch(4, 2);
    assert_eq!(h.read(1), ["4/0"]);
    h.cut();
    handshake(h.conn, h.now);
    assert_eq!(h.conn.rebuild_consumers().len(), 1);
    h.conn
        .negative_ack(h.handle, vec![id(LEDGER, 4, 0, 2)], h.now);
    h.exchange();
    assert_eq!(h.read_all(), ["3", "4/0", "4/1"]);
    h.finish()
}

/// Redelivered messages that were queued again are still due after a reconnect, although newer
/// ones were read before them, and although a seek that never succeeded had set the queue aside.
pub fn redelivery_before_the_cut(conn: &mut Connection) -> Trace {
    let run = |conn: &mut Connection, seeking: bool| {
        let mut h = Harness::latest(conn);
        h.publish(1..=4);
        assert_eq!(h.read_all().len(), 4);
        h.conn.negative_ack(h.handle, vec![plain(2)], h.now);
        // Rewind to the message the application gave back.
        h.broker.mark_delete = 1;
        h.exchange();
        if seeking {
            h.broker.on_seek = Reply::Never;
            h.seek(SeekTarget::MessageId(plain(4)));
            h.exchange();
        }
        h.cut();
        h.reconnect();
        assert_eq!(h.last_start(), "subscribe 7:1");
        assert_eq!(h.read(1), ["2"]);
        h.cut();
        h.reconnect();
        assert_eq!(h.read_all(), ["3", "4"]);
        h.finish()
    };
    let mut trace = run(conn, false);
    trace.extend(on_new_connection(|conn| run(conn, true)));
    trace
}

/// Another cluster can hold the topic under lower ledger ids. The position is past the end there:
/// a consumer that did not start at the latest message reads the topic from its first one, and
/// what it finds is not mistaken for something it already received.
pub fn older_ledgers_are_not_filtered(conn: &mut Connection) -> Trace {
    let run = |conn: &mut Connection, request: SubscribeRequest, seek, expected: &[&str]| {
        let mut h = Harness::open(conn, request);
        h.publish(1..=3);
        assert_eq!(h.read_all().len(), 3);
        if let Some(target) = seek {
            h.seek(target);
            h.exchange();
            // Nothing or everything, but the position is the consumer's own either way.
            h.read_all();
        }
        h.cut();
        h.broker.log.clear();
        for (entry, body) in [(0, "a"), (1, "b")] {
            let body = Bytes::from_static(body.as_bytes());
            h.append(2, entry, pb::MessageMetadata::default(), body);
        }
        h.reconnect();
        let body = Bytes::from_static(b"c");
        h.append(2, 2, pb::MessageMetadata::default(), body);
        h.dispatch();
        assert_eq!(h.read_all(), expected);
        h.finish()
    };
    let whole = ["a", "b", "c"].as_slice();
    let earliest = Some(MessageId::EARLIEST);
    let latest = Some(MessageId::LATEST);
    let mut trace = run(conn, reader(earliest), None, whole);
    let explicit = Some(id(LEDGER, 0, -1, 0));
    let from_earliest = SubscribeRequest {
        initial_position: InitialPosition::Earliest,
        ..reader(None)
    };
    for (request, seek, expected) in [
        (reader(explicit), None, whole),
        // The caller asked for the latest message, so the backlog of the other cluster is skipped.
        (reader(latest), None, &whole[2..]),
        (reader(None), None, &whole[2..]),
        // The request's own fallback stands.
        (from_earliest, None, whole),
        // The last seek counts, not the request.
        (reader(latest), earliest, whole),
        (reader(earliest), latest, &whole[2..]),
    ] {
        trace.extend(on_new_connection(|conn| {
            run(conn, request, seek.map(SeekTarget::MessageId), expected)
        }));
    }
    // A consumer that received nothing has no position: the request is repeated as it was.
    trace.extend(on_new_connection(|conn| {
        let mut h = Harness::open(conn, reader(explicit));
        h.cut();
        h.append(2, 0, pb::MessageMetadata::default(), Bytes::new());
        h.reconnect();
        assert_eq!(h.read_all(), [""; 0]);
        h.finish()
    }));
    trace
}

/// `(ledger, -1)`, the head of an empty ledger, already names what precedes the first entry.
pub fn seek_before_the_first_entry_of_a_ledger(conn: &mut Connection) -> Trace {
    let mut h = Harness::latest(conn);
    let first = pb::MessageMetadata::default();
    h.append(LEDGER - 1, 0, first, Bytes::from_static(b"previous ledger"));
    h.publish(0..=1);
    assert_eq!(h.read_all(), ["previous ledger", "0", "1"]);
    h.seek(SeekTarget::MessageId(id(LEDGER, u64::MAX, -1, 0)));
    h.exchange_requests();
    h.cut();
    h.reconnect();
    assert_eq!(h.last_start(), "subscribe 7:-1");
    assert_eq!(h.read_all(), ["0", "1"]);
    h.finish()
}

// --- Flow control and dead letters -----------------------------------------------------------

/// The owner of a zero-queue consumer asked for one message. A discarded one must not use up the
/// request.
pub fn zero_queue(conn: &mut Connection) -> Trace {
    let request = SubscribeRequest {
        receiver_queue_size: 0,
        ..reader(None)
    };
    let mut h = Harness::open(conn, request);
    h.publish(1..=2);
    let next = |h: &mut Harness<'_>| {
        h.conn.flow(h.handle, 1);
        h.exchange();
        h.read(1)
    };
    assert_eq!(next(&mut h), ["1"]);
    h.cut();
    h.conn.flow(h.handle, 1);
    h.reconnect();
    assert_eq!(h.last_start(), "subscribe 7:1");
    assert_eq!(h.read(1), ["2"]);
    h.publish(3..=3);
    assert_eq!(next(&mut h), ["3"]);

    // While paused the permit is owed. A new attach grants the request again by itself, so what
    // the lost one owed must not be added to it.
    h.conn.set_paused(h.handle, true);
    h.cut();
    h.conn.flow(h.handle, 1);
    h.reconnect();
    h.cut();
    h.reconnect();
    h.publish(4..=5);
    assert_eq!(h.read_all(), [""; 0]);
    h.conn.set_paused(h.handle, false);
    h.exchange();
    assert_eq!(h.read_all(), ["4"]);
    h.finish()
}

/// A dead letter is behind the position, so the broker does not send it again: the reconnect must
/// not drop it before it is republished.
pub fn dead_letters_survive(conn: &mut Connection) -> Trace {
    let request = SubscribeRequest {
        max_redeliver_count: 1,
        ..reader(None)
    };
    let mut h = Harness::open(conn, request);
    h.publish(1..=2);
    for _ in 0..2 {
        assert_eq!(h.read_all(), ["1", "2"]);
        h.conn.negative_ack(h.handle, vec![plain(1)], h.now);
        h.exchange();
    }
    h.cut();
    h.reconnect();
    let epoch = h.conn.session_epoch();
    let dead = h.conn.drain_dead_letter(h.handle);
    assert_eq!(dead.len(), 2);
    // A republish the next cut interrupts gives them back.
    h.cut();
    h.conn.restore_dead_letter(h.handle, epoch, dead);
    h.reconnect();
    assert_eq!(h.conn.drain_dead_letter(h.handle).len(), 2);
    let mut trace = h.finish();

    // A seek to a publish time has no position to compare a dead letter with: the subscribe names
    // the earliest message, but the cursor the seek moved is behind the dead letter.
    trace.extend(on_new_connection(|conn| {
        let request = SubscribeRequest {
            max_redeliver_count: 1,
            ..reader(None)
        };
        let mut h = Harness::open(conn, request);
        h.publish(1..=3);
        h.read_all();
        h.broker.log[0].redeliveries = 1;
        h.conn.negative_ack(h.handle, vec![plain(1)], h.now);
        h.exchange();
        h.broker.on_subscribe = Reply::Reject;
        // The broker disconnects the consumer to apply a seek.
        h.broker.permits = 0;
        h.seek(SeekTarget::PublishTime(3));
        h.exchange();
        h.broker.on_subscribe = Reply::Accept;
        let rejected = *h.subscribes.last().expect("a subscribe");
        assert!(
            h.conn
                .retry_consumer_subscribe_if_current(h.handle, rejected)
                .is_some()
        );
        h.exchange();
        assert_eq!(h.last_start(), "subscribe -1:-1");
        assert_eq!(h.read_all(), ["3"]);
        assert_eq!(h.conn.drain_dead_letter(h.handle).len(), 1);
        h.finish()
    }));
    trace
}

/// A dead letter that is not behind the position is sent again, so it must not be republished too.
pub fn dead_letters_sent_again_are_dropped(conn: &mut Connection) -> Trace {
    /// 1 is read again after a redelivery, 2 is a dead letter and `queued` are in the queue.
    fn dead_letter<'a>(conn: &'a mut Connection, queued: &[&str]) -> Harness<'a> {
        let request = SubscribeRequest {
            max_redeliver_count: 1,
            ..reader(None)
        };
        let mut h = Harness::open(conn, request);
        h.publish(1..=2 + queued.len() as u64);
        h.read_all();
        h.broker.log[1].redeliveries = 1;
        h.conn.negative_ack(h.handle, vec![plain(2)], h.now);
        h.exchange();
        assert_eq!(h.read(1), ["1"]);
        h
    }
    let mut h = dead_letter(conn, &["3"]);
    h.cut();
    assert!(h.conn.drain_dead_letter(h.handle).is_empty());
    h.reconnect();
    assert_eq!(h.read_all(), ["2", "3"]);
    let mut trace = h.finish();

    // Taken by a republish that the cut interrupted. It gives them back before the consumer is
    // attached again, or once 2 was read again.
    for reattached in [false, true] {
        trace.extend(on_new_connection(|conn| {
            let mut h = dead_letter(conn, &["3"]);
            let epoch = h.conn.session_epoch();
            let dead = h.conn.drain_dead_letter(h.handle);
            assert_eq!(dead.len(), 1);
            h.cut();
            if reattached {
                h.reconnect();
                assert_eq!(h.read_all(), ["2", "3"]);
            }
            h.conn.restore_dead_letter(h.handle, epoch, dead);
            assert!(h.conn.drain_dead_letter(h.handle).is_empty());
            if !reattached {
                h.reconnect();
            }
            h.finish()
        }));
    }

    // Nothing was handed over yet: the position is the dead letter itself.
    trace.extend(on_new_connection(|conn| {
        let request = SubscribeRequest {
            max_redeliver_count: 1,
            ..reader(None)
        };
        let mut h = Harness::open(conn, request);
        h.append(LEDGER, 1, pb::MessageMetadata::default(), Bytes::from("1"));
        h.broker.log[0].redeliveries = 2;
        h.dispatch();
        assert_eq!(h.read_all(), [""; 0]);
        h.cut();
        h.reconnect();
        assert!(h.conn.drain_dead_letter(h.handle).is_empty());
        assert_eq!(h.read_all(), ["1"]);
        h.finish()
    }));

    // The connection survives, so the queue does too: 3 is behind the dead letter.
    trace.extend(on_new_connection(|conn| {
        let mut h = dead_letter(conn, &["3"]);
        h.unload();
        assert_eq!(h.last_start(), "subscribe 7:3");
        assert_eq!(h.conn.drain_dead_letter(h.handle).len(), 1);
        assert_eq!(h.read_all(), ["3"]);
        h.finish()
    }));
    trace.extend(on_new_connection(|conn| {
        let mut h = dead_letter(conn, &[]);
        h.unload();
        assert_eq!(h.last_start(), "subscribe 7:1");
        assert!(h.conn.drain_dead_letter(h.handle).is_empty());
        assert_eq!(h.read_all(), ["2"]);
        h.finish()
    }));

    // `B` starts before the position and ends behind it: the broker does not send `B` again.
    trace.extend(on_new_connection(|conn| {
        let request = SubscribeRequest {
            max_redeliver_count: 1,
            ..reader(None)
        };
        let mut h = Harness::open(conn, request);
        h.publish_chunk(1, "B", 0, 2);
        h.publish(2..=2);
        h.publish_chunk(3, "B", 1, 2);
        assert_eq!(h.read_all(), ["2", "B0B1"]);
        // The redelivery count of a chunked message can come from either chunk.
        h.broker.log[0].redeliveries = 1;
        h.broker.log[2].redeliveries = 1;
        h.conn.negative_ack(h.handle, vec![plain(3)], h.now);
        h.exchange();
        assert_eq!(h.read_all(), ["2"]);
        h.cut();
        h.reconnect();
        assert_eq!(h.read_all(), [""; 0]);
        assert_eq!(h.conn.drain_dead_letter(h.handle).len(), 1);
        h.finish()
    }));
    trace
}

// --- Scope -----------------------------------------------------------------------------------

/// A durable consumer defers to the broker's cursor (ADR-0096). A non-durable `Shared` or
/// `Key_Shared` one starts over from its original position (ADR-0099), after a seek too.
pub fn other_consumers_are_unchanged(conn: &mut Connection) -> Trace {
    let run = |conn: &mut Connection, sub_type: SubType, durable: bool, wire: &str| {
        let request = SubscribeRequest {
            sub_type,
            durable,
            ..reader(Some(plain(0)))
        };
        let mut h = Harness::open(conn, request);
        h.publish(1..=3);
        assert_eq!(h.read(2), ["1", "2"]);
        h.unload();
        assert_eq!(h.last_start(), wire);
        h.cut();
        h.reconnect();
        assert_eq!(h.last_start(), wire);
        h.seek(SeekTarget::MessageId(plain(3)));
        h.exchange();
        assert_eq!(h.last_start(), "subscribe default");
        assert_eq!(h.read_all(), ["3"]);
        h.finish()
    };
    let mut trace = run(conn, SubType::Exclusive, true, "subscribe default");
    for sub_type in [SubType::Shared, SubType::KeyShared] {
        trace.extend(on_new_connection(|conn| {
            run(conn, sub_type, false, "subscribe 7:0")
        }));
    }
    trace
}
