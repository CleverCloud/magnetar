// SPDX-License-Identifier: Apache-2.0

//! ADR-0024 layer (d) for issue #935 (ADR-0157): tokio ↔ moonpool parity for the primitives
//! that move an ESTABLISHED producer or consumer to the connection of its topic's new owner.
//!
//! Each engine builds two `ConnectionShared` — the old owner A and the new owner B — that
//! number their handles from one shared `HandleIdAllocator`, exactly as a pooled client does.
//! Every scenario runs once per engine and must leave identical outbound frames on A and B,
//! identical event streams and identical results. Running it here also gives the transfer
//! primitives, the allocator and the broker-identity rule their Moonpool-domain coverage
//! (ADR-0121).

#![allow(clippy::too_many_lines)]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::Waker;
use std::time::Instant;

use bytes::{Bytes, BytesMut};
use magnetar_proto::lookup::{BrokerIdentity, RouteTarget, same_host_port, target_identity};
use magnetar_proto::producer::OutgoingMessage;
use magnetar_proto::{
    AckRequest, Connection, ConnectionConfig, ConnectionEvent, ConsumerHandle,
    CreateProducerRequest, HandleIdAllocator, HandleState, MessageId, OpOutcome, PendingOpKey,
    ProducerHandle, RequestId, SeekTarget, SubscribeRequest, decode_one, encode_command,
    encode_payload, pb,
};

/// Run `scenario` on each engine with two connections sharing one allocator, and require
/// identical results.
fn both<T: PartialEq + std::fmt::Debug>(
    scenario: impl Fn(&mut Connection, &mut Connection) -> T,
) -> T {
    let tokio = {
        let ids = Arc::new(HandleIdAllocator::new());
        let a = magnetar_runtime_tokio::ConnectionShared::new(ConnectionConfig::default());
        let b = magnetar_runtime_tokio::ConnectionShared::new(ConnectionConfig::default());
        let mut a = a.inner.lock();
        let mut b = b.inner.lock();
        a.set_handle_id_allocator(ids.clone());
        b.set_handle_id_allocator(ids);
        scenario(&mut a, &mut b)
    };
    let moonpool = {
        let ids = Arc::new(HandleIdAllocator::new());
        let a = magnetar_runtime_moonpool::ConnectionShared::new(ConnectionConfig::default());
        let b = magnetar_runtime_moonpool::ConnectionShared::new(ConnectionConfig::default());
        let mut a = a.inner.lock();
        let mut b = b.inner.lock();
        a.set_handle_id_allocator(ids.clone());
        b.set_handle_id_allocator(ids);
        scenario(&mut a, &mut b)
    };
    assert_eq!(tokio, moonpool, "tokio and moonpool diverged");
    tokio
}

/// Counts its wakes.
#[derive(Default)]
struct CountingWake(AtomicUsize);

impl std::task::Wake for CountingWake {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

fn feed(conn: &mut Connection, cmd: &pb::BaseCommand) {
    let mut buf = BytesMut::new();
    encode_command(&mut buf, cmd).expect("encode");
    conn.handle_bytes(Instant::now(), &buf)
        .expect("handle frame");
}

fn handshake(conn: &mut Connection) {
    if conn.is_connected() {
        return;
    }
    conn.begin_handshake().expect("handshake");
    feed(
        conn,
        &pb::BaseCommand {
            r#type: pb::base_command::Type::Connected as i32,
            connected: Some(pb::CommandConnected {
                server_version: "magnetar-935".to_owned(),
                protocol_version: Some(21),
                max_message_size: Some(5 * 1024 * 1024),
                feature_flags: Some(pb::FeatureFlags::default()),
            }),
            ..Default::default()
        },
    );
    let _ = conn.poll_transmit();
    while conn.poll_event().is_some() {}
}

/// Decode every command in `conn`'s outbound buffer, in wire order.
fn outbound(conn: &mut Connection) -> Vec<pb::BaseCommand> {
    let mut cursor = conn.poll_transmit();
    let mut commands = Vec::new();
    while !cursor.is_empty() {
        commands.push(decode_one(&mut cursor).expect("decode").command);
    }
    commands
}

/// A comparable summary of `conn`'s queued events, drained in order.
fn events(conn: &mut Connection) -> Vec<String> {
    std::iter::from_fn(|| conn.poll_event())
        .map(|event| match event {
            ConnectionEvent::ActiveConsumerChanged { handle, active } => {
                format!("ActiveConsumerChanged({}, {active})", handle.0)
            }
            ConnectionEvent::ProducerReady { handle, .. } => format!("ProducerReady({})", handle.0),
            ConnectionEvent::SubscribeAcked { handle, .. } => {
                format!("SubscribeAcked({})", handle.0)
            }
            other => format!("{other:?}")
                .split([' ', '{', '('])
                .next()
                .unwrap_or_default()
                .to_owned(),
        })
        .collect()
}

fn producer_success(conn: &mut Connection, request_id: RequestId) {
    feed(
        conn,
        &pb::BaseCommand {
            r#type: pb::base_command::Type::ProducerSuccess as i32,
            producer_success: Some(pb::CommandProducerSuccess {
                request_id: request_id.0,
                producer_name: "rehome-935".to_owned(),
                last_sequence_id: Some(-1),
                schema_version: None,
                topic_epoch: None,
                producer_ready: Some(true),
            }),
            ..Default::default()
        },
    );
}

fn subscribe_success(conn: &mut Connection, request_id: RequestId) {
    feed(
        conn,
        &pb::BaseCommand {
            r#type: pb::base_command::Type::Success as i32,
            success: Some(pb::CommandSuccess {
                request_id: request_id.0,
                schema: None,
            }),
            ..Default::default()
        },
    );
}

fn reject(conn: &mut Connection, request_id: RequestId) {
    feed(
        conn,
        &pb::BaseCommand {
            r#type: pb::base_command::Type::Error as i32,
            error: Some(pb::CommandError {
                request_id: request_id.0,
                error: pb::ServerError::ServiceNotReady as i32,
                message: "not served by this instance".to_owned(),
            }),
            ..Default::default()
        },
    );
}

fn receipt(conn: &mut Connection, handle: ProducerHandle, sequence_id: u64) {
    feed(
        conn,
        &pb::BaseCommand {
            r#type: pb::base_command::Type::SendReceipt as i32,
            send_receipt: Some(pb::CommandSendReceipt {
                producer_id: handle.0,
                sequence_id,
                message_id: Some(pb::MessageIdData {
                    ledger_id: 1,
                    entry_id: sequence_id,
                    ..Default::default()
                }),
                highest_sequence_id: None,
            }),
            ..Default::default()
        },
    );
}

fn outgoing(payload: &'static [u8]) -> OutgoingMessage {
    OutgoingMessage {
        payload: Bytes::from_static(payload),
        metadata: pb::MessageMetadata::default(),
        uncompressed_size: payload.len() as u32,
        num_messages: 1,
        txn_id: None,
        source_message_id: None,
    }
}

/// Attach a named producer on `conn`.
fn established_producer(conn: &mut Connection) -> ProducerHandle {
    handshake(conn);
    let rid = RequestId(conn.peek_next_request_id_for_test());
    let handle = conn.create_producer(CreateProducerRequest {
        topic: "persistent://public/default/rehome-935".to_owned(),
        producer_name: Some("rehome-935".to_owned()),
        ..Default::default()
    });
    let _ = conn.poll_transmit();
    producer_success(conn, rid);
    while conn.poll_event().is_some() {}
    handle
}

/// Attach a Failover consumer on `conn`, the way a runtime does: take the subscribe
/// completion, then grant the initial flow.
fn established_consumer(conn: &mut Connection) -> ConsumerHandle {
    handshake(conn);
    let rid = RequestId(conn.peek_next_request_id_for_test());
    let handle = conn.subscribe(SubscribeRequest {
        topic: "persistent://public/default/rehome-935".to_owned(),
        subscription: "rehome-935".to_owned(),
        sub_type: pb::command_subscribe::SubType::Failover,
        ..Default::default()
    });
    subscribe_success(conn, rid);
    assert!(conn.consume_initial_consumer_subscribe_completion(handle));
    let _ = conn.initial_flow(handle, Instant::now());
    let _ = conn.poll_transmit();
    while conn.poll_event().is_some() {}
    handle
}

/// The broker unloads the producer's bundle and rejects the in-place re-attach: returns the
/// failed request id the driver's retry leg carries. The retry the rejection armed stays
/// queued, so the take has to discard it.
fn failed_producer(conn: &mut Connection, handle: ProducerHandle) -> RequestId {
    let rid = RequestId(conn.peek_next_request_id_for_test());
    feed(
        conn,
        &pb::BaseCommand {
            r#type: pb::base_command::Type::CloseProducer as i32,
            close_producer: Some(pb::CommandCloseProducer {
                producer_id: handle.0,
                request_id: 0,
                assigned_broker_service_url: None,
                assigned_broker_service_url_tls: None,
            }),
            ..Default::default()
        },
    );
    let _ = conn.poll_transmit();
    reject(conn, rid);
    rid
}

/// Consumer twin of [`failed_producer`].
fn failed_consumer(conn: &mut Connection, handle: ConsumerHandle) -> RequestId {
    let rid = RequestId(conn.peek_next_request_id_for_test());
    feed(
        conn,
        &pb::BaseCommand {
            r#type: pb::base_command::Type::CloseConsumer as i32,
            close_consumer: Some(pb::CommandCloseConsumer {
                consumer_id: handle.0,
                request_id: 0,
                assigned_broker_service_url: None,
                assigned_broker_service_url_tls: None,
            }),
            ..Default::default()
        },
    );
    let _ = conn.poll_transmit();
    reject(conn, rid);
    rid
}

fn deliver(conn: &mut Connection, handle: ConsumerHandle, entry_id: u64) {
    let cmd = pb::BaseCommand {
        r#type: pb::base_command::Type::Message as i32,
        message: Some(pb::CommandMessage {
            consumer_id: handle.0,
            message_id: pb::MessageIdData {
                ledger_id: 1,
                entry_id,
                ..Default::default()
            },
            redelivery_count: Some(0),
            ack_set: Vec::new(),
            consumer_epoch: None,
        }),
        ..Default::default()
    };
    let metadata = pb::MessageMetadata {
        producer_name: "rehome-935".to_owned(),
        sequence_id: entry_id,
        publish_time: 1_700_000_000_000,
        ..Default::default()
    };
    let mut buf = BytesMut::new();
    encode_payload(&mut buf, &cmd, &metadata, b"queued").expect("encode");
    conn.handle_bytes(Instant::now(), &buf).expect("deliver");
}

/// `(producer_id, consumer_id)` of every open and subscribe in `commands`.
fn opens(commands: &[pb::BaseCommand]) -> Vec<(Option<u64>, Option<u64>)> {
    commands
        .iter()
        .map(|cmd| {
            (
                cmd.producer.as_ref().map(|open| open.producer_id),
                cmd.subscribe.as_ref().map(|sub| sub.consumer_id),
            )
        })
        .collect()
}

/// Producer ids and consumer ids come from the one allocator, whichever connection asks.
#[test]
fn handle_ids_are_client_wide_identically() {
    let ids = both(|a, b| {
        let producers = [
            a.create_producer(CreateProducerRequest::default()).0,
            b.create_producer(CreateProducerRequest::default()).0,
            a.create_producer(CreateProducerRequest::default()).0,
        ];
        let consumers = [
            b.subscribe(SubscribeRequest::default()).0,
            a.subscribe(SubscribeRequest::default()).0,
        ];
        (producers, consumers)
    });
    assert_eq!(ids, ([0, 1, 2], [0, 1]));
}

/// A producer moves from A to B with its slot, request, reset-time snapshots, untaken
/// receipts and slab wakers; B re-attaches it under the same id and name at `epoch + 1` and
/// replays the pending sends with their original sequence ids; A stages nothing and keeps no
/// retry for it.
#[test]
fn producer_take_and_adopt_move_identically() {
    let observed = both(|a, b| {
        let handle = established_producer(a);
        handshake(b);
        let receipted = a
            .send(handle, outgoing(b"r"), 0, Instant::now())
            .expect("send");
        let snapshotted = a
            .send(handle, outgoing(b"s"), 0, Instant::now())
            .expect("send");
        let _ = a.poll_transmit();
        receipt(a, handle, receipted.0);
        a.mark_disconnected();
        a.reset();
        handshake(a);
        let rebuilt = RequestId(a.peek_next_request_id_for_test());
        let _ = a.rebuild_producers();
        let _ = a.poll_transmit();
        reject(a, rebuilt);
        a.register_waker(
            PendingOpKey::Send(handle, snapshotted),
            Waker::noop().clone(),
        );
        let staged = a
            .send(handle, outgoing(b"t"), 0, Instant::now())
            .expect("send");

        let transfer = a
            .take_producer_for_rehome(handle, rebuilt)
            .expect("eligible");
        let moved = (
            transfer.handle(),
            format!("{transfer:?}").starts_with("ProducerTransfer"),
        );
        let a_after_take = (
            outbound(a),
            a.poll_driver_retry().is_none(),
            a.producer(handle).is_none(),
        );
        let (opened, wakers) = b.adopt_producer(transfer, Instant::now()).expect("adopted");
        let opened = opened.expect("emitted");
        let b_open = outbound(b);
        let untaken = matches!(
            b.take_outcome(PendingOpKey::Send(handle, receipted)),
            Some(OpOutcome::SendReceipt { .. })
        );
        producer_success(b, opened);
        let b_replay: Vec<u64> = outbound(b)
            .iter()
            .filter_map(|cmd| cmd.send.as_ref().map(|send| send.sequence_id))
            .collect();
        let state = b.producer(handle).map(|slot| slot.handle_state());
        (
            moved,
            a_after_take,
            wakers.len(),
            b_open,
            untaken,
            b_replay,
            (snapshotted.0, staged.0),
            events(b),
            state,
        )
    });
    let (moved, a_after_take, wakers, b_open, untaken, replay, (s, t), b_events, state) = observed;
    let (a_frames, no_retry, a_empty) = a_after_take;
    assert_eq!(moved, (ProducerHandle(0), true));
    assert!(
        a_frames.is_empty() && a_empty,
        "A keeps nothing and stages no close"
    );
    assert!(
        no_retry,
        "the queued retry for the moved handle is discarded"
    );
    assert_eq!(wakers, 1);
    let open = b_open
        .iter()
        .find_map(|cmd| cmd.producer.as_ref())
        .expect("CommandProducer on B");
    assert_eq!(open.producer_id, 0);
    assert_eq!(open.producer_name.as_deref(), Some("rehome-935"));
    assert_eq!(open.epoch, Some(2), "create 0, rebuild 1, re-home 2");
    assert!(untaken, "the untaken receipt travelled");
    assert_eq!(replay, vec![s, t]);
    assert!(b_events.contains(&"ProducerReady(0)".to_owned()));
    assert_eq!(state, Some(HandleState::Ready));
}

/// A consumer moves with its queue and its slot state; A's acknowledgement, seek and
/// last-message-id requests for it are settled there with the same outcomes on both engines,
/// and the seek's frozen queue is rolled back, waking the parked receive.
#[test]
fn consumer_take_and_adopt_move_identically() {
    let observed = both(|a, b| {
        let handle = established_consumer(a);
        handshake(b);
        deliver(a, handle, 1);
        let _ = events(a);
        let failed = failed_consumer(a, handle);
        let ack = a.ack(
            handle,
            AckRequest {
                message_ids: vec![MessageId {
                    ledger_id: 1,
                    entry_id: 1,
                    partition: -1,
                    batch_index: -1,
                    batch_size: -1,
                }],
                ack_type: pb::command_ack::AckType::Individual,
                properties: Vec::new(),
                txn_id: None,
            },
            Instant::now(),
        );
        let last = a.get_last_message_id(handle);
        let seek = a.seek(handle, SeekTarget::PublishTime(0));
        feed(
            a,
            &pb::BaseCommand {
                r#type: pb::base_command::Type::ActiveConsumerChange as i32,
                active_consumer_change: Some(pb::CommandActiveConsumerChange {
                    consumer_id: handle.0,
                    is_active: Some(true),
                }),
                ..Default::default()
            },
        );
        let _ = a.poll_transmit();
        let receive_wakes = Arc::new(CountingWake::default());
        let _ = a
            .consumer(handle)
            .expect("slot")
            .state
            .lock()
            .register_receive_waker(Arc::clone(&receive_wakes).into());

        let transfer = a
            .take_consumer_for_rehome(handle, failed)
            .expect("eligible");
        let woken_by_rollback = receive_wakes.0.load(Ordering::SeqCst);
        let moved = (
            transfer.handle(),
            format!("{transfer:?}").starts_with("ConsumerTransfer"),
        );
        let settled: Vec<String> = [ack, last, seek]
            .into_iter()
            .map(|rid| format!("{:?}", a.take_outcome(PendingOpKey::Request(rid))))
            .collect();
        let a_after_take = (
            outbound(a),
            a.poll_driver_retry().is_none(),
            a.consumer(handle).is_none(),
        );
        let (subscribed, wakers) = b.adopt_consumer(transfer).expect("adopted");
        let subscribed = subscribed.expect("emitted");
        let b_subscribe = outbound(b);
        subscribe_success(b, subscribed);
        let b_flow = outbound(b);
        let slot_state = b.consumer(handle).map(|slot| {
            let state = slot.state.lock();
            (state.queue.len(), state.is_active)
        });
        (
            moved,
            settled,
            a_after_take,
            (woken_by_rollback, wakers.len()),
            b_subscribe,
            b_flow,
            slot_state,
        )
    });
    let (moved, settled, a_after_take, wakes, sub, flow, slot_state) = observed;
    let (a_frames, no_retry, a_empty) = a_after_take;
    assert_eq!(moved, (ConsumerHandle(0), true));
    assert!(
        settled[0].contains("code: -1"),
        "the orphaned ack fails (#346)"
    );
    for outcome in &settled[1..] {
        assert!(outcome.contains("code: 6"), "ServiceNotReady: {outcome}");
        assert!(outcome.contains("consumer re-homed to another broker; retry"));
    }
    assert!(a_frames.is_empty() && a_empty);
    assert!(
        no_retry,
        "the queued retry for the moved handle is discarded"
    );
    assert_eq!(
        wakes,
        (1, 0),
        "rolling the seek back wakes the parked receive; nothing is left to hand back"
    );
    let subscribe = sub
        .iter()
        .find_map(|cmd| cmd.subscribe.as_ref())
        .expect("CommandSubscribe on B");
    assert_eq!(subscribe.consumer_id, 0);
    assert!(
        flow.iter()
            .any(|cmd| cmd.flow.as_ref().is_some_and(|f| f.consumer_id == 0)),
        "the deferred initial flow follows the success"
    );
    assert_eq!(
        slot_state,
        Some((1, Some(true))),
        "the queue and the active state travelled, the seek's freeze rolled back"
    );
}

/// A reconnecting destination stores both handles and its rebuild re-attaches them; the
/// parked receive waker is handed back by the adoption, and a forgotten seek's request is
/// dropped with the move.
#[test]
fn disconnected_destination_defers_to_rebuild_identically() {
    let observed = both(|a, b| {
        let producer = established_producer(a);
        let consumer = established_consumer(a);
        handshake(b);
        b.mark_disconnected();
        let failed = failed_producer(a, producer);
        let transfer = a
            .take_producer_for_rehome(producer, failed)
            .expect("eligible");
        let (opened, _) = b.adopt_producer(transfer, Instant::now()).expect("adopted");
        let failed = failed_consumer(a, consumer);
        let _ = a
            .consumer(consumer)
            .expect("slot")
            .state
            .lock()
            .register_receive_waker(Waker::noop().clone());
        let seek = a.seek(consumer, SeekTarget::PublishTime(0));
        assert!(a.abandon_consumer_seek_waiter(consumer, seek));
        let transfer = a
            .take_consumer_for_rehome(consumer, failed)
            .expect("eligible");
        let forgotten_dropped = !a.has_pending_request_for_test(seek);
        let (subscribed, wakers) = b.adopt_consumer(transfer).expect("adopted");
        let before = outbound(b);
        b.reset();
        handshake(b);
        let rebuilt = (b.rebuild_producers().len(), b.rebuild_consumers().len());
        let after = opens(&outbound(b));
        (
            opened,
            subscribed,
            forgotten_dropped,
            wakers.len(),
            before,
            rebuilt,
            after,
        )
    });
    let (opened, subscribed, forgotten_dropped, wakers, before, rebuilt, after) = observed;
    assert!(opened.is_none() && subscribed.is_none());
    assert!(forgotten_dropped);
    assert_eq!(wakers, 1);
    assert!(before.is_empty(), "nothing is emitted before the handshake");
    assert_eq!(rebuilt, (1, 1));
    assert!(after.contains(&(Some(0), None)));
    assert!(after.contains(&(None, Some(0))));
}

/// A destination whose new handshake has completed but whose supervisor has not yet run the
/// rebuild leaves both handles to that rebuild, so each is opened exactly once on the wire
/// instead of once by the adoption and again by the rebuild.
#[test]
fn handshaked_destination_awaiting_rebuild_defers_identically() {
    let observed = both(|a, b| {
        let producer = established_producer(a);
        let consumer = established_consumer(a);
        handshake(b);
        b.reset();
        handshake(b);
        let failed = failed_producer(a, producer);
        let transfer = a
            .take_producer_for_rehome(producer, failed)
            .expect("eligible");
        let (opened, _) = b.adopt_producer(transfer, Instant::now()).expect("adopted");
        let failed = failed_consumer(a, consumer);
        let transfer = a
            .take_consumer_for_rehome(consumer, failed)
            .expect("eligible");
        let (subscribed, _) = b.adopt_consumer(transfer).expect("adopted");
        let before = outbound(b);
        let rebuilt = (b.rebuild_producers().len(), b.rebuild_consumers().len());
        let after = opens(&outbound(b));
        (opened, subscribed, before, rebuilt, after)
    });
    let (opened, subscribed, before, rebuilt, after) = observed;
    assert!(opened.is_none() && subscribed.is_none());
    assert!(
        before.is_empty(),
        "the adoption leaves the open to the owed rebuild"
    );
    assert_eq!(rebuilt, (1, 1));
    let producer_opens = after.iter().filter(|(p, _)| p.is_some()).count();
    let consumer_opens = after.iter().filter(|(_, c)| c.is_some()).count();
    assert_eq!(
        (producer_opens, consumer_opens),
        (1, 1),
        "each handle is opened once"
    );
}

/// A refused adoption — a duplicate id, or a destination whose driver exited — hands the
/// transfer back untouched, and restoring it on A puts back its reset-time snapshot and
/// re-arms the in-place re-attach.
#[test]
fn refused_adoption_restores_identically() {
    let observed = both(|a, b| {
        let producer = established_producer(a);
        let consumer = established_consumer(a);
        // A connection outside the client: it numbers its own handles, so it collides.
        let mut squatter = Connection::new(
            ConnectionConfig::default(),
            Arc::new(std::time::SystemTime::now),
        );
        assert_eq!(established_producer(&mut squatter), producer);
        assert_eq!(established_consumer(&mut squatter), consumer);
        handshake(b);
        b.fail_all_pending("driver exited");

        // An in-flight send snapshotted by a reconnect, whose rebuild open is then rejected.
        let _ = a
            .send(producer, outgoing(b"s"), 0, Instant::now())
            .expect("send");
        let _ = a.poll_transmit();
        a.mark_disconnected();
        a.reset();
        handshake(a);
        let failed = RequestId(a.peek_next_request_id_for_test());
        let _ = a.rebuild_producers();
        let resubscribed = RequestId(a.peek_next_request_id_for_test());
        let _ = a.rebuild_consumers();
        let _ = a.poll_transmit();
        reject(a, failed);
        subscribe_success(a, resubscribed);
        let transfer = a
            .take_producer_for_rehome(producer, failed)
            .expect("eligible");
        let transfer = squatter
            .adopt_producer(transfer, Instant::now())
            .expect_err("duplicate id");
        let transfer = b
            .adopt_producer(transfer, Instant::now())
            .expect_err("driver exited");
        a.restore_producer(transfer);
        let snapshot_restored = a.in_flight_publish_snapshot_len(producer) == 1;
        let producer_retry = a.retry_producer_open_if_current(producer, failed).is_some();
        let mut frames = opens(&outbound(a));

        let failed = failed_consumer(a, consumer);
        let transfer = a
            .take_consumer_for_rehome(consumer, failed)
            .expect("eligible");
        let transfer = squatter.adopt_consumer(transfer).expect_err("duplicate id");
        let transfer = b.adopt_consumer(transfer).expect_err("driver exited");
        a.restore_consumer(transfer);
        let consumer_retry = a
            .retry_consumer_subscribe_if_current(consumer, failed)
            .is_some();
        frames.extend(opens(&outbound(a)));
        (snapshot_restored, producer_retry, consumer_retry, frames)
    });
    let (snapshot_restored, producer_retry, consumer_retry, frames) = observed;
    assert!(snapshot_restored, "the restore puts the snapshot back");
    assert!(producer_retry && consumer_retry);
    assert!(frames.contains(&(Some(0), None)));
    assert!(frames.contains(&(None, Some(0))));
}

/// The broker accepts a seek and then rejects the seek's re-subscribe while the bundle moves:
/// returns the seek waiter's failed request id the driver's retry leg carries.
fn failed_post_seek_consumer(conn: &mut Connection, handle: ConsumerHandle) -> RequestId {
    let seek = conn.seek(handle, SeekTarget::PublishTime(0));
    subscribe_success(conn, seek);
    assert!(matches!(
        conn.take_outcome(PendingOpKey::Request(seek)),
        Some(OpOutcome::Success { .. })
    ));
    let waiter = conn
        .resubscribe_consumer_after_seek(handle)
        .expect("post-seek re-subscribe");
    let _ = conn.poll_transmit();
    reject(conn, waiter);
    waiter
}

/// A consumer re-homed while its seek still awaits the post-seek re-subscribe's
/// acknowledgement: the take hands that request to the flow-owned path, so the new owner's
/// `Success` grants the initial flow and leaves no waiter event; a refused transfer gives the
/// waiter back, so the in-place re-subscribe stays the seek's.
#[test]
fn post_seek_subscribe_waiter_hands_off_identically() {
    let observed = both(|a, b| {
        let moved = established_consumer(a);
        let refused = established_consumer(a);
        handshake(b);

        let waiter = failed_post_seek_consumer(a, moved);
        let transfer = a
            .take_consumer_for_rehome(moved, waiter)
            .expect("the waiter's request is current");
        let abandoned_on_a = a.abandon_consumer_subscribe_waiter(moved, waiter, Instant::now());
        let (subscribed, _) = b.adopt_consumer(transfer).expect("adopted");
        let subscribed = subscribed.expect("re-subscribed at once");
        let _ = b.poll_transmit();
        subscribe_success(b, subscribed);
        let flows_on_b: Vec<u64> = outbound(b)
            .iter()
            .filter_map(|cmd| cmd.flow.as_ref().map(|flow| flow.consumer_id))
            .collect();
        let waiter_on_b = b.consume_consumer_subscribe_waiter_completion(moved, waiter);
        let events_on_b = events(b);

        let waiter = failed_post_seek_consumer(a, refused);
        let transfer = a
            .take_consumer_for_rehome(refused, waiter)
            .expect("eligible");
        b.fail_all_pending("driver exited");
        let transfer = b.adopt_consumer(transfer).expect_err("driver exited");
        a.restore_consumer(transfer);
        let retried = a
            .retry_consumer_subscribe_if_current(refused, waiter)
            .expect("in place");
        let _ = a.poll_transmit();
        subscribe_success(a, retried);
        let flows_on_a = outbound(a).iter().filter(|cmd| cmd.flow.is_some()).count();
        let waiter_on_a = a.consume_consumer_subscribe_waiter_completion(refused, waiter);
        (
            abandoned_on_a,
            flows_on_b,
            waiter_on_b,
            events_on_b,
            flows_on_a,
            waiter_on_a,
            moved.0,
        )
    });
    let (abandoned_on_a, flows_on_b, waiter_on_b, events_on_b, flows_on_a, waiter_on_a, moved) =
        observed;
    assert!(
        !abandoned_on_a,
        "the old connection holds no waiter to abandon"
    );
    assert_eq!(
        flows_on_b,
        vec![moved],
        "the new owner grants the initial flow"
    );
    assert!(!waiter_on_b);
    assert!(
        !events_on_b
            .iter()
            .any(|event| event.starts_with("SubscribeAcked")),
        "no waiter event: {events_on_b:?}"
    );
    assert_eq!(flows_on_a, 0, "restored: the seek grants the flow itself");
    assert!(
        waiter_on_a,
        "restored: the seek's waiter sees its acknowledgement"
    );
}

/// Superseded, closed and provisional handles stay where they are.
/// A destination no rebuild would ever open the handle on — one still on its first
/// handshake, or one the user closed — refuses the transfer, so it goes back to A instead of
/// being stranded on B.
#[test]
fn unopenable_destination_refuses_identically() {
    let observed = both(|a, b| {
        let producer = established_producer(a);
        let consumer = established_consumer(a);
        let mut refusals = Vec::new();

        let failed = failed_producer(a, producer);
        let transfer = a
            .take_producer_for_rehome(producer, failed)
            .expect("eligible");
        let transfer = b
            .adopt_producer(transfer, Instant::now())
            .expect_err("never handshaked");
        b.begin_handshake().expect("handshake");
        let transfer = b
            .adopt_producer(transfer, Instant::now())
            .expect_err("first handshake in flight");
        refusals.push(b.producer(producer).is_none());
        a.restore_producer(transfer);
        refusals.push(a.retry_producer_open_if_current(producer, failed).is_some());
        let mut frames = opens(&outbound(a));

        let failed = failed_consumer(a, consumer);
        let transfer = a
            .take_consumer_for_rehome(consumer, failed)
            .expect("eligible");
        let transfer = b
            .adopt_consumer(transfer)
            .expect_err("first handshake in flight");
        b.close();
        let transfer = b.adopt_consumer(transfer).expect_err("user closed");
        refusals.push(b.consumer(consumer).is_none());
        a.restore_consumer(transfer);
        refusals.push(
            a.retry_consumer_subscribe_if_current(consumer, failed)
                .is_some(),
        );
        frames.extend(opens(&outbound(a)));
        (refusals, frames, outbound(b).len())
    });
    let (refusals, frames, _) = observed;
    assert_eq!(refusals, vec![true; 4]);
    assert!(frames.contains(&(Some(0), None)));
    assert!(frames.contains(&(None, Some(0))));
}

#[test]
fn ineligible_handles_stay_put_identically() {
    let observed = both(|a, _| {
        let producer = established_producer(a);
        let failed = failed_producer(a, producer);
        let newer = a
            .retry_producer_open_if_current(producer, failed)
            .expect("re-issue");
        let superseded = a.take_producer_for_rehome(producer, failed).is_none();
        let _ = a.close_producer(producer);
        let closed = a.take_producer_for_rehome(producer, newer).is_none();
        let rid = RequestId(a.peek_next_request_id_for_test());
        let provisional = a.create_producer(CreateProducerRequest::default());
        let provisional = a.take_producer_for_rehome(provisional, rid).is_none();
        let rid = RequestId(a.peek_next_request_id_for_test());
        let consumer = a.subscribe(SubscribeRequest::default());
        let provisional_consumer = a.take_consumer_for_rehome(consumer, rid).is_none();
        (superseded, closed, provisional, provisional_consumer)
    });
    assert_eq!(observed, (true, true, true, true));
}

/// The broker-identity rule both engines' routing shares (`same_host_port` is the
/// bootstrap-equality test of their `resolve_direct_broker`).
#[test]
fn broker_identity_rule_is_shared() {
    let observed = both(|_, _| {
        let bootstrap = ("broker-a", 6650);
        let landed = BrokerIdentity::Direct {
            host: "broker-b".to_owned(),
            port: 6650,
        };
        (
            target_identity(RouteTarget::Direct(None), bootstrap, Some(&landed), false),
            target_identity(RouteTarget::Direct(None), bootstrap, Some(&landed), true),
            target_identity(
                RouteTarget::Direct(Some(("broker-a", 6650))),
                bootstrap,
                None,
                true,
            ),
            target_identity(
                RouteTarget::Direct(Some(("broker-b", 6651))),
                bootstrap,
                None,
                true,
            ),
            target_identity(
                RouteTarget::Proxy("pulsar://broker-b:6650"),
                bootstrap,
                None,
                true,
            ),
            same_host_port("broker-a", 6650, bootstrap),
            same_host_port("broker-a", 6651, bootstrap),
        )
    });
    assert_eq!(
        observed,
        (
            Some(BrokerIdentity::Bootstrap),
            Some(BrokerIdentity::Direct {
                host: "broker-b".to_owned(),
                port: 6650,
            }),
            Some(BrokerIdentity::Bootstrap),
            Some(BrokerIdentity::Direct {
                host: "broker-b".to_owned(),
                port: 6651,
            }),
            Some(BrokerIdentity::Proxy {
                broker_url: "pulsar://broker-b:6650".to_owned(),
            }),
            true,
            false,
        )
    );
}
