// SPDX-License-Identifier: Apache-2.0

//! ADR-0024 layer (d) for issue #935 (ADR-0157): tokio ↔ moonpool parity for the established
//! re-attach policy.
//!
//! An ESTABLISHED producer or consumer is no longer bounded by
//! `OperationRetryConfig::max_retries`: every failure goes through the single proto policy
//! point `Connection::note_established_failure`, which retries everything except the Java
//! terminal set (`TopicNotFound`, and for a producer `TopicTerminatedError` /
//! `ProducerFenced`) and the opt-in `established_reattach_limit`. Scalable segment children
//! keep the bounded ADR-0080 policy.
//!
//! Both engines drive the same `magnetar_proto::Connection` behind their own
//! `ConnectionShared`, so each scenario runs once per engine and the observations must be
//! identical. Running it here also gives the pure proto helpers their Moonpool-domain coverage
//! (ADR-0121).

#![allow(clippy::too_many_lines)]

use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use magnetar_proto::producer::OutgoingMessage;
use magnetar_proto::{
    Connection, ConnectionConfig, ConnectionEvent, ConsumerHandle, CreateProducerRequest,
    DriverRetry, HandleState, MemoryReservation, OperationKind, OperationRetryConfig,
    ProducerError, ProducerHandle, ReattachDecision, ReattachFailureSource, ReattachTarget,
    RequestId, SubscribeRequest, TerminalFailure, TerminalFailureKind, decode_one, encode_command,
    established_reattach_is_terminal, is_segment_topic, pb,
};

const MAX: u32 = magnetar_proto::MAX_TRANSIENT_OPEN_RETRIES;

/// Run `scenario` once on each engine's `ConnectionShared` and require identical results.
fn both<T: PartialEq + std::fmt::Debug>(scenario: impl Fn(&mut Connection) -> T) -> T {
    let tokio = {
        let shared = magnetar_runtime_tokio::ConnectionShared::new(ConnectionConfig::default());
        let mut conn = shared.inner.lock();
        scenario(&mut conn)
    };
    let moonpool = {
        let shared = magnetar_runtime_moonpool::ConnectionShared::new(ConnectionConfig::default());
        let mut conn = shared.inner.lock();
        scenario(&mut conn)
    };
    assert_eq!(tokio, moonpool, "tokio and moonpool diverged");
    tokio
}

fn feed(conn: &mut Connection, cmd: &pb::BaseCommand) {
    let mut buf = BytesMut::new();
    encode_command(&mut buf, cmd).expect("encode");
    conn.handle_bytes(Instant::now(), &buf)
        .expect("handle frame");
}

fn handshake(conn: &mut Connection) {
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

fn producer_success(conn: &mut Connection, request_id: u64) {
    feed(
        conn,
        &pb::BaseCommand {
            r#type: pb::base_command::Type::ProducerSuccess as i32,
            producer_success: Some(pb::CommandProducerSuccess {
                request_id,
                producer_name: "p-935".to_owned(),
                last_sequence_id: Some(-1),
                schema_version: None,
                topic_epoch: None,
                producer_ready: Some(true),
            }),
            ..Default::default()
        },
    );
    while conn.poll_event().is_some() {}
}

fn subscribe_success(conn: &mut Connection, request_id: u64) {
    feed(
        conn,
        &pb::BaseCommand {
            r#type: pb::base_command::Type::Success as i32,
            success: Some(pb::CommandSuccess {
                request_id,
                schema: None,
            }),
            ..Default::default()
        },
    );
}

fn reject(conn: &mut Connection, request_id: RequestId, code: pb::ServerError) {
    feed(
        conn,
        &pb::BaseCommand {
            r#type: pb::base_command::Type::Error as i32,
            error: Some(pb::CommandError {
                request_id: request_id.0,
                error: code as i32,
                message: format!("{code:?}"),
            }),
            ..Default::default()
        },
    );
}

fn established_producer(
    conn: &mut Connection,
    topic: &str,
    retry: OperationRetryConfig,
) -> ProducerHandle {
    conn.set_operation_retry_config(retry);
    handshake(conn);
    let rid = conn.peek_next_request_id_for_test();
    let handle = conn.create_producer(CreateProducerRequest {
        topic: topic.to_owned(),
        ..Default::default()
    });
    let _ = conn.poll_transmit();
    producer_success(conn, rid);
    handle
}

fn established_consumer(conn: &mut Connection, topic: &str) -> ConsumerHandle {
    handshake(conn);
    let rid = conn.peek_next_request_id_for_test();
    let handle = conn.subscribe(SubscribeRequest {
        topic: topic.to_owned(),
        subscription: "s-935".to_owned(),
        sub_type: pb::command_subscribe::SubType::Exclusive,
        ..Default::default()
    });
    subscribe_success(conn, rid);
    let _ = conn.poll_transmit();
    while conn.poll_event().is_some() {}
    handle
}

fn close_producer(conn: &mut Connection, handle: ProducerHandle, url: Option<&str>) -> RequestId {
    let rid = RequestId(conn.peek_next_request_id_for_test());
    feed(
        conn,
        &pb::BaseCommand {
            r#type: pb::base_command::Type::CloseProducer as i32,
            close_producer: Some(pb::CommandCloseProducer {
                producer_id: handle.0,
                request_id: 0,
                assigned_broker_service_url: url.map(str::to_owned),
                assigned_broker_service_url_tls: None,
            }),
            ..Default::default()
        },
    );
    let _ = conn.poll_transmit();
    while conn.poll_event().is_some() {}
    rid
}

fn close_consumer(conn: &mut Connection, handle: ConsumerHandle, url: Option<&str>) -> RequestId {
    let rid = RequestId(conn.peek_next_request_id_for_test());
    feed(
        conn,
        &pb::BaseCommand {
            r#type: pb::base_command::Type::CloseConsumer as i32,
            close_consumer: Some(pb::CommandCloseConsumer {
                consumer_id: handle.0,
                request_id: 0,
                assigned_broker_service_url: url.map(str::to_owned),
                assigned_broker_service_url_tls: None,
            }),
            ..Default::default()
        },
    );
    rid
}

/// `(attempts, log_escalate)` of the retry the last rejection armed, or `None`.
fn armed(conn: &mut Connection) -> Option<(u32, bool)> {
    match conn.poll_driver_retry() {
        Some(
            DriverRetry::Producer {
                attempts,
                log_escalate,
                ..
            }
            | DriverRetry::Consumer {
                attempts,
                log_escalate,
                ..
            },
        ) => Some((attempts, log_escalate)),
        _ => None,
    }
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

fn fast() -> OperationRetryConfig {
    OperationRetryConfig {
        initial_backoff: Duration::from_millis(5),
        max_backoff: Duration::from_millis(20),
        max_retries: Some(2),
    }
}

/// Three times the default budget of `ServiceNotReady` rejections on an established
/// producer: identical attempts, escalation flags and leg delays on both engines, and never a
/// terminal disposition.
#[test]
fn established_producer_reattaches_past_max_retries_identically() {
    let observed = both(|conn| {
        let handle = established_producer(
            conn,
            "persistent://public/default/unbounded-935",
            OperationRetryConfig::default(),
        );
        let mut rid = close_producer(conn, handle, None);
        let mut trail = Vec::new();
        for _ in 0..(3 * MAX) {
            reject(conn, rid, pb::ServerError::ServiceNotReady);
            let delay = conn.reattach_delay(ReattachTarget::Producer(handle));
            trail.push((armed(conn), delay));
            rid = conn
                .retry_producer_open_if_current(handle, rid)
                .expect("re-issue");
            let _ = conn.poll_transmit();
        }
        let terminal = std::iter::from_fn(|| conn.poll_event())
            .any(|ev| matches!(ev, ConnectionEvent::ProducerOpenFailed { .. }));
        let state_before = conn.producer(handle).map(|slot| slot.handle_state());
        producer_success(conn, rid.0);
        let state_after = conn.producer(handle).map(|slot| slot.handle_state());
        (trail, terminal, state_before, state_after)
    });
    let (trail, terminal, state_before, state_after) = observed;
    assert_eq!(trail.len(), 3 * MAX as usize);
    for (index, (retry, delay)) in trail.iter().enumerate() {
        let attempt = index as u32 + 1;
        assert_eq!(retry.map(|r| r.0), Some(attempt));
        assert!(*delay <= OperationRetryConfig::default().max_backoff);
    }
    assert!(
        !terminal,
        "no terminal disposition for an established producer"
    );
    assert!(matches!(
        state_before,
        Some(HandleState::Reattaching { attempts, .. }) if attempts == 3 * MAX
    ));
    assert_eq!(state_after, Some(HandleState::Ready));
}

/// The consumer twin, including its `handle_state` transitions.
#[test]
fn established_consumer_resubscribes_past_max_retries_identically() {
    let observed = both(|conn| {
        let handle = established_consumer(conn, "persistent://public/default/unbounded-935-c");
        let ready = conn.consumer(handle).map(|slot| slot.handle_state());
        let mut rid = close_consumer(conn, handle, None);
        let _ = conn.poll_transmit();
        let mut trail = Vec::new();
        for _ in 0..(3 * MAX) {
            reject(conn, rid, pb::ServerError::ServiceNotReady);
            let delay = conn.reattach_delay(ReattachTarget::Consumer(handle));
            trail.push((armed(conn), delay, conn.consumer_handle_is_terminal(handle)));
            rid = conn
                .retry_consumer_subscribe_if_current(handle, rid)
                .expect("re-issue");
            let _ = conn.poll_transmit();
        }
        let reattaching = conn.consumer(handle).map(|slot| slot.handle_state());
        subscribe_success(conn, rid.0);
        let recovered = conn.consumer(handle).map(|slot| slot.handle_state());
        (ready, trail, reattaching, recovered)
    });
    let (ready, trail, reattaching, recovered) = observed;
    assert_eq!(ready, Some(HandleState::Ready));
    assert!(
        trail
            .iter()
            .all(|(retry, _, terminal)| retry.is_some() && !terminal)
    );
    assert!(matches!(
        reattaching,
        Some(HandleState::Reattaching { attempts, last_error: Some((6, _)) }) if attempts == 3 * MAX
    ));
    assert_eq!(recovered, Some(HandleState::Ready));
}

/// The opt-in limit and the Java terminal set yield the same typed failure on both engines.
#[test]
fn limit_and_java_terminal_set_terminalize_identically() {
    let limited = both(|conn| {
        let handle = established_producer(
            conn,
            "persistent://public/default/limit-935",
            OperationRetryConfig::default(),
        );
        conn.set_established_reattach_limit(Some(2));
        let slot = conn.producer(handle).expect("slot").clone();
        let mut rid = close_producer(conn, handle, None);
        let mut retried = 0;
        loop {
            reject(conn, rid, pb::ServerError::ServiceNotReady);
            if armed(conn).is_none() {
                break;
            }
            retried += 1;
            rid = conn
                .retry_producer_open_if_current(handle, rid)
                .expect("re-issue");
        }
        (
            conn.established_reattach_limit(),
            retried,
            slot.terminal_failure(),
            slot.handle_state(),
        )
    });
    let failure = limited.2.clone().expect("typed failure");
    assert_eq!(limited.0, Some(2));
    assert_eq!(limited.1, 2);
    assert_eq!(failure.kind, TerminalFailureKind::ReattachLimitExceeded);
    assert_eq!(failure.code, pb::ServerError::ServiceNotReady as i32);
    assert_eq!(limited.3, HandleState::Terminated(failure));

    let table = both(|conn| {
        handshake(conn);
        let mut rows = Vec::new();
        for code in [
            pb::ServerError::TopicNotFound,
            pb::ServerError::TopicTerminatedError,
            pb::ServerError::ProducerFenced,
            pb::ServerError::AuthorizationError,
            pb::ServerError::IncompatibleSchema,
        ] {
            let rid = conn.peek_next_request_id_for_test();
            let handle = conn.create_producer(CreateProducerRequest {
                topic: format!("persistent://public/default/table-935-{code:?}"),
                ..Default::default()
            });
            producer_success(conn, rid);
            let slot = conn.producer(handle).expect("slot").clone();
            let rid = close_producer(conn, handle, None);
            reject(conn, rid, code);
            let retried = armed(conn).is_some();
            rows.push((code, retried, slot.terminal_failure().map(|f| f.kind)));
        }
        for code in [
            pb::ServerError::TopicNotFound,
            pb::ServerError::TopicTerminatedError,
        ] {
            let rid = conn.peek_next_request_id_for_test();
            let handle = conn.subscribe(SubscribeRequest {
                topic: format!("persistent://public/default/table-935-c-{code:?}"),
                subscription: "s".to_owned(),
                ..Default::default()
            });
            subscribe_success(conn, rid);
            let _ = conn.poll_transmit();
            let rid = close_consumer(conn, handle, None);
            reject(conn, rid, code);
            let retried = armed(conn).is_some();
            let terminated = conn
                .consumer(handle)
                .is_some_and(|slot| matches!(slot.handle_state(), HandleState::Terminated(_)));
            assert_eq!(terminated, !retried);
            rows.push((
                code,
                retried,
                conn.consumer_terminal_failure(handle).map(|f| f.kind),
            ));
        }
        rows
    });
    assert_eq!(
        table,
        vec![
            (
                pb::ServerError::TopicNotFound,
                false,
                Some(TerminalFailureKind::TopicNotFound)
            ),
            (
                pb::ServerError::TopicTerminatedError,
                false,
                Some(TerminalFailureKind::TopicTerminated)
            ),
            (
                pb::ServerError::ProducerFenced,
                false,
                Some(TerminalFailureKind::ProducerFenced)
            ),
            (pb::ServerError::AuthorizationError, true, None),
            (pb::ServerError::IncompatibleSchema, true, None),
            (
                pb::ServerError::TopicNotFound,
                false,
                Some(TerminalFailureKind::TopicNotFound)
            ),
            (pb::ServerError::TopicTerminatedError, true, None),
        ]
    );
}

/// `segment://` children keep the bounded ADR-0080 policy and its unseeded schedule.
#[test]
fn segment_children_stay_bounded_identically() {
    let observed = both(|conn| {
        let handle = established_producer(conn, "segment://public/default/s-935/0000", fast());
        let slot = conn.producer(handle).expect("slot").clone();
        let mut rid = close_producer(conn, handle, None);
        let mut delays = Vec::new();
        loop {
            reject(conn, rid, pb::ServerError::ServiceNotReady);
            if armed(conn).is_none() {
                break;
            }
            delays.push(conn.reattach_delay(ReattachTarget::Producer(handle)));
            rid = conn
                .retry_producer_open_if_current(handle, rid)
                .expect("re-issue");
        }
        let exhausted = slot.terminal_failure().map(|f| f.kind);

        let rid = conn.peek_next_request_id_for_test();
        let second = conn.create_producer(CreateProducerRequest {
            topic: "segment://public/default/s-935/0001".to_owned(),
            ..Default::default()
        });
        producer_success(conn, rid);
        let slot = conn.producer(second).expect("slot").clone();
        let rid = close_producer(conn, second, None);
        reject(conn, rid, pb::ServerError::AuthorizationError);
        let rejected = slot.terminal_failure().map(|f| f.kind);

        // A segment consumer's leg keeps the unseeded schedule too.
        let rid = conn.peek_next_request_id_for_test();
        let consumer = conn.subscribe(SubscribeRequest {
            topic: "segment://public/default/s-935/0002".to_owned(),
            subscription: "s".to_owned(),
            ..Default::default()
        });
        subscribe_success(conn, rid);
        let _ = conn.poll_transmit();
        let rid = close_consumer(conn, consumer, None);
        reject(conn, rid, pb::ServerError::ServiceNotReady);
        let consumer_delay = conn.reattach_delay(ReattachTarget::Consumer(consumer));
        (delays, exhausted, rejected, consumer_delay)
    });
    assert_eq!(
        observed.0,
        vec![fast().delay_after_failure(1), fast().delay_after_failure(2)]
    );
    assert_eq!(observed.1, Some(TerminalFailureKind::ReattachLimitExceeded));
    assert_eq!(observed.2, Some(TerminalFailureKind::Rejected));
    assert_eq!(observed.3, fast().delay_after_failure(1));
}

/// `CommandCloseConsumer` with an assigned URL re-subscribes an established consumer in
/// place and makes the next leg immediate; a provisional consumer still gets the event.
#[test]
fn close_consumer_with_assigned_url_resubscribes_identically() {
    let observed = both(|conn| {
        let handle = established_consumer(conn, "persistent://public/default/url-935");
        let rid = close_consumer(conn, handle, Some("pulsar://other:6650"));
        let mut out = conn.poll_transmit();
        let mut resubscribed = false;
        while !out.is_empty() {
            let frame = decode_one(&mut out).expect("decode");
            resubscribed |= frame.command.r#type == pb::base_command::Type::Subscribe as i32;
        }
        let event = std::iter::from_fn(|| conn.poll_event())
            .any(|ev| matches!(ev, ConnectionEvent::ConsumerClosedByBroker { .. }));
        reject(conn, rid, pb::ServerError::ServiceNotReady);
        let immediate = conn.reattach_delay(ReattachTarget::Consumer(handle));
        let next = conn.reattach_delay(ReattachTarget::Consumer(handle));

        let provisional = conn.subscribe(SubscribeRequest {
            topic: "persistent://public/default/url-935-provisional".to_owned(),
            subscription: "s".to_owned(),
            ..Default::default()
        });
        let _ = conn.poll_transmit();
        let _ = close_consumer(conn, provisional, Some("pulsar://other:6650"));
        let provisional_event = std::iter::from_fn(|| conn.poll_event()).any(|ev| {
            matches!(ev, ConnectionEvent::ConsumerClosedByBroker { handle: h, .. } if h == provisional)
        });
        (
            resubscribed,
            event,
            immediate,
            next > Duration::ZERO,
            provisional_event,
        )
    });
    assert_eq!(observed, (true, false, Duration::ZERO, true, true));
}

/// An assigned-URL producer close makes the first leg after a rejected in-place re-attach
/// immediate, once.
#[test]
fn close_producer_with_assigned_url_makes_first_leg_immediate_identically() {
    let observed = both(|conn| {
        let handle = established_producer(
            conn,
            "persistent://public/default/url-935-p",
            OperationRetryConfig::default(),
        );
        let rid = close_producer(conn, handle, Some("pulsar://other:6650"));
        reject(conn, rid, pb::ServerError::ServiceNotReady);
        let target = ReattachTarget::Producer(handle);
        (conn.reattach_delay(target), conn.reattach_delay(target))
    });
    assert_eq!(observed.0, Duration::ZERO, "the first leg is immediate");
    assert!(observed.1 > Duration::ZERO, "the flag is one-shot");
    assert!(observed.1 <= OperationRetryConfig::default().max_backoff);
}

/// Retry-leg lookup failures go through the same policy point: a transient one retries
/// without arming a second leg and carries the same WARN escalation as an open failure,
/// `TopicNotFound` terminalizes.
#[test]
fn leg_lookup_failures_feed_the_policy_point_identically() {
    let observed = both(|conn| {
        let handle = established_producer(
            conn,
            "persistent://public/default/lookup-935",
            OperationRetryConfig::default(),
        );
        let slot = conn.producer(handle).expect("slot").clone();
        let rid = close_producer(conn, handle, None);
        reject(conn, rid, pb::ServerError::ServiceNotReady);
        let _ = armed(conn);
        let target = ReattachTarget::Producer(handle);
        let transient = conn.note_established_failure(
            target,
            rid,
            pb::ServerError::ServiceNotReady as i32,
            "lookup busy",
            ReattachFailureSource::Lookup,
        );
        let quiet = conn.note_established_failure(
            target,
            rid,
            pb::ServerError::ServiceNotReady as i32,
            "lookup busy",
            ReattachFailureSource::Lookup,
        );
        let armed_again = armed(conn);
        let gone = conn.note_established_failure(
            target,
            rid,
            pb::ServerError::TopicNotFound as i32,
            "lookup: topic deleted",
            ReattachFailureSource::Lookup,
        );
        ((transient, quiet), armed_again, gone, slot.handle_state())
    });
    // The open rejection was failure 1; the lookups are failures 2 (a power of two, so a WARN)
    // and 3 (the same code again, so a DEBUG).
    assert_eq!(
        observed.0,
        (
            ReattachDecision::Retry {
                attempts: 2,
                log_escalate: true
            },
            ReattachDecision::Retry {
                attempts: 3,
                log_escalate: false
            }
        )
    );
    assert_eq!(observed.1, None);
    let failure = TerminalFailure::new(
        TerminalFailureKind::TopicNotFound,
        pb::ServerError::TopicNotFound as i32,
        "lookup: topic deleted",
    );
    assert_eq!(observed.2, ReattachDecision::Terminal(failure.clone()));
    assert_eq!(observed.3, HandleState::Terminated(failure));
}

/// The typed producer slot API: oversized and closed sends keep their cause, while the untyped
/// one still folds every rejection into its single `InvariantViolation`.
#[test]
fn typed_slot_send_errors_and_states_identically() {
    let observed = both(|conn| {
        let handle = established_producer(
            conn,
            "persistent://public/default/typed-slot-935",
            OperationRetryConfig::default(),
        );
        let slot = conn.producer(handle).expect("slot").clone();
        slot.state.lock().max_message_size = 4;
        let too_large = slot
            .try_queue_send_reserved(
                outgoing(b"oversized"),
                MemoryReservation::default(),
                0,
                Instant::now(),
            )
            .map_err(|err| matches!(err, ProducerError::MessageTooLarge { .. }));
        let _ = conn.close_producer(handle);
        let closed = slot
            .try_queue_send_reserved(
                outgoing(b"x"),
                MemoryReservation::default(),
                0,
                Instant::now(),
            )
            .map_err(|err| matches!(err, ProducerError::Closed));
        // The untyped slot API keeps its pre-#935 contract: any rejection is the one
        // `InvariantViolation`, whatever its typed cause.
        let untyped = slot
            .queue_send_reserved(
                outgoing(b"y"),
                MemoryReservation::default(),
                0,
                Instant::now(),
            )
            .map_err(|err| {
                matches!(
                    err,
                    magnetar_proto::ProtocolError::InvariantViolation("producer rejected send")
                )
            });
        let consumer =
            established_consumer_on(conn, "persistent://public/default/typed-slot-935-c");
        let slot_c = conn.consumer(consumer).expect("slot").clone();
        let _ = conn.close_consumer(consumer, Instant::now());
        (
            too_large,
            closed,
            untyped,
            slot.handle_state(),
            slot_c.handle_state(),
            slot_c.terminal_failure(),
        )
    });
    assert_eq!(observed.0, Err(true));
    assert_eq!(observed.1, Err(true));
    assert_eq!(observed.2, Err(true));
    assert_eq!(observed.3, HandleState::Closed);
    assert_eq!(observed.4, HandleState::Closed);
    assert_eq!(observed.5, None);
}

/// `established_consumer` on an already-handshaken connection.
fn established_consumer_on(conn: &mut Connection, topic: &str) -> ConsumerHandle {
    let rid = conn.peek_next_request_id_for_test();
    let handle = conn.subscribe(SubscribeRequest {
        topic: topic.to_owned(),
        subscription: "s".to_owned(),
        ..Default::default()
    });
    subscribe_success(conn, rid);
    let _ = conn.poll_transmit();
    handle
}

/// The pure policy helpers the engines share, executed in the Moonpool coverage domain.
#[test]
fn pure_policy_helpers_are_engine_independent() {
    let config = OperationRetryConfig::default();
    assert_eq!(
        config.delay_after_failure(u32::MAX),
        config.delay_after_failure(64)
    );
    assert!(config.delay_for_reattach(u32::MAX, 7) <= config.max_backoff);
    assert_ne!(
        config.delay_for_reattach(3, 1),
        config.delay_for_reattach(3, 2)
    );
    assert!(established_reattach_is_terminal(
        OperationKind::ProducerOpen,
        pb::ServerError::ProducerFenced as i32
    ));
    assert!(!established_reattach_is_terminal(
        OperationKind::Subscribe,
        9_999
    ));
    assert!(is_segment_topic("segment://t/n/x/0"));
    for (operation, code, kind) in [
        (
            OperationKind::Lookup,
            pb::ServerError::TopicNotFound as i32,
            TerminalFailureKind::TopicNotFound,
        ),
        (
            OperationKind::ProducerOpen,
            pb::ServerError::TopicTerminatedError as i32,
            TerminalFailureKind::TopicTerminated,
        ),
        (
            OperationKind::ProducerOpen,
            pb::ServerError::ProducerFenced as i32,
            TerminalFailureKind::ProducerFenced,
        ),
        (
            OperationKind::Subscribe,
            pb::ServerError::ProducerFenced as i32,
            TerminalFailureKind::Rejected,
        ),
        (OperationKind::Subscribe, -42, TerminalFailureKind::Rejected),
    ] {
        assert_eq!(TerminalFailureKind::from_code(operation, code), kind);
    }
    let failure = TerminalFailure::new(TerminalFailureKind::TopicTerminated, 15, "terminated");
    assert!(failure.is_topic_terminated());
    assert!(!failure.is_fenced());
    assert!(!failure.is_topic_not_found());
    assert_eq!(failure.to_string(), "TopicTerminated (code 15): terminated");
}

/// The pre-#935 terminal entry points keep their signatures and now record the typed
/// failure too, classified from the broker code.
#[test]
fn legacy_terminal_helpers_record_typed_failures_identically() {
    let observed = both(|conn| {
        handshake(conn);
        let mut kinds = Vec::new();
        for (index, code) in [None, Some(pb::ServerError::TopicNotFound)]
            .into_iter()
            .enumerate()
        {
            let rid = conn.peek_next_request_id_for_test();
            let producer = conn.create_producer(CreateProducerRequest {
                topic: format!("persistent://public/default/legacy-935-{index}"),
                ..Default::default()
            });
            producer_success(conn, rid);
            let slot = conn.producer(producer).expect("slot").clone();
            match code {
                None => conn.fail_producer_open(producer, "legacy reason"),
                Some(code) => {
                    conn.fail_producer_open_with_broker_error(producer, code as i32, "gone");
                }
            }
            kinds.push(slot.terminal_failure().map(|f| (f.kind, f.code)));
            let consumer = established_consumer_on(
                conn,
                &format!("persistent://public/default/legacy-935-c{index}"),
            );
            match code {
                None => conn.fail_consumer_subscribe(consumer, "legacy reason"),
                Some(code) => {
                    conn.fail_consumer_subscribe_with_broker_error(consumer, code as i32, "gone");
                }
            }
            kinds.push(
                conn.consumer_terminal_failure(consumer)
                    .map(|f| (f.kind, f.code)),
            );
        }
        kinds
    });
    let metadata = pb::ServerError::MetadataError as i32;
    let not_found = pb::ServerError::TopicNotFound as i32;
    assert_eq!(
        observed,
        vec![
            Some((TerminalFailureKind::Rejected, metadata)),
            Some((TerminalFailureKind::Rejected, metadata)),
            Some((TerminalFailureKind::TopicNotFound, not_found)),
            Some((TerminalFailureKind::TopicNotFound, not_found)),
        ]
    );
}
