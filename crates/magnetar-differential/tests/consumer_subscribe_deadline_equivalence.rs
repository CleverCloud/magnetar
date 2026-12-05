// SPDX-License-Identifier: Apache-2.0

//! ADR-0024 layer (d): tokio ↔ moonpool parity for the `operation_timeout` deadline on a
//! pending re-attach `CommandSubscribe` of an ESTABLISHED consumer (issue #936, ADR-0158).
//!
//! [ADR-0157](../../../specs/adr/0157-reattach-established-handles-until-closed-and-rehome-on-ownership-move.md)
//! re-subscribes an established consumer in place on a `CommandCloseConsumer`, and recorded
//! as a residual that a `CommandSubscribe` the broker never answers had no deadline.
//! `Connection::handle_timeout` swept `Ack`, `ProducerOpen` and `ConsumerSeek` alone, so the
//! consumer stayed parked at `flow_on_subscribe_ack` for the life of the connection: no flow
//! was ever granted, `receive()` waited with no error, and every later broker close was
//! refused an in-place re-subscribe.
//!
//! The deadline runs from the first tick after the request was emitted, not from the last
//! frame the connection decoded: a retry leg re-issues the subscribe only after its back-off,
//! so a baseline taken from the connection's last activity could already be past when the
//! request went out. The emit leaves the request unstamped, `poll_timeout` asks for one
//! immediate wake, and the first `handle_timeout` stamps it.
//!
//! The fix adds a deadline to `poll_timeout` and a disposition to `handle_timeout`, both of
//! which change what a runtime observes (a `DriverRetry::Consumer` leg and its
//! `SubscribeFailedTransient` twin by default, a terminal `SubscribeFailed` once the opt-in
//! `established_reattach_limit` is exhausted), so per GUIDELINES §Cross-runtime test and
//! CLAUDE.md invariant 9 both engines must react identically: same armed deadline, same swept
//! request, same attempt accounting, same event, same recovery, and the same refusal of a
//! late reply to the expired request.
//!
//! Every scenario installs a sink subscriber (`log_every_event`) so the fields of the
//! `warn!` / `debug!` events the close arm and the expiry write are evaluated as they are in
//! a deployment that records them, which is also what attributes those lines to this
//! Moonpool-domain run (ADR-0121).

use std::time::{Duration, Instant};

use bytes::BytesMut;
use magnetar_proto::{
    Connection, ConnectionConfig, ConnectionEvent, ConsumerHandle, DriverRetry, HandleState,
    MessageId, PendingOpKey, RequestId, SeekTarget, SubscribeRequest, decode_one, encode_command,
    pb,
};

/// Receiver queue size, i.e. the initial flow window the broker's `Success` releases.
const QUEUE: usize = 8;

/// Shorter than the 30 s default keepalive interval, so a deadline `poll_timeout` surfaces at
/// `t0 + OPEN_TIMEOUT` can only have come from the pending-subscribe arm.
const OPEN_TIMEOUT: Duration = Duration::from_secs(5);

/// `(attempts, code, message)` of the ADR-0157 retry leg an expiry armed.
type Leg = (u32, i32, String);

/// What `poll_timeout` surfaced for the pending request, before and after its stamping tick.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Wakes {
    /// Before any tick the request is unstamped: `poll_timeout` was the immediate wake, the
    /// instant the connection last decoded a frame.
    immediate_before_stamp: bool,
    /// After the first tick it was exactly the stamp plus `operation_timeout`.
    deadline_after_stamp: bool,
}

/// The pending request's own lifecycle around its deadline. Grouped so no struct here carries
/// more than three bools.
#[derive(Debug, Clone, PartialEq, Eq)]
struct PendingSubscribeLifecycle {
    /// What `poll_timeout` surfaced while the request was in flight.
    wakes: Wakes,
    /// The re-subscribe request was still pending when its deadline came due.
    pending_before: bool,
    /// Still pending after the sweep? (Must be `false`, or `poll_timeout` would keep
    /// returning an elapsed instant and spin the driver loop.)
    pending_after: bool,
}

/// Whether a later broker close re-subscribes in place.
#[derive(Debug, Clone, PartialEq, Eq)]
struct CloseGate {
    /// A close while the expired generation still owns the flow gate re-emitted nothing: a
    /// second `CommandSubscribe` for the same id would leave one `Success` unmatched.
    refused_while_unanswered: bool,
    /// After the retry was answered a close re-subscribes in place again.
    accepted_after_recovery: bool,
}

/// What a reply that arrives for the EXPIRED request did.
#[derive(Debug, Clone, PartialEq, Eq)]
struct LateReply {
    /// Flow grants a late `Success` released (must be none: the retry owns the release).
    success_grants: Vec<u32>,
    /// A late `Error` armed another retry leg (must not).
    error_armed_a_leg: bool,
    /// `transient_subscribe_attempts` after both late replies.
    attempts_after: u32,
}

/// The recovery after a retryable expiry.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Recovery {
    /// The expired generation still owns the consumer's subscribe, so the armed leg may fire.
    leg_is_current: bool,
    /// Distance between the expired request id and the one the leg re-issued under.
    reissue_distance: u64,
    /// Close behaviour before and after the retry was answered.
    closes: CloseGate,
    /// The late replies to the expired request.
    late: LateReply,
    /// The re-issue was still pending, and armed no second leg, after the first tick taken
    /// more than `operation_timeout` past the last frame the connection decoded.
    reissue_survived_first_tick: bool,
    /// Flow grants the retry's OWN `Success` released.
    retry_grants: Vec<u32>,
    /// The consumer's state once the retry was answered.
    state_after_retry: HandleState,
}

/// The observable reaction the two engines must agree on for one unanswered re-subscribe.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Reaction {
    /// The pending request's lifecycle around its deadline.
    lifecycle: PendingSubscribeLifecycle,
    /// The consumer's state right after the sweep.
    state_after: HandleState,
    /// `transient_subscribe_attempts` after the sweep.
    attempts_after: u32,
    /// The retry leg the expiry armed, if any.
    leg: Option<Leg>,
    /// `(variant, code, message)` of every subscribe event still queued for this handle after
    /// the leg was polled (which removes its paired transient twin, the documented pairing).
    events_after: Vec<(&'static str, i32, String)>,
    /// The recovery, when the expiry was retryable.
    recovery: Option<Recovery>,
}

/// The first subscribe's reaction: no connection deadline, request left to the open loop.
#[derive(Debug, Clone, PartialEq, Eq)]
struct FirstSubscribeReaction {
    /// `poll_timeout` was the keepalive deadline, not the subscribe's.
    keepalive_only: bool,
    /// The request is still pending after the sweep at the would-be deadline.
    pending_after: bool,
    /// `transient_subscribe_attempts` after the sweep.
    attempts_after: u32,
    /// A retry leg or an event was raised (must not).
    anything_raised: bool,
}

/// Route every `tracing` event to a sink at TRACE so the fields of the `warn!` / `debug!`
/// events the close arm and the expiry write are evaluated as they are in a deployment that
/// records them. `try_init` makes a second call in the same binary a no-op.
fn log_every_event() {
    let _ = tracing_subscriber::fmt()
        .with_max_level(tracing_subscriber::filter::LevelFilter::TRACE)
        .with_writer(std::io::sink)
        .try_init();
}

fn handshake_response_bytes() -> BytesMut {
    let cmd = pb::BaseCommand {
        r#type: pb::base_command::Type::Connected as i32,
        connected: Some(pb::CommandConnected {
            server_version: "magnetar-test".to_owned(),
            protocol_version: Some(21),
            max_message_size: Some(5 * 1024 * 1024),
            feature_flags: Some(pb::FeatureFlags::default()),
        }),
        ..Default::default()
    };
    let mut buf = BytesMut::new();
    encode_command(&mut buf, &cmd).expect("encode CommandConnected");
    buf
}

/// Feed a broker `CommandSuccess` for `request_id` decoded at `at`.
fn feed_success(conn: &mut Connection, request_id: u64, at: Instant) {
    let cmd = pb::BaseCommand {
        r#type: pb::base_command::Type::Success as i32,
        success: Some(pb::CommandSuccess {
            request_id,
            ..Default::default()
        }),
        ..Default::default()
    };
    let mut buf = BytesMut::new();
    encode_command(&mut buf, &cmd).expect("encode CommandSuccess");
    conn.handle_bytes(at, &buf).expect("handle CommandSuccess");
}

/// Feed a broker `CommandError` (`ServiceNotReady`) for `request_id` decoded at `at`.
fn feed_service_not_ready(conn: &mut Connection, request_id: u64, at: Instant) {
    let cmd = pb::BaseCommand {
        r#type: pb::base_command::Type::Error as i32,
        error: Some(pb::CommandError {
            request_id,
            error: pb::ServerError::ServiceNotReady as i32,
            message: "late reply to an expired subscribe".to_owned(),
        }),
        ..Default::default()
    };
    let mut buf = BytesMut::new();
    encode_command(&mut buf, &cmd).expect("encode CommandError");
    conn.handle_bytes(at, &buf).expect("handle CommandError");
}

/// Broker-initiated `CommandCloseConsumer` for `handle`, naming `url` as the new owner when
/// `Some` (PIP-307's graceful unload) and nothing when `None` (the same-broker close).
fn close_consumer_frame(handle: ConsumerHandle, url: Option<&str>) -> BytesMut {
    let cmd = pb::BaseCommand {
        r#type: pb::base_command::Type::CloseConsumer as i32,
        close_consumer: Some(pb::CommandCloseConsumer {
            consumer_id: handle.0,
            request_id: 0,
            assigned_broker_service_url: url.map(str::to_owned),
            assigned_broker_service_url_tls: None,
        }),
        ..Default::default()
    };
    let mut buf = BytesMut::new();
    encode_command(&mut buf, &cmd).expect("encode CommandCloseConsumer");
    buf
}

/// Drain the outbound buffer once, returning the `CommandSubscribe` naming `handle` (the
/// last one, if there are several) and every `CommandFlow` grant naming it.
fn drain_outbound(conn: &mut Connection, handle: ConsumerHandle) -> (Option<u64>, Vec<u32>) {
    let mut out = conn.poll_transmit();
    let mut subscribe = None;
    let mut grants = Vec::new();
    while !out.is_empty() {
        let frame = decode_one(&mut out).expect("decode outbound");
        if let Some(sub) = frame.command.subscribe {
            if sub.consumer_id == handle.0 {
                subscribe = Some(sub.request_id);
            }
        }
        if let Some(flow) = frame.command.flow {
            if flow.consumer_id == handle.0 {
                grants.push(flow.message_permits);
            }
        }
    }
    (subscribe, grants)
}

/// Drain the event queue, keeping the subscribe dispositions for `handle`.
fn drain_subscribe_events(
    conn: &mut Connection,
    handle: ConsumerHandle,
) -> Vec<(&'static str, i32, String)> {
    let mut seen = Vec::new();
    while let Some(event) = conn.poll_event() {
        match event {
            ConnectionEvent::SubscribeFailedTransient {
                handle: h,
                code,
                message,
            } if h == handle => seen.push(("SubscribeFailedTransient", code, message)),
            ConnectionEvent::SubscribeFailed {
                handle: h,
                code,
                message,
            } if h == handle => seen.push(("SubscribeFailed", code, message)),
            _ => {}
        }
    }
    seen
}

fn handle_state(conn: &Connection, handle: ConsumerHandle) -> HandleState {
    conn.consumer(handle)
        .expect("consumer slot registered")
        .handle_state()
}

/// Handshake and attach one consumer, granting its initial window.
fn attached_consumer(conn: &mut Connection, t0: Instant, limit: Option<u32>) -> ConsumerHandle {
    conn.set_established_reattach_limit(limit);
    conn.begin_handshake().expect("handshake");
    conn.handle_bytes(t0, &handshake_response_bytes())
        .expect("Connected");
    let subscribe_rid = conn.peek_next_request_id_for_test();
    let handle = conn.subscribe(SubscribeRequest {
        topic: "persistent://public/default/subscribe-deadline-936-equiv".to_owned(),
        subscription: "sub-subscribe-deadline-936-equiv".to_owned(),
        sub_type: pb::command_subscribe::SubType::Exclusive,
        receiver_queue_size: QUEUE,
        ..Default::default()
    });
    feed_success(conn, subscribe_rid, t0);
    assert!(
        conn.consume_initial_consumer_subscribe_completion(handle),
        "the initial subscribe waiter completion must be consumed before exercising a re-attach"
    );
    let _ = conn.initial_flow(handle, t0);
    let _ = drain_outbound(conn, handle);
    while conn.poll_event().is_some() {}
    handle
}

/// The first tick after an emit, which stamps the request. It lands this long after the
/// instant the connection last decoded a frame, so a deadline wrongly measured from that frame
/// would differ from the stamp's by exactly this much.
const STAMP_DELAY: Duration = Duration::from_millis(20);

/// The first tick after a leg's re-issue, taken at `at`, which the callers place more than
/// `operation_timeout` after the last frame the connection decoded. A deadline measured from
/// that frame would already be past, so the tick would expire the re-issue before the broker
/// can answer it; the stamping tick must leave it pending and arm no second leg.
fn survives_first_tick(conn: &mut Connection, reissued: RequestId, at: Instant) -> bool {
    conn.handle_timeout(at);
    conn.has_pending_request_for_test(reissued) && conn.poll_driver_retry().is_none()
}

/// Stamp the unanswered request `expired`, let its deadline elapse, and capture what the
/// sweep did. Returns the reaction (without a recovery) and the instant of the sweep.
///
/// `emitted_at` is the injected instant of the frame the emit rode, which is also the
/// connection's last activity.
fn expire_unanswered(
    conn: &mut Connection,
    handle: ConsumerHandle,
    expired: RequestId,
    emitted_at: Instant,
) -> (Reaction, Instant) {
    let immediate_before_stamp = conn.poll_timeout() == Some(emitted_at);
    let stamp = emitted_at + STAMP_DELAY;
    conn.handle_timeout(stamp);
    let deadline = stamp + OPEN_TIMEOUT;
    let deadline_after_stamp = conn.poll_timeout() == Some(deadline);
    let pending_before = conn.has_pending_request_for_test(expired);

    conn.handle_timeout(deadline);

    let pending_after = conn.has_pending_request_for_test(expired);
    let state_after = handle_state(conn, handle);
    let attempts_after = conn.consumer_transient_subscribe_attempts(handle);
    let leg = match conn.poll_driver_retry() {
        Some(DriverRetry::Consumer {
            handle: h,
            failed_request_id,
            code,
            message,
            attempts,
            ..
        }) if h == handle && failed_request_id == expired => Some((attempts, code, message)),
        other => {
            assert!(other.is_none(), "unexpected retry leg {other:?}");
            None
        }
    };
    let events_after = drain_subscribe_events(conn, handle);
    (
        Reaction {
            lifecycle: PendingSubscribeLifecycle {
                wakes: Wakes {
                    immediate_before_stamp,
                    deadline_after_stamp,
                },
                pending_before,
                pending_after,
            },
            state_after,
            attempts_after,
            leg,
            events_after,
            recovery: None,
        },
        deadline,
    )
}

/// Attach a consumer, let the broker close it on the live socket (`url`), let the in-place
/// re-subscribe go unanswered until its deadline elapses, and capture the reaction.
fn lock_and_run(
    conn: &mut Connection,
    t0: Instant,
    limit: Option<u32>,
    url: Option<&str>,
) -> Reaction {
    let handle = attached_consumer(conn, t0, limit);

    // The broker detaches the consumer id on the live socket; the in-place re-subscribe goes
    // out and this broker never answers it.
    let expired_rid = conn.peek_next_request_id_for_test();
    conn.handle_bytes(t0, &close_consumer_frame(handle, url))
        .expect("handle CommandCloseConsumer");
    let (resubscribe, _) = drain_outbound(conn, handle);
    assert_eq!(
        resubscribe,
        Some(expired_rid),
        "an established consumer is re-subscribed in place, under the next request id"
    );

    let (mut reaction, deadline) = expire_unanswered(conn, handle, RequestId(expired_rid), t0);
    reaction.recovery = reaction
        .leg
        .is_some()
        .then(|| recover(conn, handle, RequestId(expired_rid), deadline));
    reaction
}

/// Drive the armed leg: a close while the expired generation owns the flow gate, the leg's
/// re-issue, the late replies to the expired request, and the retry's own answer.
fn recover(
    conn: &mut Connection,
    handle: ConsumerHandle,
    expired: RequestId,
    deadline: Instant,
) -> Recovery {
    let leg_is_current = conn.consumer_subscribe_retry_is_current(handle, expired);

    conn.handle_bytes(
        deadline,
        &close_consumer_frame(handle, Some("pulsar://other-broker:6650")),
    )
    .expect("handle CommandCloseConsumer while unanswered");
    let refused_while_unanswered = drain_outbound(conn, handle).0.is_none();

    let reissue = conn.retry_consumer_subscribe_if_current(handle, expired);
    let (reissued_on_wire, _) = drain_outbound(conn, handle);
    assert_eq!(
        reissue.map(|rid| rid.0),
        reissued_on_wire,
        "the leg's re-issue is what reached the wire"
    );
    let retry = reissue.expect("the armed leg owns the subscribe generation");
    while conn.poll_event().is_some() {}

    // The broker's answers to the EXPIRED request finally arrive.
    let late_at = deadline + Duration::from_secs(1);
    feed_success(conn, expired.0, late_at);
    let success_grants = drain_outbound(conn, handle).1;
    feed_service_not_ready(conn, expired.0, late_at);
    let error_armed_a_leg = conn.poll_driver_retry().is_some();
    let late = LateReply {
        success_grants,
        error_armed_a_leg,
        attempts_after: conn.consumer_transient_subscribe_attempts(handle),
    };

    // The first tick after the re-issue lands more than `operation_timeout` past the last
    // frame (the late replies at `late_at`), so only a baseline stamped by this tick keeps the
    // re-issue alive.
    let first_tick = late_at + OPEN_TIMEOUT + Duration::from_secs(1);
    let reissue_survived_first_tick = survives_first_tick(conn, retry, first_tick);

    // The retry's own answer releases the initial window exactly once.
    feed_success(conn, retry.0, first_tick + Duration::from_secs(1));
    let retry_grants = drain_outbound(conn, handle).1;
    let state_after_retry = handle_state(conn, handle);

    let next_rid = conn.peek_next_request_id_for_test();
    conn.handle_bytes(
        first_tick + Duration::from_secs(2),
        &close_consumer_frame(handle, Some("pulsar://other-broker:6650")),
    )
    .expect("handle CommandCloseConsumer after recovery");
    let accepted_after_recovery = drain_outbound(conn, handle).0 == Some(next_rid);

    Recovery {
        leg_is_current,
        reissue_distance: retry.0 - expired.0,
        closes: CloseGate {
            refused_while_unanswered,
            accepted_after_recovery,
        },
        late,
        reissue_survived_first_tick,
        retry_grants,
        state_after_retry,
    }
}

fn config() -> ConnectionConfig {
    ConnectionConfig {
        operation_timeout: OPEN_TIMEOUT,
        ..ConnectionConfig::default()
    }
}

/// Run `scenario` once on each engine's `ConnectionShared`.
fn both<T>(scenario: impl Fn(&mut Connection, Instant) -> T) -> (T, T) {
    log_every_event();
    let t0 = Instant::now();
    let tokio = {
        let shared = magnetar_runtime_tokio::ConnectionShared::new(config());
        let mut conn = shared.inner.lock();
        scenario(&mut conn, t0)
    };
    let moonpool = {
        let shared = magnetar_runtime_moonpool::ConnectionShared::new(config());
        let mut conn = shared.inner.lock();
        scenario(&mut conn, t0)
    };
    (tokio, moonpool)
}

fn run_both(limit: Option<u32>, url: Option<&str>) -> (Reaction, Reaction) {
    both(|conn, t0| lock_and_run(conn, t0, limit, url))
}

/// Default policy: the deadline turns the permanent wedge into one ADR-0157 retry leg.
/// The slot survives, the expired generation stays the leg's liveness token, the leg
/// re-issues under the next request id, a late reply to the expired request is ignored, and
/// the retry's own answer releases the flow window exactly once.
#[test]
fn unanswered_consumer_subscribe_deadline_event_streams_agree() {
    let (tokio_reaction, moonpool_reaction) = run_both(None, Some("pulsar://other-broker:6650"));

    assert_eq!(
        tokio_reaction, moonpool_reaction,
        "tokio and moonpool diverged on the expiry of an unanswered CommandSubscribe"
    );
    assert_eq!(
        tokio_reaction,
        Reaction {
            lifecycle: PendingSubscribeLifecycle {
                wakes: Wakes {
                    immediate_before_stamp: true,
                    deadline_after_stamp: true,
                },
                pending_before: true,
                pending_after: false,
            },
            state_after: HandleState::Reattaching {
                attempts: 1,
                last_error: Some((-1, "consumer subscribe timeout".to_owned())),
            },
            attempts_after: 1,
            leg: Some((1, -1, "consumer subscribe timeout".to_owned())),
            events_after: Vec::new(),
            recovery: Some(Recovery {
                leg_is_current: true,
                reissue_distance: 1,
                closes: CloseGate {
                    refused_while_unanswered: true,
                    accepted_after_recovery: true,
                },
                late: LateReply {
                    success_grants: Vec::new(),
                    error_armed_a_leg: false,
                    attempts_after: 1,
                },
                reissue_survived_first_tick: true,
                retry_grants: vec![8],
                state_after_retry: HandleState::Ready,
            }),
        },
        "a retryable expiry must sweep the request, consume one attempt, keep the flow gate \
         shut for the leg's re-issue, ignore the late replies and resume on the retry's \
         answer, got {tokio_reaction:?}"
    );
}

/// The same-broker close (`url = None`, issue #307) takes the same disposition as the
/// PIP-307 close that names a new owner: the deadline is a property of the pending request,
/// not of what triggered it.
#[test]
fn unanswered_consumer_subscribe_after_a_same_broker_close_event_streams_agree() {
    let (tokio_reaction, moonpool_reaction) = run_both(None, None);
    assert_eq!(tokio_reaction, moonpool_reaction);
    assert_eq!(
        tokio_reaction,
        run_both(None, Some("pulsar://other-broker:6650")).0
    );
    assert!(
        tokio_reaction.recovery.is_some() && tokio_reaction.attempts_after == 1,
        "a URL-less close is bounded too, got {tokio_reaction:?}"
    );
}

/// Limit exhausted: with the opt-in `established_reattach_limit` at `Some(0)` the expiry
/// terminalizes the consumer through the policy point instead of arming a leg nobody would
/// honour, so a parked `receive()` is woken to read a typed failure rather than waiting
/// forever.
#[test]
fn exhausted_consumer_subscribe_budget_terminalization_event_streams_agree() {
    let (tokio_reaction, moonpool_reaction) = run_both(Some(0), Some("pulsar://other-broker:6650"));

    assert_eq!(
        tokio_reaction, moonpool_reaction,
        "tokio and moonpool diverged on the terminal disposition of an unanswered \
         CommandSubscribe"
    );
    let terminal = magnetar_proto::TerminalFailure::new(
        magnetar_proto::TerminalFailureKind::ReattachLimitExceeded,
        -1,
        "consumer subscribe timeout",
    );
    assert_eq!(
        tokio_reaction,
        Reaction {
            lifecycle: PendingSubscribeLifecycle {
                wakes: Wakes {
                    immediate_before_stamp: true,
                    deadline_after_stamp: true,
                },
                pending_before: true,
                pending_after: false,
            },
            state_after: HandleState::Terminated(terminal),
            // The policy point counts the failed attempt before it weighs the limit, exactly
            // as for a broker `CommandError`.
            attempts_after: 1,
            leg: None,
            events_after: vec![(
                "SubscribeFailed",
                -1,
                "consumer subscribe timeout".to_owned()
            )],
            recovery: None,
        },
        "an exhausted budget must terminalize the consumer and surface the typed disposition, \
         got {tokio_reaction:?}"
    );
}

/// A FIRST subscribe belongs to the routing-aware client open loop, which bounds it with its
/// own provider-backed `operation_timeout` timer on each engine: the connection arms no
/// deadline for it and leaves the request pending, identically on both.
#[test]
fn unanswered_first_consumer_subscribe_arms_no_connection_deadline_event_streams_agree() {
    let (tokio_reaction, moonpool_reaction) = both(|conn, t0| {
        conn.begin_handshake().expect("handshake");
        conn.handle_bytes(t0, &handshake_response_bytes())
            .expect("Connected");
        while conn.poll_event().is_some() {}
        let rid = conn.peek_next_request_id_for_test();
        let handle = conn.subscribe(SubscribeRequest {
            topic: "persistent://public/default/subscribe-deadline-936-first-equiv".to_owned(),
            subscription: "first".to_owned(),
            sub_type: pb::command_subscribe::SubType::Exclusive,
            ..Default::default()
        });
        let _ = drain_outbound(conn, handle);
        let keepalive = Some(t0 + Duration::from_secs(30));
        let keepalive_before = conn.poll_timeout() == keepalive;
        conn.handle_timeout(t0 + OPEN_TIMEOUT);
        // Nothing stamped it: still no deadline of its own, and still no wake past keepalive.
        let keepalive_only = keepalive_before && conn.poll_timeout() == keepalive;
        FirstSubscribeReaction {
            keepalive_only,
            pending_after: conn.has_pending_request_for_test(RequestId(rid)),
            attempts_after: conn.consumer_transient_subscribe_attempts(handle),
            anything_raised: conn.poll_driver_retry().is_some() || conn.poll_event().is_some(),
        }
    });

    assert_eq!(tokio_reaction, moonpool_reaction);
    assert_eq!(
        tokio_reaction,
        FirstSubscribeReaction {
            keepalive_only: true,
            pending_after: true,
            attempts_after: 0,
            anything_raised: false,
        },
        "the open loop, not the connection, bounds a first subscribe, got {tokio_reaction:?}"
    );
}

/// What the broker's replies to the EXPIRED request did while the retry leg was still backing
/// off, between the expiry and the leg's re-issue.
#[derive(Debug, Clone, PartialEq, Eq)]
struct BackoffWindow {
    /// The expiry itself.
    expiry: Reaction,
    /// Flow grants a late `Success` released (must be none: the leg's re-issue owns the release).
    success_grants: Vec<u32>,
    /// A late `Error` armed a second retry leg (must not).
    error_armed_a_leg: bool,
    /// A late reply left an outcome nobody will take (must not).
    outcome_left_behind: bool,
    /// Subscribe events the two late replies surfaced (must be none).
    late_events: Vec<(&'static str, i32, String)>,
    /// `transient_subscribe_attempts` after both late replies.
    attempts_after: u32,
    /// The expired generation still owns the subscribe, so the armed leg may fire.
    leg_is_current: bool,
    /// Distance between the expired request id and the one the leg re-issued under.
    reissue_distance: u64,
    /// Flow grants the leg's OWN `Success` released: exactly one initial window.
    retry_grants: Vec<u32>,
    /// The consumer's state once the leg's re-issue was answered.
    state_after_retry: HandleState,
}

fn late_replies_during_backoff(conn: &mut Connection, t0: Instant) -> BackoffWindow {
    let handle = attached_consumer(conn, t0, None);
    let expired = RequestId(conn.peek_next_request_id_for_test());
    conn.handle_bytes(
        t0,
        &close_consumer_frame(handle, Some("pulsar://other-broker:6650")),
    )
    .expect("handle CommandCloseConsumer");
    assert_eq!(drain_outbound(conn, handle).0, Some(expired.0));
    let (expiry, deadline) = expire_unanswered(conn, handle, expired, t0);
    assert!(expiry.leg.is_some(), "the expiry armed a leg");

    // The leg is backing off. The broker answers the expired request, then rejects it.
    let late_at = deadline + Duration::from_secs(1);
    feed_success(conn, expired.0, late_at);
    let success_grants = drain_outbound(conn, handle).1;
    feed_service_not_ready(conn, expired.0, late_at);
    let error_armed_a_leg = conn.poll_driver_retry().is_some();
    let outcome_left_behind = conn.take_outcome(PendingOpKey::Request(expired)).is_some();
    let late_events = drain_subscribe_events(conn, handle);
    let attempts_after = conn.consumer_transient_subscribe_attempts(handle);
    let leg_is_current = conn.consumer_subscribe_retry_is_current(handle, expired);

    // The armed leg still fires, and its own answer releases the window exactly once.
    let retry = conn
        .retry_consumer_subscribe_if_current(handle, expired)
        .expect("the leg still owns the subscribe generation");
    assert_eq!(drain_outbound(conn, handle).0, Some(retry.0));
    feed_success(conn, retry.0, late_at + Duration::from_secs(1));
    let retry_grants = drain_outbound(conn, handle).1;
    BackoffWindow {
        expiry,
        success_grants,
        error_armed_a_leg,
        outcome_left_behind,
        late_events,
        attempts_after,
        leg_is_current,
        reissue_distance: retry.0 - expired.0,
        retry_grants,
        state_after_retry: handle_state(conn, handle),
    }
}

/// The reaction to an unanswered re-attach other than a broker close, and what its retry's
/// own answer did.
#[derive(Debug, Clone, PartialEq, Eq)]
struct OtherAttach {
    /// The expiry.
    expiry: Reaction,
    /// The re-issue was still pending, and armed no second leg, after the first tick taken
    /// more than `operation_timeout` past the last frame the connection decoded.
    reissue_survived_first_tick: bool,
    /// The leg's re-issue was answered: the `SubscribeAcked` a parked waiter reads was raised.
    acked: bool,
    /// Flow grants the answer released.
    grants: Vec<u32>,
    /// The consumer's state afterwards.
    state_after_retry: HandleState,
}

/// Drain the event queue; whether a `SubscribeAcked` for `handle` was among them.
fn drain_acked(conn: &mut Connection, handle: ConsumerHandle) -> bool {
    let mut acked = false;
    while let Some(event) = conn.poll_event() {
        acked |= matches!(event, ConnectionEvent::SubscribeAcked { handle: h } if h == handle);
    }
    acked
}

/// Re-issue the armed leg, answer it, and capture what the answer did.
fn answer_the_leg(
    conn: &mut Connection,
    handle: ConsumerHandle,
    expired: RequestId,
    expiry: Reaction,
    deadline: Instant,
) -> OtherAttach {
    let retry = conn
        .retry_consumer_subscribe_if_current(handle, expired)
        .expect("the armed leg owns the subscribe generation");
    assert_eq!(drain_outbound(conn, handle).0, Some(retry.0));
    while conn.poll_event().is_some() {}
    // The last frame the connection decoded is older than `operation_timeout` by now (the
    // expiry plus a moment), so a baseline taken from that frame would expire the re-issue
    // at this tick.
    let reissue_survived_first_tick =
        survives_first_tick(conn, retry, deadline + Duration::from_millis(50));
    feed_success(conn, retry.0, deadline + Duration::from_millis(100));
    let acked = drain_acked(conn, handle);
    OtherAttach {
        expiry,
        reissue_survived_first_tick,
        acked,
        grants: drain_outbound(conn, handle).1,
        state_after_retry: handle_state(conn, handle),
    }
}

/// The post-seek re-subscribe an awaiting seek future owns (`NotifyWaiter`).
fn unanswered_post_seek_resubscribe(conn: &mut Connection, t0: Instant) -> OtherAttach {
    let handle = attached_consumer(conn, t0, None);
    let seek = conn.seek(handle, SeekTarget::MessageId(MessageId::EARLIEST));
    let _ = drain_outbound(conn, handle);
    feed_success(conn, seek.0, t0);
    let resubscribe = conn
        .resubscribe_consumer_after_seek(handle)
        .expect("the seek future re-attaches the consumer");
    assert_eq!(drain_outbound(conn, handle).0, Some(resubscribe.0));
    while conn.poll_event().is_some() {}
    let (expiry, deadline) = expire_unanswered(conn, handle, resubscribe, t0);
    assert!(expiry.leg.is_some(), "the expiry armed a leg");
    answer_the_leg(conn, handle, resubscribe, expiry, deadline)
}

/// The reconnect rebuild: a new session re-sends the consumer's `CommandSubscribe`.
fn unanswered_rebuilt_subscribe(conn: &mut Connection, t0: Instant) -> OtherAttach {
    let handle = attached_consumer(conn, t0, None);
    conn.reset();
    conn.begin_handshake().expect("re-handshake");
    let t1 = t0 + Duration::from_secs(1);
    conn.handle_bytes(t1, &handshake_response_bytes())
        .expect("Connected after the reset");
    let _ = drain_outbound(conn, handle);
    while conn.poll_event().is_some() {}
    let rebuilt = conn.rebuild_consumers();
    assert_eq!(rebuilt.len(), 1, "one consumer is rebuilt");
    assert_eq!(drain_outbound(conn, handle).0, Some(rebuilt[0].0));
    let (expiry, deadline) = expire_unanswered(conn, handle, rebuilt[0], t1);
    assert!(expiry.leg.is_some(), "the expiry armed a leg");
    answer_the_leg(conn, handle, rebuilt[0], expiry, deadline)
}

/// ADR-0158's own window: the broker's replies to the EXPIRED request land while the retry leg
/// is still backing off, before the leg re-issues. The late `Success` must not release a flow
/// window the leg owns, the late `Error` must not arm a second leg, neither leaves an outcome or
/// an event behind, and the armed leg still fires and releases the window exactly once.
#[test]
fn late_replies_during_the_leg_backoff_event_streams_agree() {
    let (tokio_window, moonpool_window) = both(late_replies_during_backoff);

    assert_eq!(
        tokio_window, moonpool_window,
        "tokio and moonpool diverged on late replies to an expired subscribe during the back-off"
    );
    assert_eq!(
        tokio_window.expiry.leg,
        Some((1, -1, "consumer subscribe timeout".to_owned()))
    );
    assert_eq!(tokio_window.success_grants, Vec::<u32>::new());
    assert!(!tokio_window.error_armed_a_leg);
    assert!(!tokio_window.outcome_left_behind);
    assert_eq!(tokio_window.late_events, Vec::new());
    assert_eq!(tokio_window.attempts_after, 1);
    assert!(tokio_window.leg_is_current);
    assert_eq!(tokio_window.reissue_distance, 1);
    assert_eq!(tokio_window.retry_grants, vec![QUEUE as u32]);
    assert_eq!(tokio_window.state_after_retry, HandleState::Ready);
}

/// An unanswered post-seek re-subscribe, owned by the awaiting seek future, is bounded the
/// same way and completes the waiter on its retry's answer, identically on both engines.
#[test]
fn unanswered_post_seek_resubscribe_deadline_event_streams_agree() {
    let (tokio_attach, moonpool_attach) = both(unanswered_post_seek_resubscribe);

    assert_eq!(tokio_attach, moonpool_attach);
    assert!(
        tokio_attach.reissue_survived_first_tick,
        "the re-issue is not expired by the first tick after it"
    );
    assert!(tokio_attach.expiry.lifecycle.wakes.immediate_before_stamp);
    assert!(tokio_attach.expiry.lifecycle.wakes.deadline_after_stamp);
    assert!(tokio_attach.expiry.lifecycle.pending_before);
    assert!(!tokio_attach.expiry.lifecycle.pending_after);
    assert_eq!(tokio_attach.expiry.attempts_after, 1);
    assert_eq!(
        tokio_attach.expiry.leg,
        Some((1, -1, "consumer subscribe timeout".to_owned()))
    );
    assert!(
        tokio_attach.acked,
        "the retry's answer completes the seek future's waiter"
    );
    assert_eq!(tokio_attach.grants, Vec::<u32>::new());
}

/// An unanswered reconnect-rebuild subscribe is bounded the same way on the fresh session.
#[test]
fn unanswered_rebuilt_subscribe_deadline_event_streams_agree() {
    let (tokio_attach, moonpool_attach) = both(unanswered_rebuilt_subscribe);

    assert_eq!(tokio_attach, moonpool_attach);
    assert!(
        tokio_attach.reissue_survived_first_tick,
        "the re-issue is not expired by the first tick after it"
    );
    assert!(tokio_attach.expiry.lifecycle.wakes.immediate_before_stamp);
    assert!(tokio_attach.expiry.lifecycle.wakes.deadline_after_stamp);
    assert!(tokio_attach.expiry.lifecycle.pending_before);
    assert!(!tokio_attach.expiry.lifecycle.pending_after);
    assert_eq!(tokio_attach.expiry.attempts_after, 1);
    assert_eq!(
        tokio_attach.expiry.leg,
        Some((1, -1, "consumer subscribe timeout".to_owned()))
    );
    assert_eq!(tokio_attach.grants, vec![QUEUE as u32]);
    assert_eq!(tokio_attach.state_after_retry, HandleState::Ready);
}
