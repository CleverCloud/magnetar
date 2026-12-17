// SPDX-License-Identifier: Apache-2.0

//! ADR-0024 layer (d) for ADR-0165 (issue #953): a request admitted behind the
//! terminal sweep resolves identically on both engines.
//!
//! An engine's plain driver ends with `Connection::fail_all_pending` and only
//! then latches `no_driver`. Between the two its entry guard
//! (`fail_if_no_driver`) still admits, so a subscribe's lookup can be admitted
//! behind the sweep with no driver left to answer it; before ADR-0165 it waited
//! out its operation deadline. The driver's terminal exit is not an
//! [`Op`](magnetar_differential::Op) of the trace harness, so this test drives
//! both engines' `ConnectionShared` the way that exit does, stopping in the
//! window, and compares what each engine shows: its guard admitting there, the
//! outcome a late request's waiter finds when it parks, the wakes, and its guard
//! refusing once `no_driver` is latched. Same shape as
//! `lookup_reset_race_equivalence.rs`; the engines' own
//! `subscribe_admitted_behind_the_terminal_sweep_fails_fast` tests drive the
//! user-facing `subscribe` through the same window.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Wake, Waker};
use std::time::Instant;

use bytes::BytesMut;
use magnetar_proto::{Connection, ConnectionConfig, OpOutcome, PendingOpKey, encode_command, pb};

const TOPIC: &str = "persistent://public/default/diff-behind-the-sweep";
const REASON: &str = "peer closed";

struct CountingWake(AtomicUsize);

impl Wake for CountingWake {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

/// What one engine shows around the terminal sweep.
#[derive(Debug, PartialEq, Eq)]
struct Snapshot {
    /// The entry guard admits a new request after the sweep, before the latch.
    guard_admits_behind_the_sweep: bool,
    /// The outcome each late request's waiter found when it parked: a lookup,
    /// then a partitioned-metadata request.
    late_outcomes: Vec<String>,
    /// Whether each late request is still registered as pending afterwards.
    late_still_pending: Vec<bool>,
    /// Wakes the late waiters received.
    wakes: usize,
    /// The entry guard refuses with `PeerClosed` once `no_driver` is latched.
    guard_refuses_after_latch: bool,
}

fn handshake(conn: &mut Connection) {
    let connected = pb::BaseCommand {
        r#type: pb::base_command::Type::Connected as i32,
        connected: Some(pb::CommandConnected {
            server_version: "magnetar-differential".to_owned(),
            protocol_version: Some(21),
            max_message_size: Some(5 * 1024 * 1024),
            feature_flags: Some(pb::FeatureFlags::default()),
        }),
        ..Default::default()
    };
    let mut frame = BytesMut::new();
    encode_command(&mut frame, &connected).expect("encode CommandConnected");
    conn.begin_handshake().expect("begin handshake");
    conn.handle_bytes(Instant::now(), &frame)
        .expect("complete handshake");
}

/// The first half of the plain driver's terminal exit: the connection is down
/// and every pending operation is answered, but `no_driver` is not latched yet.
fn terminal_sweep(conn: &mut Connection) {
    conn.mark_disconnected();
    conn.fail_all_pending(REASON);
}

fn describe(outcome: Option<OpOutcome>) -> String {
    match outcome {
        Some(OpOutcome::Terminal { reason, .. }) => format!("terminal: {reason}"),
        Some(other) => format!("other: {other:?}"),
        None => "parked".to_owned(),
    }
}

/// Admit a lookup and a partitioned-metadata request behind the sweep, park a
/// waiter on each, and report what each waiter found.
fn admit_behind_the_sweep(conn: &mut Connection, waker: &Waker) -> (Vec<String>, Vec<bool>) {
    let late = [
        conn.lookup(TOPIC, false),
        conn.get_partitioned_topic_metadata(TOPIC),
    ];
    late.into_iter()
        .map(|request_id| {
            let key = PendingOpKey::Request(request_id);
            conn.register_waker(key, waker.clone());
            let still_pending = conn.has_pending_request_for_test(request_id);
            (describe(conn.take_outcome(key)), still_pending)
        })
        .unzip()
}

fn run_tokio_scenario() -> Snapshot {
    let shared = magnetar_runtime_tokio::ConnectionShared::new(ConnectionConfig::default());
    handshake(&mut shared.inner.lock());
    terminal_sweep(&mut shared.inner.lock());
    let guard_admits_behind_the_sweep = shared.fail_if_no_driver().is_ok();
    let counter = Arc::new(CountingWake(AtomicUsize::new(0)));
    let waker: Waker = Arc::clone(&counter).into();
    let (late_outcomes, late_still_pending) =
        admit_behind_the_sweep(&mut shared.inner.lock(), &waker);
    shared.mark_no_driver();
    Snapshot {
        guard_admits_behind_the_sweep,
        late_outcomes,
        late_still_pending,
        wakes: counter.0.load(Ordering::SeqCst),
        guard_refuses_after_latch: matches!(
            shared.fail_if_no_driver(),
            Err(magnetar_runtime_tokio::ClientError::PeerClosed)
        ),
    }
}

fn run_moonpool_scenario() -> Snapshot {
    let shared = magnetar_runtime_moonpool::ConnectionShared::new(ConnectionConfig::default());
    handshake(&mut shared.inner.lock());
    terminal_sweep(&mut shared.inner.lock());
    let guard_admits_behind_the_sweep = shared.fail_if_no_driver().is_ok();
    let counter = Arc::new(CountingWake(AtomicUsize::new(0)));
    let waker: Waker = Arc::clone(&counter).into();
    let (late_outcomes, late_still_pending) =
        admit_behind_the_sweep(&mut shared.inner.lock(), &waker);
    shared.mark_no_driver();
    Snapshot {
        guard_admits_behind_the_sweep,
        late_outcomes,
        late_still_pending,
        wakes: counter.0.load(Ordering::SeqCst),
        guard_refuses_after_latch: matches!(
            shared.fail_if_no_driver(),
            Err(magnetar_runtime_moonpool::ClientError::PeerClosed)
        ),
    }
}

#[test]
fn request_admitted_behind_the_terminal_sweep_resolves_identically_across_engines() {
    let tokio_snapshot = run_tokio_scenario();
    let moonpool_snapshot = run_moonpool_scenario();

    assert_eq!(
        tokio_snapshot, moonpool_snapshot,
        "the engines diverged on a request admitted behind the terminal sweep",
    );

    // Pin the shape too: both engines agreeing that the late requests park
    // forever is the regression ADR-0165 fixes.
    assert_eq!(
        tokio_snapshot,
        Snapshot {
            guard_admits_behind_the_sweep: true,
            late_outcomes: vec![format!("terminal: {REASON}"), format!("terminal: {REASON}")],
            late_still_pending: vec![false, false],
            wakes: 2,
            guard_refuses_after_latch: true,
        },
        "a waiter parked behind the sweep must get the sweep's Terminal outcome at once",
    );
}
