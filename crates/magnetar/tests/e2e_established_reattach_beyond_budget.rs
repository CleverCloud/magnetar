// SPDX-License-Identifier: Apache-2.0

//! Issue #935 e2e — an established producer or consumer keeps re-attaching after a real
//! `topics unload` for longer than `OperationRetryConfig::max_retries` allows, against a real
//! Apache Pulsar broker (ADR-0157), layer (e) of the ADR-0024 policy.
//!
//! Before ADR-0157 an established handle spent the same count budget as its initial create: after
//! `max_retries` rejected re-attaches the driver terminalized it, every later send failed, and the
//! application had to rebuild the handle. Java keeps re-attaching an established handle until the
//! user closes it; ADR-0157 restores that, with the opt-in `established_reattach_limit` as the
//! migration path for applications that relied on the bound.
//!
//! ## How "more rejections than the budget" is forced against a real broker
//!
//! A standalone broker reloads an unloaded bundle on itself at once, so its first re-attach reply
//! is usually a success. The suites interpose the shared [`open_reject_gate`] between the client
//! and the broker: it forwards every frame, but answers the re-attach `CommandProducer` (producer
//! epoch ≥ 1) or the second and later `CommandSubscribe` of the subscription with a forged
//! `ServiceNotReady` `CommandError` — the reply a broker gives while the bundle is not served —
//! until the test releases it. The gate counts its forged replies, so the tests prove the handle
//! rode out more rejections than `max_retries` (2) before the release.
//!
//! A standalone broker cannot move a bundle to another broker, so the cross-broker re-home of
//! ADR-0157 is covered by the scripted two-broker runtime tests, the simulation and the
//! differential layer instead (see `docs/testing.md`).
//!
//! Runs as a regular test under `cargo test` (ADR-0046): no `#[ignore]`, no feature gate.
//! Requires Docker and a reachable `apachepulsar/pulsar` image.
//!
//! [`open_reject_gate`]: common::open_reject_gate

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use common::container::Container;
use common::open_reject_gate::{OpenRejectPredicate, spawn_open_reject_gate};
use magnetar::proto::pb;
use magnetar::{
    HandleState, MessageRoutingMode, OperationRetryConfig, OutgoingMessage, PulsarClient,
    PulsarError, TerminalFailureKind,
};

mod common;

use common::pulsar::{Broker, Pulsar, init_tracing};

/// Forged rejections each surviving test waits for: three times `max_retries`.
const REJECTIONS: usize = 6;

/// `max_retries` of the client policy: the pre-ADR-0157 give-up point of an established handle.
const MAX_RETRIES: u32 = 2;

/// The `ServiceNotReady` wire code the gate forges.
const SERVICE_NOT_READY: i32 = pb::ServerError::ServiceNotReady as i32;

/// The forged-reply bookkeeping a test shares with its gate predicate.
#[derive(Default)]
struct GateState {
    /// Re-attach opens the gate answered with a forged `ServiceNotReady`.
    rejected: AtomicUsize,
    /// `CommandSubscribe` frames seen for the gated subscription.
    subscribes: AtomicUsize,
    /// Once set, the gate forwards every open to the broker.
    released: AtomicBool,
}

impl GateState {
    fn reject(&self) -> Option<(pb::ServerError, String)> {
        if self.released.load(Ordering::SeqCst) {
            return None;
        }
        self.rejected.fetch_add(1, Ordering::SeqCst);
        Some((
            pb::ServerError::ServiceNotReady,
            "bundle not served; please redo the lookup".to_owned(),
        ))
    }

    fn rejected(&self) -> usize {
        self.rejected.load(Ordering::SeqCst)
    }
}

/// Reject every re-attach `CommandProducer` (producer epoch ≥ 1) until released. The initial
/// create carries no epoch, so it reaches the broker.
fn reject_producer_reattach(state: Arc<GateState>) -> OpenRejectPredicate {
    Arc::new(move |command: &pb::BaseCommand| {
        let producer = command.producer.as_ref()?;
        if producer.epoch.unwrap_or(0) == 0 {
            return None;
        }
        state.reject()
    })
}

/// Reject the second and later `CommandSubscribe` for `subscription` until released. The first
/// one is the initial subscribe, which reaches the broker.
fn reject_resubscribe(state: Arc<GateState>, subscription: &'static str) -> OpenRejectPredicate {
    Arc::new(move |command: &pb::BaseCommand| {
        let subscribe = command.subscribe.as_ref()?;
        if subscribe.subscription != subscription {
            return None;
        }
        if state.subscribes.fetch_add(1, Ordering::SeqCst) == 0 {
            return None;
        }
        state.reject()
    })
}

/// Boot the default broker and a gate in front of it; return the client, the broker container
/// (dropping it stops the broker) and the gate's shared state.
async fn start_gated(
    predicate: impl FnOnce(Arc<GateState>) -> OpenRejectPredicate,
    reattach_limit: Option<u32>,
) -> Result<(PulsarClient, Container, Arc<GateState>), Box<dyn std::error::Error>> {
    init_tracing();
    let broker = Pulsar::new(Broker::Default).start().await?;
    let state = Arc::new(GateState::default());
    let gate = spawn_open_reject_gate(
        broker.host.clone(),
        broker.binary_port,
        predicate(Arc::clone(&state)),
    )
    .await?;
    let mut builder = PulsarClient::builder()
        .service_url(format!("pulsar://{gate}"))
        .operation_timeout(Duration::from_secs(10))
        .operation_retry(OperationRetryConfig {
            initial_backoff: Duration::from_millis(50),
            max_backoff: Duration::from_millis(200),
            max_retries: Some(MAX_RETRIES),
        });
    if let Some(limit) = reattach_limit {
        builder = builder.established_reattach_limit(limit);
    }
    let client = tokio::time::timeout(Duration::from_secs(40), builder.build())
        .await
        .expect("client build must not exceed the test guard")?;
    Ok((client, broker.container, state))
}

/// Poll `probe` every 10 ms until it holds, failing the test after `within`.
async fn wait_until(within: Duration, what: &str, mut probe: impl FnMut() -> bool) {
    tokio::time::timeout(within, async {
        while !probe() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out after {within:?} waiting until {what}"));
}

/// `true` for a `Reattaching` state that already recorded a forged `ServiceNotReady`.
fn is_reattaching_after_rejection(state: &HandleState) -> bool {
    matches!(
        state,
        HandleState::Reattaching {
            attempts,
            last_error: Some((code, _)),
        } if *attempts >= 1 && *code == SERVICE_NOT_READY
    )
}

/// Issue #935: a `PartitionedProducer` whose partition is unloaded and whose re-attach is then
/// refused six times (three times `max_retries`) keeps re-attaching. A send issued while it is
/// detached resolves `Ok` once the gate releases, the partition reports `Reattaching` meanwhile,
/// and ends `Ready`, never terminal.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn producer_survives_more_reattach_rejections_than_max_retries()
-> Result<(), Box<dyn std::error::Error>> {
    let (client, container, gate) = start_gated(reject_producer_reattach, None).await?;
    let topic = "persistent://public/default/magnetar-e2e-935-producer-beyond-budget";
    container
        .exec([
            "bin/pulsar-admin",
            "topics",
            "create-partitioned-topic",
            "-p",
            "1",
            topic,
        ])
        .await?;

    let producer = client
        .partitioned_producer(topic.to_owned())
        .routing(MessageRoutingMode::RoundRobin)
        .send_timeout(Duration::from_mins(1))
        .create()
        .await?;
    producer
        .send(OutgoingMessage::with_payload(b"warmup".to_vec()))
        .await?;
    assert_eq!(producer.partition_states()[0].1, HandleState::Ready);

    container
        .exec([
            "bin/pulsar-admin",
            "topics",
            "unload",
            &format!("{topic}-partition-0"),
        ])
        .await?;
    wait_until(
        Duration::from_secs(30),
        "the gate refused the first re-attach",
        || gate.rejected() >= 1,
    )
    .await;

    // The send is issued while the partition is detached: it queues behind the re-attach.
    let in_window_send = producer.send(OutgoingMessage::with_payload(b"in-window".to_vec()));
    let observe = async {
        let mut seen_reattaching = false;
        wait_until(
            Duration::from_secs(30),
            "the gate refused more re-attaches than max_retries",
            || {
                seen_reattaching |=
                    is_reattaching_after_rejection(&producer.partition_states()[0].1);
                assert!(
                    !producer.is_terminal(),
                    "the producer terminalized after {} rejections",
                    gate.rejected()
                );
                gate.rejected() >= REJECTIONS
            },
        )
        .await;
        gate.released.store(true, Ordering::SeqCst);
        seen_reattaching
    };
    let (in_window, seen_reattaching) = tokio::time::timeout(Duration::from_mins(1), async {
        tokio::join!(in_window_send, observe)
    })
    .await
    .expect("the in-window send must resolve once the gate releases");
    in_window.unwrap_or_else(|err| {
        panic!("the in-window send failed after {REJECTIONS}+ refused re-attaches: {err:?}")
    });

    assert!(
        seen_reattaching,
        "partition_states() never reported Reattaching with the forged ServiceNotReady"
    );
    assert!(gate.rejected() > MAX_RETRIES as usize);
    assert_eq!(producer.partition_states()[0].1, HandleState::Ready);
    assert!(!producer.is_terminal());
    assert_eq!(producer.terminal_failure(), None);

    producer
        .send(OutgoingMessage::with_payload(b"after-release".to_vec()))
        .await?;
    producer.close().await?;
    client.close().await;
    drop(container);
    Ok(())
}

/// Issue #935: a consumer whose topic is unloaded and whose resubscribe is then refused six times
/// (three times `max_retries`) keeps resubscribing, and receives a message produced after the
/// gate releases.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn consumer_survives_more_resubscribe_rejections_than_max_retries()
-> Result<(), Box<dyn std::error::Error>> {
    const SUBSCRIPTION: &str = "sub-935-beyond-budget";
    let (client, container, gate) =
        start_gated(|state| reject_resubscribe(state, SUBSCRIPTION), None).await?;
    let topic = "persistent://public/default/magnetar-e2e-935-consumer-beyond-budget";

    let consumer = client
        .consumer(topic)
        .subscription(SUBSCRIPTION)
        .subscribe()
        .await?;
    assert_eq!(consumer.state(), HandleState::Ready);

    container
        .exec(["bin/pulsar-admin", "topics", "unload", topic])
        .await?;

    let mut seen_reattaching = false;
    wait_until(
        Duration::from_secs(30),
        "the gate refused more resubscribes than max_retries",
        || {
            seen_reattaching |= is_reattaching_after_rejection(&consumer.state());
            assert!(
                !consumer.is_terminal(),
                "the consumer terminalized after {} rejections",
                gate.rejected()
            );
            gate.rejected() >= REJECTIONS
        },
    )
    .await;
    assert!(
        seen_reattaching,
        "state() never reported Reattaching with the forged ServiceNotReady"
    );
    gate.released.store(true, Ordering::SeqCst);

    let producer = client.producer(topic).create().await?;
    producer
        .send(OutgoingMessage::with_payload(b"after-release".to_vec()).into())
        .await?;
    let msg = tokio::time::timeout(Duration::from_secs(30), consumer.receive())
        .await
        .expect("the resubscribed consumer must receive the post-release message")?;
    assert_eq!(msg.payload.to_vec(), b"after-release".to_vec());
    consumer.ack(msg.message_id).await?;
    assert_eq!(consumer.state(), HandleState::Ready);
    assert!(gate.rejected() > MAX_RETRIES as usize);

    producer.close().await?;
    consumer.close().await?;
    client.close().await;
    drop(container);
    Ok(())
}

/// Issue #935 migration path: with `established_reattach_limit(2)` the client gives up on an
/// established producer after two more refused re-attaches, as a bounded `max_retries` did before
/// ADR-0157. The in-window send and every later send fail with the typed
/// `PulsarError::Terminated` of kind `ReattachLimitExceeded`, carrying the last broker error.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn established_reattach_limit_restores_bounded_give_up()
-> Result<(), Box<dyn std::error::Error>> {
    let (client, container, gate) = start_gated(reject_producer_reattach, Some(2)).await?;
    let topic = "persistent://public/default/magnetar-e2e-935-reattach-limit";
    container
        .exec([
            "bin/pulsar-admin",
            "topics",
            "create-partitioned-topic",
            "-p",
            "1",
            topic,
        ])
        .await?;

    let producer = client
        .partitioned_producer(topic.to_owned())
        .send_timeout(Duration::from_mins(1))
        .create()
        .await?;
    producer
        .send(OutgoingMessage::with_payload(b"warmup".to_vec()))
        .await?;

    container
        .exec([
            "bin/pulsar-admin",
            "topics",
            "unload",
            &format!("{topic}-partition-0"),
        ])
        .await?;
    wait_until(
        Duration::from_secs(30),
        "the gate refused the first re-attach",
        || gate.rejected() >= 1,
    )
    .await;

    let in_window = tokio::time::timeout(
        Duration::from_secs(30),
        producer.send(OutgoingMessage::with_payload(b"in-window".to_vec())),
    )
    .await
    .expect("the in-window send must resolve once the limit is exhausted");
    let assert_limit_exceeded = |outcome: Result<_, PulsarError>, which: &str| match outcome {
        Err(PulsarError::Terminated(failure)) => {
            assert_eq!(
                failure.kind,
                TerminalFailureKind::ReattachLimitExceeded,
                "{which}"
            );
            assert_eq!(failure.code, SERVICE_NOT_READY, "{which}");
        }
        other => panic!("{which} send: expected Terminated(ReattachLimitExceeded), got {other:?}"),
    };
    assert_limit_exceeded(in_window, "in-window");
    assert!(producer.is_terminal());
    assert!(
        gate.rejected() >= 3 && gate.rejected() < REJECTIONS,
        "the limit of 2 must give up on the third refused re-attach, saw {}",
        gate.rejected()
    );
    let failure = producer
        .terminal_failure()
        .expect("a terminal producer reports its failure");
    assert_eq!(failure.kind, TerminalFailureKind::ReattachLimitExceeded);
    assert!(matches!(
        producer.partition_states()[0].1,
        HandleState::Terminated(_)
    ));

    let later = producer
        .send(OutgoingMessage::with_payload(b"later".to_vec()))
        .await;
    assert_limit_exceeded(later, "later");

    client.close().await;
    drop(container);
    Ok(())
}
