// SPDX-License-Identifier: Apache-2.0

//! Issue #936 e2e — the `operation_timeout` deadline ADR-0158 puts on a pending re-attach
//! `CommandSubscribe` must not fire on a re-subscribe a real broker DOES answer.
//!
//! ADR-0158 arms a deadline on a pending re-attach `CommandSubscribe` of a consumer that has
//! attached at least once, and only for the consumer's current subscribe generation: the
//! broker-close in-place re-subscribe (ADR-0157), the reconnect rebuild, the retry leg and a
//! seek's re-subscribe, with the exclusions of a first subscribe (the open loop's own timer
//! bounds it), of a request a retry, a seek or a rebuild superseded, and of the zero-queue
//! post-seek re-subscribe the ADR records as uncovered. Its expiry records the diagnostic
//! `(-1, "consumer subscribe timeout")` as the consumer's `last_error`, shows it in
//! `HandleState::Reattaching`, consumes one ADR-0157 attempt and re-issues, so an over-eager
//! deadline is a regression in its own right even though, without the opt-in
//! `established_reattach_limit`, it never terminalizes the consumer: a real `topics unload`,
//! whose re-subscribe the broker answers in milliseconds (or rejects `ServiceNotReady` and
//! answers the retry a backoff later), must recover without that diagnostic ever appearing.
//!
//! This suite runs the unload against a real broker with an `operation_timeout` below the
//! 30 s default and asserts two things the deadline owns: the consumer's `HandleState` never
//! carries the subscribe-timeout diagnostic while it recovers, and it recovers (every message
//! published after the unload is received, the handle is `Ready` again, the connection is
//! intact). The watcher that samples the state ends the recovery with a panic the moment it
//! sees the diagnostic, so an over-eager deadline fails the test whatever else is still
//! pending. A consumer that does not recover fails the receive window instead. The deadline is
//! armed whatever the budget (`operation_timeout` has no disabled form), so the value does not
//! decide whether it runs, only how long a recovery has before it could expire.
//!
//! This test guards the deadline's inertness and does not witness the fix: it passes with the
//! fix reverted, because a real broker never leaves a re-subscribe unanswered. It is red when
//! the deadline is over-eager (a zero `operation_timeout` in `pending_consumer_subscribe_deadline`
//! makes the watcher panic on the diagnostic), which is the regression it exists to catch.
//!
//! **What no e2e can cover.** The deadline's own firing needs a broker that receives a
//! `CommandSubscribe` and never answers it — neither `CommandSuccess` nor `CommandError`. No
//! `pulsar-admin` surface produces that, and faking it would mean replacing the broker, which
//! is what the proto, two runtime and differential layers do
//! (`crates/magnetar-proto/src/conn.rs`,
//! `crates/magnetar-runtime-{tokio,moonpool}/tests/{established_reattach,handle_rehome}.rs`,
//! `crates/magnetar-differential/tests/consumer_subscribe_deadline_equivalence.rs`). This layer
//! owns the other half: that the deadline never fires on a healthy broker.
//!
//! Runs as a regular test under `cargo test` (ADR-0046) — no `#[ignore]`, no feature gate.
//! Requires Docker on the host.

use std::time::Duration;

use magnetar::proto::pb::command_subscribe::{InitialPosition, SubType};
use magnetar::{HandleState, OutgoingMessage, PulsarClient};

mod common;

use common::pulsar::start_pulsar;

/// Below the 30 s default and far above the milliseconds a healthy broker takes to answer a
/// re-subscribe, so only an over-eager deadline can expire one here. It still leaves a
/// container-sized margin for connect and lookup, which the same budget bounds.
const OPERATION_TIMEOUT: Duration = Duration::from_secs(10);

/// Messages published after the unload.
const AFTER_UNLOAD: usize = 5;

/// The `last_error` message ADR-0158's expiry records, and the only thing that does.
const SUBSCRIBE_TIMEOUT_MESSAGE: &str = "consumer subscribe timeout";

/// How often the watcher samples the consumer's state while it recovers.
const SAMPLE_EVERY: Duration = Duration::from_millis(5);

/// Whether `state` carries the diagnostic of an expired pending subscribe.
fn shows_subscribe_timeout(state: &HandleState) -> bool {
    matches!(
        state,
        HandleState::Reattaching { last_error: Some((_, message)), .. }
            if message == SUBSCRIBE_TIMEOUT_MESSAGE
    )
}

/// NO FALSE POSITIVE (issue #936): a `topics unload` the broker answers must recover through
/// the in-place re-subscribe with the ADR-0158 deadline armed — the subscribe-timeout
/// diagnostic never appears in the consumer's state, every post-unload message is received, the
/// consumer is `Ready` again, and the connection is never dropped.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn e2e_consumer_subscribe_deadline_does_not_preempt_an_answered_resubscribe()
-> Result<(), Box<dyn std::error::Error>> {
    let (service_url, _admin_url, container) = start_pulsar().await?;
    let topic = "persistent://public/default/magnetar-e2e-consumer-subscribe-deadline";

    let client = PulsarClient::builder()
        .service_url(service_url)
        .operation_timeout(OPERATION_TIMEOUT)
        .build()
        .await?;

    let consumer = client
        .consumer(topic)
        .subscription("magnetar-e2e-consumer-subscribe-deadline")
        .subscription_type(SubType::Exclusive)
        .initial_position(InitialPosition::Earliest)
        .subscribe()
        .await?;
    let producer = client.producer(topic).create().await?;

    // Warm up so the consumer has attached and been granted its window — the deadline only
    // arms for a consumer that has attached at least once.
    producer
        .send(OutgoingMessage::with_payload(b"warmup".to_vec()).into())
        .await?;
    let warmup = tokio::time::timeout(Duration::from_secs(15), consumer.receive())
        .await
        .expect("the warm-up receive must not hang")?;
    consumer.ack(warmup.message_id).await?;

    // A standalone broker reloads the bundle on itself: no TCP drop, so nothing resets the
    // connection and the recovery is the in-place re-subscribe, now under an armed deadline.
    container
        .exec(["bin/pulsar-admin", "topics", "unload", topic])
        .await?;

    for i in 0..AFTER_UNLOAD {
        producer
            .send(OutgoingMessage::with_payload(format!("post-unload-{i}").into_bytes()).into())
            .await?;
    }

    // Sample the consumer's state for the whole recovery: the diagnostic an expired pending
    // subscribe records is transient (the retry's answer clears the attempt), so a single read
    // at the end would miss it. The watcher returns the moment it sees the diagnostic and
    // never otherwise, so the only way its `select!` arm below runs is the failure.
    let watch = async {
        loop {
            if shows_subscribe_timeout(&consumer.state()) {
                return;
            }
            tokio::time::sleep(SAMPLE_EVERY).await;
        }
    };

    // The whole recovery, receive window and re-entry into `Ready` alike, so the watcher
    // covers both. The receive window is bounded as a whole, not per receive: a consumer
    // parked at a deadline-less `flow_on_subscribe_ack` (the #936 wedge) never wakes at all.
    let recovery = async {
        let received = async {
            for i in 0..AFTER_UNLOAD {
                let message = consumer.receive().await.unwrap_or_else(|err| {
                    panic!("receive {i} failed after unloading {topic} (issue #936): {err:?}")
                });
                consumer
                    .ack(message.message_id)
                    .await
                    .unwrap_or_else(|err| panic!("ack {i} failed after the unload: {err:?}"));
            }
        };
        tokio::time::timeout(Duration::from_mins(1), received)
            .await
            .expect("bounded receive window stalled after the topic unload");

        // A real unload may answer the first re-subscribe `ServiceNotReady`, which holds the
        // consumer behind one bounded ADR-0157 backoff; require eventual re-entry rather than
        // assuming it already happened by the end of the receive loop.
        tokio::time::timeout(Duration::from_mins(1), async {
            while consumer.state() != HandleState::Ready {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect(
            "the consumer never became ready again: with the ADR-0158 deadline armed, a \
             re-subscribe the broker answers must still clear the flow gate",
        );
    };
    tokio::select! {
        biased;
        () = watch => panic!(
            "the pending-subscribe deadline fired on a re-subscribe the broker answers: the \
             consumer showed the `{SUBSCRIBE_TIMEOUT_MESSAGE}` diagnostic while recovering from \
             the unload (issue #936, ADR-0158)"
        ),
        () = recovery => {}
    }
    assert!(
        client.is_connected(),
        "the topic unload did not drop the connection"
    );

    producer.close().await?;
    drop(container);
    Ok(())
}
