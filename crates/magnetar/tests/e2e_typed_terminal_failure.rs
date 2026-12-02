// SPDX-License-Identifier: Apache-2.0

//! Issue #935 e2e — a broker-terminal re-attach outcome reaches the application as the typed
//! `PulsarError::Terminated`, against a real Apache Pulsar broker (ADR-0157), layer (e) of the
//! ADR-0024 policy.
//!
//! Before ADR-0157 a producer the broker refused for good surfaced as the opaque
//! `PulsarError::Other("send: …producer rejected send")`, with the broker's code and message lost.
//! `bin/pulsar-admin topics terminate` makes the real broker refuse every later producer on the
//! topic with `TopicTerminatedError`; `topics unload` then forces the re-attach that receives that
//! refusal. That outcome is in the Java terminal set, so the producer terminalizes at once (no
//! retry budget is involved) and every later send returns `PulsarError::Terminated` of kind
//! `TopicTerminated`, through both `TypedProducer::send` and `PartitionedProducer::send`.
//!
//! Runs as a regular test under `cargo test` (ADR-0046): no `#[ignore]`, no feature gate.
//! Requires Docker and a reachable `apachepulsar/pulsar` image.

use std::sync::Arc;
use std::time::Duration;

use magnetar::proto::pb;
use magnetar::proto::schema::StringSchema;
use magnetar::{HandleState, OutgoingMessage, PulsarClient, PulsarError, TerminalFailureKind};

mod common;

use common::pulsar::{Broker, Pulsar, start_pulsar};

/// The `TopicTerminatedError` wire code the broker answers with.
const TOPIC_TERMINATED: i32 = pb::ServerError::TopicTerminatedError as i32;

/// Assert that `outcome` is the typed `TopicTerminated` terminal failure.
fn assert_topic_terminated<T: std::fmt::Debug>(outcome: Result<T, PulsarError>, which: &str) {
    match outcome {
        Err(PulsarError::Terminated(failure)) => {
            assert_eq!(
                failure.kind,
                TerminalFailureKind::TopicTerminated,
                "{which}"
            );
            assert_eq!(failure.code, TOPIC_TERMINATED, "{which}");
            assert!(failure.is_topic_terminated(), "{which}");
        }
        other => panic!("{which}: expected Terminated(TopicTerminated), got {other:?}"),
    }
}

/// Poll `probe` every 10 ms until it holds, failing the test after 30 s.
async fn wait_until(what: &str, mut probe: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(30), async {
        while !probe() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting until {what}"));
}

/// Issue #935: terminate a topic under an established `TypedProducer` and an established
/// `PartitionedProducer`, unload it, and require the typed `TopicTerminated` failure on both
/// send paths, on `is_terminal()`, `terminal_failure()` and `state()`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn terminated_topic_surfaces_typed_terminal_send_error()
-> Result<(), Box<dyn std::error::Error>> {
    let (service_url, _admin_url, container) = start_pulsar().await?;
    let typed_topic = "persistent://public/default/magnetar-e2e-935-terminated-typed";
    let partitioned_topic = "persistent://public/default/magnetar-e2e-935-terminated-partitioned";
    let partition = format!("{partitioned_topic}-partition-0");
    container
        .exec([
            "bin/pulsar-admin",
            "topics",
            "create-partitioned-topic",
            "-p",
            "1",
            partitioned_topic,
        ])
        .await?;

    let client = PulsarClient::builder()
        .service_url(service_url)
        .build()
        .await?;
    let typed = client
        .typed_producer(typed_topic, Arc::new(StringSchema::new()))
        .send_timeout(Duration::from_secs(30))
        .create()
        .await?;
    let partitioned = client
        .partitioned_producer(partitioned_topic.to_owned())
        .send_timeout(Duration::from_secs(30))
        .create()
        .await?;
    typed.send(&"warmup".to_owned(), None).await?;
    partitioned
        .send(OutgoingMessage::with_payload(b"warmup".to_vec()))
        .await?;
    assert_eq!(typed.state(), HandleState::Ready);
    assert!(!partitioned.is_terminal());

    for topic in [typed_topic, partition.as_str()] {
        container
            .exec(["bin/pulsar-admin", "topics", "terminate", topic])
            .await?;
        container
            .exec(["bin/pulsar-admin", "topics", "unload", topic])
            .await?;
    }

    // Wait for the refused re-attach before sending, so the send is judged by the terminal
    // handle rather than raced against the broker's own refusal of a publish on the terminated
    // topic.
    wait_until("both producers terminalized", || {
        typed.terminal_failure().is_some() && partitioned.is_terminal()
    })
    .await;

    assert_topic_terminated(
        typed.send(&"after-terminate".to_owned(), None).await,
        "TypedProducer::send",
    );
    assert_topic_terminated(
        partitioned
            .send(OutgoingMessage::with_payload(b"after-terminate".to_vec()))
            .await,
        "PartitionedProducer::send",
    );

    assert!(matches!(
        typed.state(),
        HandleState::Terminated(ref failure) if failure.kind == TerminalFailureKind::TopicTerminated
    ));
    assert!(typed.is_closed(), "a terminal producer reports is_closed()");
    let failure = partitioned
        .terminal_failure()
        .expect("a terminal partition reports its failure");
    assert_eq!(failure.kind, TerminalFailureKind::TopicTerminated);
    assert!(matches!(
        partitioned.partition_states()[0].1,
        HandleState::Terminated(_)
    ));

    client.close().await;
    drop(container);
    Ok(())
}

/// Issue #935: a reader whose topic is force-deleted on a broker that does not auto-create
/// topics is refused its re-subscribe with `TopicNotFound`, which is terminal. Both reader
/// reads return the typed `PulsarError::Terminated` of kind `TopicNotFound`, never an opaque
/// `PulsarError::Other` / nested `PulsarError::Client`, so code matching the typed failure
/// stops instead of retrying a dead reader.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deleted_topic_surfaces_typed_terminal_reader_error()
-> Result<(), Box<dyn std::error::Error>> {
    common::pulsar::init_tracing();
    let (service_url, _admin_url, container) = Pulsar::new(Broker::Default)
        .config("allowAutoTopicCreation", "false")
        .start()
        .await?
        .into_parts();
    let topic = "persistent://public/default/magnetar-e2e-935-deleted-reader";
    container
        .exec(["bin/pulsar-admin", "topics", "create", topic])
        .await?;

    let client = PulsarClient::builder()
        .service_url(service_url)
        .build()
        .await?;
    let reader = client.reader(topic).create().await?;
    let timed_reader = client.reader(topic).create().await?;

    container
        .exec(["bin/pulsar-admin", "topics", "delete", "-f", topic])
        .await?;

    for (which, outcome) in [
        ("Reader::read_next", reader.read_next().await.map(|_| ())),
        (
            "Reader::read_next_with_timeout",
            timed_reader
                .read_next_with_timeout(Duration::from_secs(30))
                .await
                .map(|_| ()),
        ),
    ] {
        match outcome {
            Err(PulsarError::Terminated(failure)) => {
                assert_eq!(failure.kind, TerminalFailureKind::TopicNotFound, "{which}");
                assert!(failure.is_topic_not_found(), "{which}");
            }
            other => panic!("{which}: expected Terminated(TopicNotFound), got {other:?}"),
        }
    }

    client.close().await;
    drop(container);
    Ok(())
}
