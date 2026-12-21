// SPDX-License-Identifier: Apache-2.0

//! ADR-0024 layer (d) for ADR-0166 (issue #956): a send issued between a connection's
//! terminal sweep and its `no_driver` latch fails identically on both engines.
//!
//! An engine's driver ends with `Connection::fail_all_pending`, which closes every producer
//! slot and wakes the in-flight sends, and only then latches `no_driver`. A caller woken by the
//! sweep can send again before the latch. Before ADR-0166 the engines classified that rejection
//! by the latch alone, so it surfaced as the user-close `Closed` while the in-flight send had
//! surfaced `PeerClosed`. The sweep now marks each slot it closes, and both engines read that.
//!
//! The sweep is run by hand under the connection lock, with the driver still alive and the
//! latch unset, against the shared scripted broker: the in-flight send (the drained
//! `OpOutcome::Terminal`), the memory-blocked send (the reserving path) and a later send (the
//! fast path) all observe the window deterministically. The latch is then set by hand to show
//! the classification does not change across it. Same shape as
//! `typed_terminal_failure_equivalence.rs`; the engines' own
//! `send_rejected_behind_the_terminal_sweep_is_peer_closed` tests drive the fast path through
//! the same window.

use bytes::Bytes;
use magnetar_differential::HANG_GUARD;
use magnetar_differential::broker::ScriptedBroker;
use magnetar_proto::producer::OutgoingMessage;
use magnetar_proto::{ConnectionConfig, CreateProducerRequest, MemoryLimitPolicy, pb};
use moonpool_core::TokioProviders;

const TOPIC: &str = "persistent://public/default/diff-send-behind-the-sweep";
const REASON: &str = "peer closed";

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

/// A memory budget that holds exactly one 11-byte publish, under `ProducerBlock`, so a second
/// publish parks in the reserving path.
fn blocking_config() -> ConnectionConfig {
    ConnectionConfig {
        memory_limit_bytes: 16,
        memory_limit_policy: MemoryLimitPolicy::ProducerBlock,
        ..ConnectionConfig::default()
    }
}

fn producer_request() -> CreateProducerRequest {
    CreateProducerRequest {
        topic: TOPIC.to_owned(),
        send_timeout: None,
        ..Default::default()
    }
}

fn tokio_kind<T>(result: &Result<T, magnetar_runtime_tokio::ClientError>) -> String {
    use magnetar_runtime_tokio::ClientError;
    match result {
        Ok(_) => "ok".to_owned(),
        Err(ClientError::Closed) => "closed".to_owned(),
        Err(ClientError::PeerClosed) => "peer-closed".to_owned(),
        Err(other) => format!("other:{other}"),
    }
}

fn moonpool_kind<T>(result: &Result<T, magnetar_runtime_moonpool::ClientError>) -> String {
    use magnetar_runtime_moonpool::ClientError;
    match result {
        Ok(_) => "ok".to_owned(),
        Err(ClientError::Closed) => "closed".to_owned(),
        Err(ClientError::PeerClosed) => "peer-closed".to_owned(),
        Err(other) => format!("other:{other}"),
    }
}

/// One engine's scenario: identical text on both engines, so a macro keeps the two legs in
/// lock-step while each binds its own concrete `Client`.
macro_rules! swept_scenario {
    ($client:expr, $kind:ident) => {{
        let client = $client;
        let mut out = Vec::new();
        let producer = client
            .open_producer(producer_request())
            .await
            .expect("open producer");
        // Held lock: the driver cannot drain the staged publish, and the second publish
        // finds the budget full and parks in the reserving path. The sweep then runs under
        // the same lock, as the driver's terminal exit runs it, and nothing latches
        // `no_driver`: this is the window.
        let (staged, reserving) = {
            let mut conn = client.shared().inner.lock();
            let staged = producer.send(outgoing(b"staged-0123"));
            let reserving = producer.send(outgoing(b"blocked-0123"));
            conn.fail_all_pending(REASON);
            (staged, reserving)
        };
        out.push(format!("no_driver={}", client.shared().is_no_driver()));
        out.push($kind(&staged.await));
        out.push($kind(&reserving.await));
        out.push($kind(&producer.send(outgoing(b"later")).await));
        out.push(format!("terminal={}", producer.is_terminal()));
        // Across the latch the classification must not change.
        client.shared().mark_no_driver();
        out.push($kind(&producer.send(outgoing(b"after-latch")).await));
        out.push(format!("terminal={}", producer.is_terminal()));
        client.close().await;
        out
    }};
}

async fn tokio_engine() -> Vec<String> {
    let broker = ScriptedBroker::bind().await.expect("broker bind");
    let client = magnetar_runtime_tokio::Client::connect(&broker.pulsar_url(), blocking_config())
        .await
        .expect("connect tokio");
    let out = swept_scenario!(client, tokio_kind);
    broker.shutdown().await;
    out
}

async fn moonpool_engine() -> Vec<String> {
    let broker = ScriptedBroker::bind().await.expect("broker bind");
    let engine = magnetar_runtime_moonpool::MoonpoolEngine::new(TokioProviders::new());
    let client = magnetar_runtime_moonpool::Client::connect_plain(
        &engine,
        &broker.host_port(),
        blocking_config(),
    )
    .await
    .expect("connect moonpool");
    let out = swept_scenario!(client, moonpool_kind);
    broker.shutdown().await;
    out
}

/// Both engines surface every send of a slot the terminal sweep closed as `PeerClosed` and
/// report the producer terminal, before and after the `no_driver` latch alike.
#[tokio::test(flavor = "current_thread")]
async fn send_behind_the_terminal_sweep_is_peer_closed_on_both_engines() {
    let tokio = tokio::time::timeout(HANG_GUARD, tokio_engine())
        .await
        .expect("tokio leg did not hang");
    let moonpool = tokio::time::timeout(HANG_GUARD, moonpool_engine())
        .await
        .expect("moonpool leg did not hang");
    assert_eq!(
        tokio, moonpool,
        "the engines diverged on a send behind the terminal sweep"
    );
    // Pin the shape too: both engines agreeing on `closed` and a non-terminal producer
    // before the latch is the regression ADR-0166 fixes.
    assert_eq!(
        tokio,
        vec![
            "no_driver=false".to_owned(),
            "peer-closed".to_owned(),
            "peer-closed".to_owned(),
            "peer-closed".to_owned(),
            "terminal=true".to_owned(),
            "peer-closed".to_owned(),
            "terminal=true".to_owned(),
        ],
        "a send behind the terminal sweep must fail with PeerClosed on both send paths"
    );
}
