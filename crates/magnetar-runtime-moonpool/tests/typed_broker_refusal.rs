// SPDX-License-Identifier: Apache-2.0

//! Issue #945 (ADR-0162): a broker refusal on the paths the façade's partitioned producer and
//! partition lookup drive reaches the caller as a typed `ClientError` carrying the broker's exact
//! `ServerError` code and message, never a stringified one.
//!
//! The moonpool engine reports a rejected publish as `ClientError::Broker` (the tokio engine's is
//! `SendRejected`); the façade lifts every moonpool `Broker` into `PulsarError::Broker`.
//!
//! Layer (c) of the ADR-0024 test policy, over `TokioProviders` and a loopback broker. Mirrors
//! `magnetar-runtime-tokio/tests/typed_broker_refusal.rs` (layer (b)); the façade's
//! cross-engine equivalence is
//! `magnetar-differential/tests/facade_typed_broker_error_equivalence.rs`.

#![forbid(unsafe_code)]

mod common;

use bytes::{Bytes, BytesMut};
use common::HANG_GUARD;
use magnetar_proto::producer::OutgoingMessage;
use magnetar_proto::{ConnectionConfig, CreateProducerRequest, encode_command, pb};
use magnetar_runtime_moonpool::{Client, ClientError, MoonpoolEngine};
use moonpool_core::TokioProviders;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

const MISSING: &str = "persistent://public/default/typed-broker-refusal-missing";
const TOPIC: &str = "persistent://public/default/typed-broker-refusal";
const MISSING_MESSAGE: &str = "topic does not exist";
const QUOTA_MESSAGE: &str = "backlog quota exceeded";
const CLOSE_MESSAGE: &str = "broker is restarting";

fn command(ty: pb::base_command::Type, fill: impl FnOnce(&mut pb::BaseCommand)) -> pb::BaseCommand {
    let mut command = pb::BaseCommand {
        r#type: ty as i32,
        ..Default::default()
    };
    fill(&mut command);
    command
}

/// Answer one client command: partition metadata of [`MISSING`] is refused with `TopicNotFound`,
/// every publish with `ProducerBlockedQuotaExceededException` and every producer close with
/// `ServiceNotReady`.
fn answer(cmd: &pb::BaseCommand, out: &mut BytesMut) {
    use pb::base_command::Type;
    let answer = match Type::try_from(cmd.r#type) {
        Ok(Type::Connect) => command(Type::Connected, |c| {
            c.connected = Some(pb::CommandConnected {
                server_version: "magnetar-typed-broker-refusal".to_owned(),
                protocol_version: Some(21),
                max_message_size: Some(5 * 1024 * 1024),
                feature_flags: Some(pb::FeatureFlags::default()),
            });
        }),
        Ok(Type::Ping) => command(Type::Pong, |c| c.pong = Some(pb::CommandPong {})),
        Ok(Type::Lookup) => {
            let Some(l) = &cmd.lookup_topic else { return };
            command(Type::LookupResponse, |c| {
                c.lookup_topic_response = Some(pb::CommandLookupTopicResponse {
                    response: Some(pb::command_lookup_topic_response::LookupType::Connect as i32),
                    request_id: l.request_id,
                    authoritative: Some(true),
                    proxy_through_service_url: Some(false),
                    ..Default::default()
                });
            })
        }
        Ok(Type::PartitionedMetadata) => {
            use pb::command_partitioned_topic_metadata_response::LookupType;
            let Some(m) = &cmd.partition_metadata else {
                return;
            };
            let missing = m.topic == MISSING;
            command(Type::PartitionedMetadataResponse, |c| {
                c.partition_metadata_response = Some(pb::CommandPartitionedTopicMetadataResponse {
                    partitions: Some(0),
                    request_id: m.request_id,
                    response: Some(if missing {
                        LookupType::Failed as i32
                    } else {
                        LookupType::Success as i32
                    }),
                    error: missing.then_some(pb::ServerError::TopicNotFound as i32),
                    message: missing.then(|| MISSING_MESSAGE.to_owned()),
                });
            })
        }
        Ok(Type::Producer) => {
            let Some(p) = &cmd.producer else { return };
            command(Type::ProducerSuccess, |c| {
                c.producer_success = Some(pb::CommandProducerSuccess {
                    request_id: p.request_id,
                    producer_name: format!("typed-broker-refusal-{}", p.producer_id),
                    last_sequence_id: Some(-1),
                    schema_version: None,
                    topic_epoch: None,
                    producer_ready: Some(true),
                });
            })
        }
        Ok(Type::Send) => {
            let Some(send) = &cmd.send else { return };
            command(Type::SendError, |c| {
                c.send_error = Some(pb::CommandSendError {
                    producer_id: send.producer_id,
                    sequence_id: send.sequence_id,
                    error: pb::ServerError::ProducerBlockedQuotaExceededException as i32,
                    message: QUOTA_MESSAGE.to_owned(),
                });
            })
        }
        Ok(Type::CloseProducer) => {
            let Some(c) = &cmd.close_producer else {
                return;
            };
            command(Type::Error, |e| {
                e.error = Some(pb::CommandError {
                    request_id: c.request_id,
                    error: pb::ServerError::ServiceNotReady as i32,
                    message: CLOSE_MESSAGE.to_owned(),
                });
            })
        }
        _ => return,
    };
    let _ = encode_command(out, &answer);
}

async fn broker() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("local_addr").to_string();
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            tokio::spawn(async move {
                let mut read_buf = BytesMut::with_capacity(64 * 1024);
                let mut out = BytesMut::new();
                loop {
                    loop {
                        let mut framed = read_buf.clone().freeze();
                        let before = framed.len();
                        let frame = match magnetar_proto::decode_one(&mut framed) {
                            Ok(frame) => frame,
                            Err(magnetar_proto::FrameError::Incomplete { .. }) => break,
                            Err(_) => return,
                        };
                        let _ = read_buf.split_to(before - framed.len());
                        answer(&frame.command, &mut out);
                    }
                    if !out.is_empty() {
                        if stream.write_all(&out).await.is_err() {
                            return;
                        }
                        out.clear();
                    }
                    match stream.read_buf(&mut read_buf).await {
                        Ok(0) | Err(_) => return,
                        Ok(_) => {}
                    }
                }
            });
        }
    });
    addr
}

fn is_broker(err: &ClientError, code: pb::ServerError, expected: &str) -> bool {
    matches!(err, ClientError::Broker { code: c, message } if *c == code as i32 && message == expected)
}

/// A refused partition-metadata lookup, a rejected publish and a refused producer close are each
/// `ClientError::Broker` with the broker's code and message.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn broker_refusals_keep_their_typed_code() {
    let local = tokio::task::LocalSet::new();
    local.run_until(refusals()).await;
}

async fn refusals() {
    let addr = broker().await;
    let engine = MoonpoolEngine::new(TokioProviders::new());
    let client = tokio::time::timeout(
        HANG_GUARD,
        Client::connect_plain(&engine, &addr, ConnectionConfig::default()),
    )
    .await
    .expect("connect did not time out")
    .expect("connect ok");

    let lookup = tokio::time::timeout(HANG_GUARD, client.partitioned_topic_metadata(MISSING))
        .await
        .expect("metadata lookup did not time out")
        .expect_err("metadata lookup of a missing topic is refused");
    assert!(
        is_broker(&lookup, pb::ServerError::TopicNotFound, MISSING_MESSAGE),
        "got {lookup:?}"
    );

    let producer = tokio::time::timeout(
        HANG_GUARD,
        client.open_producer(CreateProducerRequest {
            topic: TOPIC.to_owned(),
            ..Default::default()
        }),
    )
    .await
    .expect("open_producer did not time out")
    .expect("open_producer ok");
    let payload = Bytes::from_static(b"refused");
    let send = tokio::time::timeout(
        HANG_GUARD,
        producer.send(OutgoingMessage {
            uncompressed_size: 7,
            payload,
            metadata: pb::MessageMetadata::default(),
            num_messages: 1,
            txn_id: None,
            source_message_id: None,
        }),
    )
    .await
    .expect("send did not time out")
    .expect_err("the broker rejects the publish");
    assert!(
        is_broker(
            &send,
            pb::ServerError::ProducerBlockedQuotaExceededException,
            QUOTA_MESSAGE
        ),
        "got {send:?}"
    );

    let close = tokio::time::timeout(HANG_GUARD, producer.close())
        .await
        .expect("close did not time out")
        .expect_err("the broker refuses the close");
    assert!(
        is_broker(&close, pb::ServerError::ServiceNotReady, CLOSE_MESSAGE),
        "got {close:?}"
    );
    client.close().await;
}
