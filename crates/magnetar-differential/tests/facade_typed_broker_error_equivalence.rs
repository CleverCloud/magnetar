// SPDX-License-Identifier: Apache-2.0

//! ADR-0024 layer (d) for issue #945 (ADR-0162): the façade keeps a broker refusal typed on the
//! partitioned-producer and partition-lookup paths, on both engines.
//!
//! Before ADR-0162, `PartitionedProducer::send` / `close` / `flush`,
//! `PulsarClient::partitions_for_topic`, the partitioned producer's and consumer's metadata lookup
//! and their per-partition open / subscribe turned the runtime's error into
//! `PulsarError::Other(String)`, so a caller could not tell a transient refusal
//! (`ServiceNotReady`) from a permanent one (`TopicNotFound`, `AuthorizationError`) without
//! parsing a message. Each path now lifts the engine error through
//! `PulsarError::from_engine_error`: the tokio engine's error stays `PulsarError::Client`, the
//! moonpool engine's broker refusal becomes `PulsarError::Broker`, and
//! `PulsarError::server_error_code` reads the broker's code from both shapes.
//!
//! A scripted loopback broker refuses each request by topic name. The same façade scenario runs
//! over a tokio-engine and a moonpool-engine `PulsarClient`; both must report the same broker
//! code and message on every path, and each its own documented shape. Running from
//! `magnetar-differential` puts the façade lines inside the Moonpool coverage domain (ADR-0120,
//! ADR-0121).

#![allow(clippy::too_many_lines)]

use std::collections::HashMap;
use std::time::Duration;

use bytes::BytesMut;
use magnetar::{MoonpoolEngine, ProducerApi, PulsarClient, PulsarError};
use magnetar_differential::HANG_GUARD;
use magnetar_proto::{
    ConnectionConfig, OperationKind, OperationRetryConfig, TerminalFailure, TerminalFailureKind,
    encode_command, is_retryable_broker_error, pb,
};
use moonpool_core::TokioProviders;

/// Partition metadata is refused with `TopicNotFound` (permanent).
const MISSING: &str = "persistent://public/default/typed-945-missing";
/// Partition metadata is refused with `ServiceNotReady` (transient) on every attempt.
const BUSY: &str = "persistent://public/default/typed-945-busy";
/// Two partitions; the producer open on partition 1 is refused with `AuthorizationError`.
const PART_OPEN: &str = "persistent://public/default/typed-945-part-open";
/// Not partitioned; the producer open is refused with `AuthorizationError`.
const OPEN_REFUSED: &str = "persistent://public/default/typed-945-open-refused";
/// Two partitions; the subscribe on partition 1 is refused with `AuthorizationError`.
const PART_SUB: &str = "persistent://public/default/typed-945-part-sub";
/// Two partitions; every publish is refused with `ProducerBlockedQuotaExceededException`.
const PART_SEND: &str = "persistent://public/default/typed-945-part-send";
/// Two partitions; every producer close is refused with `ServiceNotReady`.
const PART_CLOSE: &str = "persistent://public/default/typed-945-part-close";
/// Two partitions; answered normally.
const PART_OK: &str = "persistent://public/default/typed-945-part-ok";

const MISSING_MESSAGE: &str = "topic does not exist";
const BUSY_MESSAGE: &str = "namespace bundle is being unloaded";
const DENIED_MESSAGE: &str = "role is not authorized";
const QUOTA_MESSAGE: &str = "backlog quota exceeded";
const CLOSE_MESSAGE: &str = "broker is restarting";

/// Retry a retryable refusal once, 10 ms later, so the `ServiceNotReady` lookup gives up fast
/// with the broker's last answer instead of waiting out the default back-off.
fn retry() -> OperationRetryConfig {
    OperationRetryConfig {
        initial_backoff: Duration::from_millis(10),
        max_backoff: Duration::from_millis(10),
        max_retries: Some(1),
    }
}

async fn serve(listener: tokio::net::TcpListener) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    while let Ok((mut stream, _)) = listener.accept().await {
        tokio::spawn(async move {
            let mut read_buf = BytesMut::with_capacity(64 * 1024);
            let mut out = BytesMut::with_capacity(64 * 1024);
            // Producer id -> topic, for the per-topic `SEND` and `CLOSE_PRODUCER` answers.
            let mut producers: HashMap<u64, String> = HashMap::new();
            loop {
                loop {
                    let mut framed = read_buf.clone().freeze();
                    let before = framed.len();
                    let frame = match magnetar_proto::decode_one(&mut framed) {
                        Ok(frame) => frame,
                        Err(magnetar_proto::FrameError::Incomplete { .. }) => break,
                        Err(_) => return,
                    };
                    let consumed = before - framed.len();
                    let _ = read_buf.split_to(consumed);
                    answer(&frame.command, &mut producers, &mut out);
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
}

fn command(ty: pb::base_command::Type, fill: impl FnOnce(&mut pb::BaseCommand)) -> pb::BaseCommand {
    let mut command = pb::BaseCommand {
        r#type: ty as i32,
        ..Default::default()
    };
    fill(&mut command);
    command
}

fn error(request_id: u64, code: pb::ServerError, message: &str) -> pb::BaseCommand {
    command(pb::base_command::Type::Error, |c| {
        c.error = Some(pb::CommandError {
            request_id,
            error: code as i32,
            message: message.to_owned(),
        });
    })
}

fn success(request_id: u64) -> pb::BaseCommand {
    command(pb::base_command::Type::Success, |c| {
        c.success = Some(pb::CommandSuccess {
            request_id,
            schema: None,
        });
    })
}

fn metadata(request_id: u64, topic: &str) -> pb::BaseCommand {
    use pb::command_partitioned_topic_metadata_response::LookupType;
    let refusal = if topic == MISSING {
        Some((pb::ServerError::TopicNotFound, MISSING_MESSAGE))
    } else if topic == BUSY {
        Some((pb::ServerError::ServiceNotReady, BUSY_MESSAGE))
    } else {
        None
    };
    let partitions = if topic.contains("-part-") { 2 } else { 0 };
    command(pb::base_command::Type::PartitionedMetadataResponse, |c| {
        c.partition_metadata_response = Some(pb::CommandPartitionedTopicMetadataResponse {
            partitions: Some(partitions),
            request_id,
            response: Some(if refusal.is_some() {
                LookupType::Failed as i32
            } else {
                LookupType::Success as i32
            }),
            error: refusal.map(|(code, _)| code as i32),
            message: refusal.map(|(_, message)| message.to_owned()),
        });
    })
}

fn answer(cmd: &pb::BaseCommand, producers: &mut HashMap<u64, String>, out: &mut BytesMut) {
    use pb::base_command::Type;
    let answer = match Type::try_from(cmd.r#type) {
        Ok(Type::Connect) => command(Type::Connected, |c| {
            c.connected = Some(pb::CommandConnected {
                server_version: "magnetar-typed-broker-error".to_owned(),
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
                    broker_service_url: None,
                    broker_service_url_tls: None,
                    response: Some(pb::command_lookup_topic_response::LookupType::Connect as i32),
                    request_id: l.request_id,
                    authoritative: Some(true),
                    error: None,
                    message: None,
                    proxy_through_service_url: Some(false),
                });
            })
        }
        Ok(Type::PartitionedMetadata) => {
            let Some(m) = &cmd.partition_metadata else {
                return;
            };
            metadata(m.request_id, &m.topic)
        }
        Ok(Type::Producer) => {
            let Some(p) = &cmd.producer else { return };
            if p.topic == OPEN_REFUSED || p.topic == format!("{PART_OPEN}-partition-1") {
                error(
                    p.request_id,
                    pb::ServerError::AuthorizationError,
                    DENIED_MESSAGE,
                )
            } else {
                producers.insert(p.producer_id, p.topic.clone());
                command(Type::ProducerSuccess, |c| {
                    c.producer_success = Some(pb::CommandProducerSuccess {
                        request_id: p.request_id,
                        producer_name: format!("typed-broker-error-{}", p.producer_id),
                        last_sequence_id: Some(-1),
                        schema_version: None,
                        topic_epoch: None,
                        producer_ready: Some(true),
                    });
                })
            }
        }
        Ok(Type::Send) => {
            let Some(send) = &cmd.send else { return };
            let topic = producers
                .get(&send.producer_id)
                .cloned()
                .unwrap_or_default();
            if topic.starts_with(PART_SEND) {
                command(Type::SendError, |c| {
                    c.send_error = Some(pb::CommandSendError {
                        producer_id: send.producer_id,
                        sequence_id: send.sequence_id,
                        error: pb::ServerError::ProducerBlockedQuotaExceededException as i32,
                        message: QUOTA_MESSAGE.to_owned(),
                    });
                })
            } else {
                command(Type::SendReceipt, |c| {
                    c.send_receipt = Some(pb::CommandSendReceipt {
                        producer_id: send.producer_id,
                        sequence_id: send.sequence_id,
                        message_id: Some(pb::MessageIdData {
                            ledger_id: 9,
                            entry_id: send.sequence_id,
                            ..Default::default()
                        }),
                        highest_sequence_id: None,
                    });
                })
            }
        }
        Ok(Type::Subscribe) => {
            let Some(s) = &cmd.subscribe else { return };
            if s.topic == format!("{PART_SUB}-partition-1") {
                error(
                    s.request_id,
                    pb::ServerError::AuthorizationError,
                    DENIED_MESSAGE,
                )
            } else {
                success(s.request_id)
            }
        }
        Ok(Type::CloseProducer) => {
            let Some(c) = &cmd.close_producer else {
                return;
            };
            let topic = producers.get(&c.producer_id).cloned().unwrap_or_default();
            if topic.starts_with(PART_CLOSE) {
                error(
                    c.request_id,
                    pb::ServerError::ServiceNotReady,
                    CLOSE_MESSAGE,
                )
            } else {
                success(c.request_id)
            }
        }
        Ok(Type::CloseConsumer) => match &cmd.close_consumer {
            Some(c) => success(c.request_id),
            None => return,
        },
        _ => return,
    };
    let _ = encode_command(out, &answer);
}

async fn broker() -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("broker bind");
    let addr = listener.local_addr().expect("local_addr");
    tokio::spawn(serve(listener));
    addr.to_string()
}

/// Which façade variant carries the error.
fn shape(err: &PulsarError) -> &'static str {
    match err {
        PulsarError::Client(_) => "client",
        PulsarError::Broker { .. } => "broker",
        PulsarError::Terminated(_) => "terminated",
        PulsarError::Other(_) => "other",
        _ => "unexpected",
    }
}

/// The broker-supplied message, whichever variant carries it.
fn broker_message(err: &PulsarError) -> &str {
    use magnetar::runtime_tokio::ClientError;
    match err {
        PulsarError::Broker { message, .. }
        | PulsarError::Client(
            ClientError::Broker { message, .. } | ClientError::SendRejected { message, .. },
        ) => message,
        _ => "",
    }
}

/// One failed call: `(engine-agnostic summary, variant)`. The summary must match across engines.
fn record<T: std::fmt::Debug>(
    what: &str,
    outcome: Result<T, PulsarError>,
    common: &mut Vec<String>,
    shapes: &mut Vec<String>,
) {
    let err = outcome.expect_err(what);
    common.push(format!(
        "{what}: {:?} {:?} {}",
        err.server_error(),
        err.server_error_code(),
        broker_message(&err)
    ));
    shapes.push(format!("{what}: {}", shape(&err)));
}

/// The façade scenario, shared by both engines. Returns `(common, shapes, closed_child)`.
macro_rules! scenario {
    ($client:expr) => {{
        let client = $client;
        let mut common = Vec::new();
        let mut shapes = Vec::new();

        record(
            "partitions_for_topic missing",
            client.partitions_for_topic(MISSING).await,
            &mut common,
            &mut shapes,
        );
        record(
            "partitions_for_topic busy",
            client.partitions_for_topic(BUSY).await,
            &mut common,
            &mut shapes,
        );
        record(
            "partitioned_producer missing",
            client.partitioned_producer(MISSING).create().await,
            &mut common,
            &mut shapes,
        );
        record(
            "partitioned_producer open refused",
            client.partitioned_producer(PART_OPEN).create().await,
            &mut common,
            &mut shapes,
        );
        record(
            "producer missing",
            client.producer(MISSING).create().await,
            &mut common,
            &mut shapes,
        );
        record(
            "producer open refused",
            client.producer(OPEN_REFUSED).create().await,
            &mut common,
            &mut shapes,
        );
        record(
            "partitioned_consumer missing",
            client
                .partitioned_consumer(MISSING)
                .subscription("typed-945")
                .subscribe()
                .await,
            &mut common,
            &mut shapes,
        );
        record(
            "partitioned_consumer subscribe refused",
            client
                .partitioned_consumer(PART_SUB)
                .subscription("typed-945")
                .subscribe()
                .await,
            &mut common,
            &mut shapes,
        );

        let rejecting = client
            .partitioned_producer(PART_SEND)
            .create()
            .await
            .expect("send-rejecting partitioned producer");
        record(
            "partitioned send rejected",
            rejecting
                .send(magnetar::OutgoingMessage::with_payload(&b"refused"[..]))
                .await,
            &mut common,
            &mut shapes,
        );
        rejecting.flush().await.expect("flush with nothing pending");
        rejecting.close().await.expect("close");

        let closing = client
            .partitioned_producer(PART_CLOSE)
            .create()
            .await
            .expect("close-refused partitioned producer");
        closing.flush().await.expect("flush with nothing pending");
        record(
            "partitioned close refused",
            closing.close().await,
            &mut common,
            &mut shapes,
        );

        // A failure the broker did not report carries no code, and keeps each engine's shape.
        let healthy = client
            .partitioned_producer(PART_OK)
            .create()
            .await
            .expect("healthy partitioned producer");
        healthy
            .send(magnetar::OutgoingMessage::with_payload(&b"accepted"[..]))
            .await
            .expect("accepted send");
        for child in healthy.child_producers() {
            ProducerApi::close_owned(child.clone())
                .await
                .expect("close child");
        }
        let closed = healthy
            .send(magnetar::OutgoingMessage::with_payload(&b"closed"[..]))
            .await
            .expect_err("send on a closed child");
        let closed_child = format!(
            "{} {:?} {closed}",
            shape(&closed),
            closed.server_error_code()
        );
        (client, common, shapes, closed_child)
    }};
}

async fn tokio_leg() -> (Vec<String>, Vec<String>, String) {
    let addr = broker().await;
    let client = PulsarClient::builder()
        .service_url(format!("pulsar://{addr}"))
        .operation_retry(retry())
        .build()
        .await
        .expect("connect tokio facade");
    let (client, common, shapes, closed) = scenario!(client);
    client.close().await;
    (common, shapes, closed)
}

async fn moonpool_leg() -> (Vec<String>, Vec<String>, String) {
    let addr = broker().await;
    let engine = magnetar_runtime_moonpool::MoonpoolEngine::new(TokioProviders::new());
    let runtime_client = magnetar_runtime_moonpool::Client::connect_plain(
        &engine,
        &addr,
        ConnectionConfig::default(),
    )
    .await
    .expect("connect moonpool runtime client")
    .with_operation_retry(retry());
    let client =
        PulsarClient::<MoonpoolEngine<TokioProviders>>::from_runtime_client(runtime_client);
    let (client, common, shapes, closed) = scenario!(client);
    client.close().await;
    (common, shapes, closed)
}

/// Every partitioned-producer and partition-lookup path reports the broker's code and message
/// identically on both engines, in each engine's documented shape, and the code classifies a
/// transient refusal apart from a permanent one.
#[tokio::test(flavor = "current_thread")]
async fn facade_keeps_broker_codes_on_partitioned_paths() {
    let (tokio_common, tokio_shapes, tokio_closed) = tokio::time::timeout(HANG_GUARD, tokio_leg())
        .await
        .expect("tokio leg did not hang");
    let (moonpool_common, moonpool_shapes, moonpool_closed) =
        tokio::time::timeout(HANG_GUARD, moonpool_leg())
            .await
            .expect("moonpool leg did not hang");

    assert_eq!(
        tokio_common, moonpool_common,
        "both engines report the same broker code and message"
    );
    let code = |error: pb::ServerError| format!("Some({error:?}) Some({})", error as i32);
    let missing = code(pb::ServerError::TopicNotFound);
    let denied = code(pb::ServerError::AuthorizationError);
    assert_eq!(
        tokio_common,
        vec![
            format!("partitions_for_topic missing: {missing} {MISSING_MESSAGE}"),
            format!(
                "partitions_for_topic busy: {} {BUSY_MESSAGE}",
                code(pb::ServerError::ServiceNotReady)
            ),
            format!("partitioned_producer missing: {missing} {MISSING_MESSAGE}"),
            format!("partitioned_producer open refused: {denied} {DENIED_MESSAGE}"),
            format!("producer missing: {missing} {MISSING_MESSAGE}"),
            format!("producer open refused: {denied} {DENIED_MESSAGE}"),
            format!("partitioned_consumer missing: {missing} {MISSING_MESSAGE}"),
            format!("partitioned_consumer subscribe refused: {denied} {DENIED_MESSAGE}"),
            format!(
                "partitioned send rejected: {} {QUOTA_MESSAGE}",
                code(pb::ServerError::ProducerBlockedQuotaExceededException)
            ),
            format!(
                "partitioned close refused: {} {CLOSE_MESSAGE}",
                code(pb::ServerError::ServiceNotReady)
            ),
        ]
    );
    let shapes = |shape: &str| {
        [
            "partitions_for_topic missing",
            "partitions_for_topic busy",
            "partitioned_producer missing",
            "partitioned_producer open refused",
            "producer missing",
            "producer open refused",
            "partitioned_consumer missing",
            "partitioned_consumer subscribe refused",
            "partitioned send rejected",
            "partitioned close refused",
        ]
        .iter()
        .map(|what| format!("{what}: {shape}"))
        .collect::<Vec<_>>()
    };
    assert_eq!(
        tokio_shapes,
        shapes("client"),
        "tokio keeps its ClientError"
    );
    assert_eq!(
        moonpool_shapes,
        shapes("broker"),
        "moonpool reports PulsarError::Broker"
    );

    // A failure the broker did not report: typed on tokio, stringified with its context on
    // moonpool, and without a code on both.
    assert_eq!(
        tokio_closed,
        "client None client error: connection is closed"
    );
    assert_eq!(
        moonpool_closed,
        "other None engine error: send: connection is closed"
    );

    // The code is what tells a transient refusal from a permanent one (ADR-0080).
    assert!(is_retryable_broker_error(
        OperationKind::PartitionedMetadata,
        pb::ServerError::ServiceNotReady as i32
    ));
    assert!(!is_retryable_broker_error(
        OperationKind::PartitionedMetadata,
        pb::ServerError::TopicNotFound as i32
    ));
    assert!(!is_retryable_broker_error(
        OperationKind::ProducerOpen,
        pb::ServerError::AuthorizationError as i32
    ));
}

/// The lifting and code accessors on shapes no scripted broker reaches: a moonpool terminal
/// failure, a custom engine's error, a synthetic terminal failure and an unknown code.
#[test]
fn engine_error_lifting_and_code_accessors() {
    let failure = TerminalFailure::new(
        TerminalFailureKind::TopicTerminated,
        pb::ServerError::TopicTerminatedError as i32,
        "topic was terminated",
    );
    let lifted = PulsarError::from_engine_error(
        magnetar_runtime_moonpool::ClientError::Terminated(failure.clone()),
    );
    assert!(matches!(&lifted, PulsarError::Terminated(f) if *f == failure));
    assert_eq!(
        lifted.server_error(),
        Some(pb::ServerError::TopicTerminatedError)
    );
    let lifted = PulsarError::from_engine_error(magnetar::runtime_tokio::ClientError::Terminated(
        failure.clone(),
    ));
    assert!(matches!(&lifted, PulsarError::Terminated(f) if *f == failure));
    let lifted = PulsarError::from_moonpool(magnetar_runtime_moonpool::ClientError::PeerClosed);
    assert!(matches!(&lifted, PulsarError::Other(m) if m == "peer closed the connection"));
    assert_eq!(lifted.server_error_code(), None);

    // A custom engine's error has no known type: it is stringified, as before ADR-0162.
    let custom = PulsarError::from_engine_error(std::io::Error::other("custom engine failure"));
    assert!(matches!(&custom, PulsarError::Other(m) if m == "custom engine failure"));
    assert_eq!(custom.server_error_code(), None);

    // A synthetic open timeout is not a broker answer.
    let synthetic = PulsarError::Terminated(TerminalFailure::new(
        TerminalFailureKind::ReattachLimitExceeded,
        -1,
        "producer open timed out",
    ));
    assert_eq!(synthetic.server_error_code(), None);

    // A code this protocol version does not know keeps its raw value.
    let unknown = PulsarError::Broker {
        code: 9_999,
        message: "from the future".to_owned(),
    };
    assert_eq!(unknown.server_error_code(), Some(9_999));
    assert_eq!(unknown.server_error(), None);
    assert_eq!(
        unknown.to_string(),
        "broker error: code=9999 message=from the future"
    );
    assert_eq!(
        PulsarError::Config("no subscription".to_owned()).server_error_code(),
        None
    );
}
