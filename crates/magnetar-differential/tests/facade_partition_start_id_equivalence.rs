// SPDX-License-Identifier: Apache-2.0

//! ADR-0024 layer (d) for issue #945 (ADR-0163): the partitioned and multi-topics consumers send
//! each child the `start_message_id` of its own partition, on the first subscribe and on every
//! re-subscribe after a reconnect, on both engines.
//!
//! `PartitionedConsumerBuilder::start_message_id` routes an id naming partition `p` to
//! `<topic>-partition-<p>` only and a sentinel (a negative partition) to every partition without
//! its own id; on a non-partitioned topic it forwards the id as-is, and an id naming a partition
//! the topic does not have fails the subscribe before any partition subscribes.
//! `MultiTopicsConsumerBuilder::topic_start_message_id` keys the same rule to a topic, and
//! `start_message_id` there applies to every child with no keyed id.
//!
//! A scripted loopback broker records every `CommandSubscribe` with its session, then severs the
//! session; the reconnect supervisor re-subscribes every child, which re-sends its start id unless
//! its subscription is durable and already attached (the broker keeps that cursor), exactly as a
//! single-topic consumer does. The same façade scenario runs over a tokio-engine and a
//! moonpool-engine `PulsarClient`; both must send the same commands. Running from
//! `magnetar-differential` puts the façade lines inside the Moonpool coverage domain (ADR-0120,
//! ADR-0121).

#![allow(clippy::too_many_lines)]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bytes::BytesMut;
use magnetar::{MoonpoolEngine, PulsarClient, PulsarError};
use magnetar_differential::HANG_GUARD;
use magnetar_proto::{ConnectionConfig, MessageId, SupervisorConfig, encode_command, pb};
use moonpool_core::TokioProviders;
use parking_lot::Mutex;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::Notify;

const NS: &str = "persistent://public/default/";
/// Three partitions; non-durable subscription.
const P3: &str = "persistent://public/default/start-945-p3";
/// Two partitions; durable subscription.
const P2: &str = "persistent://public/default/start-945-p2";
/// Not partitioned.
const PLAIN: &str = "persistent://public/default/start-945-plain";
/// Not partitioned; listed in the multi-topics consumer.
const PLAIN2: &str = "persistent://public/default/start-945-plain2";
/// Two partitions; listed partition by partition in the multi-topics consumer.
const MULTI: &str = "persistent://public/default/start-945-multi";

/// Children open after the scenario's subscribes: 4 (`P3`, one added) + 2 (`P2`) + 1 (`PLAIN`) +
/// 4 (multi-topics).
const OPEN_CHILDREN: usize = 11;

fn id(entry: u64, partition: i32) -> MessageId {
    MessageId {
        ledger_id: 7,
        entry_id: entry,
        partition,
        batch_index: -1,
        batch_size: -1,
    }
}

#[derive(Default)]
struct Script {
    sessions: AtomicUsize,
    severed: AtomicUsize,
    sever: Notify,
    subscribes: Mutex<Vec<(usize, String)>>,
}

impl Script {
    fn sever(&self) {
        self.severed.fetch_add(1, Ordering::SeqCst);
        self.sever.notify_waiters();
    }

    fn subscribes(&self, session: usize) -> Vec<String> {
        let mut lines: Vec<String> = self
            .subscribes
            .lock()
            .iter()
            .filter(|(s, _)| *s == session)
            .map(|(_, line)| line.clone())
            .collect();
        lines.sort();
        lines
    }
}

fn start(id: Option<&pb::MessageIdData>) -> String {
    id.map_or_else(
        || "none".to_owned(),
        |id| format!("{}:{}:{:?}", id.ledger_id, id.entry_id, id.partition),
    )
}

/// One expected subscribe line, as [`answer`] records it.
fn line(subscription: &str, topic: &str, start_id: Option<MessageId>) -> String {
    format!(
        "{subscription} {} {}",
        topic.trim_start_matches(NS),
        start(start_id.map(MessageId::to_pb).as_ref())
    )
}

async fn serve(listener: tokio::net::TcpListener, script: Arc<Script>) {
    while let Ok((mut stream, _)) = listener.accept().await {
        let script = Arc::clone(&script);
        tokio::spawn(async move {
            let session = script.sessions.fetch_add(1, Ordering::SeqCst) + 1;
            let severed = script.severed.load(Ordering::SeqCst);
            let mut read_buf = BytesMut::with_capacity(64 * 1024);
            let mut out = BytesMut::with_capacity(64 * 1024);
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
                    answer(&frame.command, session, &script, &mut out);
                }
                if !out.is_empty() {
                    if stream.write_all(&out).await.is_err() {
                        return;
                    }
                    out.clear();
                }
                let notified = script.sever.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if script.severed.load(Ordering::SeqCst) != severed {
                    return;
                }
                tokio::select! {
                    read = stream.read_buf(&mut read_buf) => match read {
                        Ok(0) | Err(_) => return,
                        Ok(_) => {}
                    },
                    () = &mut notified => return,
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

fn success(request_id: u64) -> pb::BaseCommand {
    command(pb::base_command::Type::Success, |c| {
        c.success = Some(pb::CommandSuccess {
            request_id,
            schema: None,
        });
    })
}

fn answer(cmd: &pb::BaseCommand, session: usize, script: &Script, out: &mut BytesMut) {
    use pb::base_command::Type;
    let answer = match Type::try_from(cmd.r#type) {
        Ok(Type::Connect) => command(Type::Connected, |c| {
            c.connected = Some(pb::CommandConnected {
                server_version: "magnetar-start-945".to_owned(),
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
            let Some(m) = &cmd.partition_metadata else {
                return;
            };
            let partitions = match m.topic.as_str() {
                P3 => 3,
                P2 | MULTI => 2,
                _ => 0,
            };
            command(Type::PartitionedMetadataResponse, |c| {
                c.partition_metadata_response = Some(pb::CommandPartitionedTopicMetadataResponse {
                    partitions: Some(partitions),
                    request_id: m.request_id,
                    response: Some(
                        pb::command_partitioned_topic_metadata_response::LookupType::Success as i32,
                    ),
                    error: None,
                    message: None,
                });
            })
        }
        Ok(Type::Subscribe) => {
            let Some(s) = &cmd.subscribe else { return };
            script.subscribes.lock().push((
                session,
                format!(
                    "{} {} {}",
                    s.subscription,
                    s.topic.trim_start_matches(NS),
                    start(s.start_message_id.as_ref())
                ),
            ));
            success(s.request_id)
        }
        Ok(Type::CloseConsumer) => match &cmd.close_consumer {
            Some(c) => success(c.request_id),
            None => return,
        },
        _ => return,
    };
    let _ = encode_command(out, &answer);
}

fn supervisor() -> SupervisorConfig {
    SupervisorConfig {
        initial_backoff: Duration::from_millis(20),
        max_backoff: Duration::from_millis(100),
        ..Default::default()
    }
}

async fn broker() -> (String, Arc<Script>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("broker bind");
    let addr = listener.local_addr().expect("local_addr").to_string();
    let script = Arc::new(Script::default());
    tokio::spawn(serve(listener, Arc::clone(&script)));
    (addr, script)
}

fn config_error<T>(what: &str, outcome: Result<T, PulsarError>) -> String {
    match outcome {
        Err(PulsarError::Config(message)) => format!("{what}: {message}"),
        Err(other) => panic!("{what}: expected a Config error, got {other}"),
        Ok(_) => panic!("{what}: expected a Config error, got a consumer"),
    }
}

/// The façade scenario, shared by both engines. Returns `(first session, re-subscribes, errors)`.
macro_rules! scenario {
    ($client:expr, $script:expr) => {{
        let client = $client;
        let script: Arc<Script> = $script;
        let mut errors = Vec::new();

        // A partition id and a sentinel: partition 1 resumes from its id, the others from the
        // sentinel, including a partition added after the topic grew.
        let p3 = client
            .partitioned_consumer(P3)
            .subscription("np")
            .durable(false)
            .start_message_id(id(3, 1))
            .start_message_id(MessageId::EARLIEST)
            .subscribe()
            .await
            .expect("partitioned consumer on P3");
        p3.add_topic(&client, format!("{P3}-partition-3"))
            .await
            .expect("add the grown partition");
        // Durable: the first subscribe carries the id, a re-subscribe defers to the broker.
        let p2 = client
            .partitioned_consumer(P2)
            .subscription("d")
            .start_message_id(id(5, 0))
            .subscribe()
            .await
            .expect("partitioned consumer on P2");
        // Not partitioned: forwarded as-is.
        let plain = client
            .partitioned_consumer(PLAIN)
            .subscription("plain")
            .durable(false)
            .start_message_id(id(6, -1))
            .subscribe()
            .await
            .expect("partitioned consumer on a non-partitioned topic");
        errors.push(config_error(
            "partition out of range",
            client
                .partitioned_consumer(P2)
                .subscription("x")
                .start_message_id(id(8, 2))
                .subscribe()
                .await,
        ));

        let multi = client
            .multi_topics_consumer()
            .topics([
                PLAIN2.to_owned(),
                format!("{MULTI}-partition-0"),
                format!("{MULTI}-partition-1"),
                // Not a partition of `MULTI` (no numeric index): no keyed id reaches it.
                format!("{MULTI}-partition-x"),
            ])
            .subscription("m")
            .durable(false)
            .start_message_id(MessageId::LATEST)
            .topic_start_message_id(MULTI, id(9, 1))
            .topic_start_message_id(PLAIN2, id(10, -1))
            .subscribe()
            .await
            .expect("multi-topics consumer");
        errors.push(config_error(
            "multi all-topics partition id",
            client
                .multi_topics_consumer()
                .topic(PLAIN2)
                .subscription("x")
                .start_message_id(id(11, 0))
                .subscribe()
                .await,
        ));
        errors.push(config_error(
            "multi unknown topic",
            client
                .multi_topics_consumer()
                .topic(PLAIN2)
                .subscription("x")
                .topic_start_message_id(MULTI, MessageId::EARLIEST)
                .subscribe()
                .await,
        ));

        let first = script.subscribes(1);
        script.sever();
        tokio::time::timeout(HANG_GUARD, async {
            while script.subscribes(2).len() < OPEN_CHILDREN {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("every child re-subscribed after the reconnect");
        let resubscribed = script.subscribes(2);
        drop((p3, p2, plain, multi));
        client.close().await;
        (first, resubscribed, errors)
    }};
}

async fn tokio_leg() -> (Vec<String>, Vec<String>, Vec<String>) {
    let (addr, script) = broker().await;
    let client = PulsarClient::builder()
        .service_url(format!("pulsar://{addr}"))
        .enable_reconnect(supervisor())
        .build()
        .await
        .expect("connect tokio facade");
    scenario!(client, script)
}

async fn moonpool_leg() -> (Vec<String>, Vec<String>, Vec<String>) {
    let (addr, script) = broker().await;
    let engine = magnetar_runtime_moonpool::MoonpoolEngine::new(TokioProviders::new());
    let runtime_client = magnetar_runtime_moonpool::Client::connect_plain_supervised(
        &engine,
        &addr,
        ConnectionConfig {
            supervisor: Some(supervisor()),
            ..Default::default()
        },
        None,
        None,
    )
    .await
    .expect("connect moonpool runtime client");
    let client =
        PulsarClient::<MoonpoolEngine<TokioProviders>>::from_runtime_client(runtime_client);
    scenario!(client, script)
}

/// Each partition's subscribe, and its re-subscribe after a reconnect, carries the start id of its
/// own partition on both engines; an id no subscribed topic would carry fails before any subscribe.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn partitioned_and_multi_topics_start_ids_reach_their_partition() {
    let tokio_outcome = tokio::time::timeout(HANG_GUARD, tokio_leg())
        .await
        .expect("tokio leg did not hang");
    let moonpool_outcome = tokio::time::timeout(HANG_GUARD, moonpool_leg())
        .await
        .expect("moonpool leg did not hang");
    assert_eq!(
        tokio_outcome, moonpool_outcome,
        "both engines send the same subscribes"
    );
    let (first, resubscribed, errors) = tokio_outcome;

    let p = |base: &str, n: u32| format!("{base}-partition-{n}");
    let mut expected_first = vec![
        line("np", &p(P3, 0), Some(MessageId::EARLIEST)),
        line("np", &p(P3, 1), Some(id(3, 1))),
        line("np", &p(P3, 2), Some(MessageId::EARLIEST)),
        line("np", &p(P3, 3), Some(MessageId::EARLIEST)),
        line("d", &p(P2, 0), Some(id(5, 0))),
        line("d", &p(P2, 1), None),
        line("plain", PLAIN, Some(id(6, -1))),
        line("m", PLAIN2, Some(id(10, -1))),
        line("m", &p(MULTI, 0), Some(MessageId::LATEST)),
        line("m", &p(MULTI, 1), Some(id(9, 1))),
        line(
            "m",
            &format!("{MULTI}-partition-x"),
            Some(MessageId::LATEST),
        ),
    ];
    expected_first.sort();
    assert_eq!(first, expected_first, "first subscribes");

    // A durable, attached subscription re-subscribes without a start id; every other child sends
    // its own again.
    let mut expected_resubscribed: Vec<String> = expected_first
        .iter()
        .map(|l| {
            if l.starts_with("d ") {
                format!("{} none", l.rsplit_once(' ').expect("three fields").0)
            } else {
                l.clone()
            }
        })
        .collect();
    expected_resubscribed.sort();
    assert_eq!(resubscribed, expected_resubscribed, "re-subscribes");

    assert_eq!(
        errors,
        vec![
            format!(
                "partition out of range: start_message_id names partition 2 of `{P2}`, but \
                 neither `{P2}` nor `{P2}-partition-2` is a subscribed topic"
            ),
            "multi all-topics partition id: start_message_id names partition 0 but no topic: \
             key it to its topic with topic_start_message_id(topic, id)"
                .to_owned(),
            format!(
                "multi unknown topic: start_message_id for `{MULTI}` matches none of the \
                 subscribed topics"
            ),
        ]
    );
}
