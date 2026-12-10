// SPDX-License-Identifier: Apache-2.0

//! Issue #945 (ADR-0163): each per-partition child consumer keeps its own `start_message_id`
//! across a reconnect.
//!
//! The façade's partitioned and multi-topics consumers subscribe one child per
//! `<topic>-partition-<n>` with that partition's start id and rely on the runtime to re-send it on
//! the re-subscribe after a reconnect, exactly as for a single-topic consumer: a non-durable
//! child sends its own id again, a durable child that was attached sends none (the broker keeps
//! its cursor).
//!
//! Layer (c) of the ADR-0024 test policy, over a supervised client on `TokioProviders` and a
//! loopback broker that records every `CommandSubscribe`, then severs the session. Mirrors
//! `magnetar-runtime-tokio/tests/partition_start_message_id.rs` (layer (b)); the façade's
//! cross-engine equivalence is
//! `magnetar-differential/tests/facade_partition_start_id_equivalence.rs`.

#![forbid(unsafe_code)]

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bytes::BytesMut;
use common::HANG_GUARD;
use magnetar_proto::{
    ConnectionConfig, MessageId, SubscribeRequest, SupervisorConfig, encode_command, pb,
};
use magnetar_runtime_moonpool::{Client, MoonpoolEngine};
use moonpool_core::TokioProviders;
use parking_lot::Mutex;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::Notify;

const TOPIC: &str = "persistent://public/default/partition-start-945";

#[derive(Default)]
struct Script {
    sessions: AtomicUsize,
    severed: AtomicUsize,
    sever: Notify,
    /// `(session, "topic start")` per `CommandSubscribe`.
    subscribes: Mutex<Vec<(usize, String)>>,
}

impl Script {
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
                server_version: "magnetar-partition-start".to_owned(),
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
        Ok(Type::Subscribe) => {
            let Some(s) = &cmd.subscribe else { return };
            script.subscribes.lock().push((
                session,
                format!(
                    "{} {}",
                    s.topic.trim_start_matches(TOPIC),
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

async fn serve(listener: TcpListener, script: Arc<Script>) {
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

fn id(entry: u64, partition: i32) -> MessageId {
    MessageId {
        ledger_id: 7,
        entry_id: entry,
        partition,
        batch_index: -1,
        batch_size: -1,
    }
}

fn child(partition: u32, durable: bool, start: MessageId) -> SubscribeRequest {
    SubscribeRequest {
        topic: format!("{TOPIC}-partition-{partition}"),
        subscription: "partition-start-945".to_owned(),
        sub_type: pb::command_subscribe::SubType::Shared,
        durable,
        start_message_id: Some(start),
        ..Default::default()
    }
}

/// Non-durable children re-send their own partition's start id after a reconnect; a durable,
/// attached child re-subscribes without one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn per_partition_children_resubscribe_with_their_own_start_ids() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("local_addr").to_string();
    let script = Arc::new(Script::default());
    tokio::spawn(serve(listener, Arc::clone(&script)));

    let config = ConnectionConfig {
        supervisor: Some(SupervisorConfig {
            initial_backoff: Duration::from_millis(20),
            max_backoff: Duration::from_millis(100),
            ..Default::default()
        }),
        ..Default::default()
    };
    let engine = MoonpoolEngine::new(TokioProviders::new());
    let client = tokio::time::timeout(
        HANG_GUARD,
        Client::connect_plain_supervised(&engine, &addr, config, None, None),
    )
    .await
    .expect("connect did not hang")
    .expect("connect");
    let mut consumers = Vec::new();
    for req in [
        child(0, false, id(3, 0)),
        child(1, false, MessageId::EARLIEST),
        child(2, true, id(5, 2)),
    ] {
        consumers.push(
            tokio::time::timeout(HANG_GUARD, client.subscribe(req))
                .await
                .expect("subscribe did not hang")
                .expect("subscribe"),
        );
    }

    let first = vec![
        format!("-partition-0 {}", start(Some(&id(3, 0).to_pb()))),
        format!("-partition-1 {}", start(Some(&MessageId::EARLIEST.to_pb()))),
        format!("-partition-2 {}", start(Some(&id(5, 2).to_pb()))),
    ];
    assert_eq!(script.subscribes(1), first, "first subscribes");

    script.severed.fetch_add(1, Ordering::SeqCst);
    script.sever.notify_waiters();
    tokio::time::timeout(HANG_GUARD, async {
        while script.subscribes(2).len() < 3 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("every child re-subscribed after the reconnect");
    assert_eq!(
        script.subscribes(2),
        vec![
            first[0].clone(),
            first[1].clone(),
            "-partition-2 none".to_owned()
        ],
        "re-subscribes"
    );
    drop(consumers);
    client.close().await;
}
