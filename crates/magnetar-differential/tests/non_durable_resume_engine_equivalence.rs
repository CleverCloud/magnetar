// SPDX-License-Identifier: Apache-2.0

//! Both engines, driver and supervisor included, ask the broker for the same positions and hand
//! over the same messages when a non-durable `Exclusive` consumer is attached again (issue #958,
//! ADR-0167).
//!
//! `non_durable_resume_equivalence.rs` compares the state machine behind each engine's shared
//! connection; here the engines run against a broker on a loopback socket.

#[path = "../../magnetar-proto/tests/support/resume_sockets.rs"]
mod resume_sockets;

use bytes::Bytes;
use magnetar_proto::{ConnectionConfig, MessageId, SubscribeRequest};
use magnetar_runtime_moonpool::MoonpoolEngine;
use moonpool_core::TokioProviders;

/// The tokio engine.
struct Tokio {
    consumer: magnetar_runtime_tokio::Consumer,
    _client: magnetar_runtime_tokio::Client,
}

impl resume_sockets::Engine for Tokio {
    async fn subscribe(
        authority: &str,
        config: ConnectionConfig,
        request: SubscribeRequest,
    ) -> Self {
        let url = format!("pulsar://{authority}");
        let client = magnetar_runtime_tokio::Client::connect(&url, config)
            .await
            .expect("connect");
        Self {
            consumer: client.subscribe(request).await.expect("subscribe"),
            _client: client,
        }
    }

    async fn receive(&self) -> Bytes {
        self.consumer.receive().await.expect("receive").payload
    }

    async fn seek(&self, target: MessageId) {
        self.consumer.seek_to_message(target).await.expect("seek");
    }
}

/// The moonpool engine, on the host's sockets and clock.
struct Moonpool {
    consumer: magnetar_runtime_moonpool::Consumer<TokioProviders>,
    _client: magnetar_runtime_moonpool::Client<TokioProviders>,
}

impl resume_sockets::Engine for Moonpool {
    async fn subscribe(
        authority: &str,
        config: ConnectionConfig,
        request: SubscribeRequest,
    ) -> Self {
        let engine = MoonpoolEngine::new(TokioProviders::new());
        let client = magnetar_runtime_moonpool::Client::connect_plain_supervised(
            &engine, authority, config, None, None,
        )
        .await
        .expect("connect");
        Self {
            consumer: client.subscribe(request).await.expect("subscribe"),
            _client: client,
        }
    }

    async fn receive(&self) -> Bytes {
        self.consumer.receive().await.expect("receive").payload
    }

    async fn seek(&self, target: MessageId) {
        self.consumer.seek_to_message(target).await.expect("seek");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn engines_resume_a_non_durable_consumer_alike() {
    let local = tokio::task::LocalSet::new();
    local
        .run_until(async {
            for (tokio, moonpool) in [
                (
                    resume_sockets::reconnect::<Tokio>().await,
                    resume_sockets::reconnect::<Moonpool>().await,
                ),
                (
                    resume_sockets::unload::<Tokio>().await,
                    resume_sockets::unload::<Moonpool>().await,
                ),
                (
                    resume_sockets::awaited_seek_then_reconnect::<Tokio>().await,
                    resume_sockets::awaited_seek_then_reconnect::<Moonpool>().await,
                ),
                (
                    resume_sockets::reconnect_to_older_ledgers::<Tokio>().await,
                    resume_sockets::reconnect_to_older_ledgers::<Moonpool>().await,
                ),
            ] {
                assert_eq!(tokio, moonpool);
            }
        })
        .await;
}
