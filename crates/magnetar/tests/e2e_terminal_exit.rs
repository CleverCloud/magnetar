// SPDX-License-Identifier: Apache-2.0

//! End-to-end coverage for the plain-connection terminal fail-fast
//! (ADR-0055 §1), layer (e) of the ADR-0024 four-layer policy.
//!
//! Pins the production contract that a PLAIN (non-reconnecting) client whose
//! broker connection drops mid-flight surfaces a terminal error on the
//! in-flight op PROMPTLY — instead of parking it forever (the no-progress
//! stall ADR-0055 §1 kills) — AND that a NEW op issued AFTER the connection is
//! already terminal also fast-fails synchronously rather than registering a
//! doomed pending op (ADR-0059). This is the e2e analogue of
//! the tokio + moonpool `terminal_exit.rs` integration tests and the
//! `magnetar-differential` terminal-error equivalence test.
//!
//! ## How a mid-flight outage is forced against a real broker
//!
//! The fixture only hands back the broker's mapped port once it is up, and
//! a `docker stop` mid-test would be slow and racy. Instead we point the
//! client at a local loopback **kill-gate** that splices client↔broker bytes,
//! then drop every spliced connection on demand: after a healthy
//! produce/consume warm-up (proving the path is live), we trigger the gate to
//! tear down its sockets while a `consumer.receive()` is parked. The client's
//! plain driver sees the peer close (read returns 0), runs
//! `Connection::fail_all_pending`, and the in-flight receive resolves with a
//! terminal error rather than hanging.
//!
//! The client uses the default builder — `enable_reconnect` is NOT called, so
//! the supervisor is `None` and the driver takes the plain terminal-exit path.
//!
//! The racing tests (ADR-0165, issue #953) start a burst of subscribes a few
//! milliseconds apart across the kill, on both engines, and require each of
//! them to resolve promptly: one whose lookup was admitted after the driver's
//! terminal sweep used to wait out its operation timeout.
//!
//! Runs as a regular test under `cargo test` (ADR-0046, no `#[ignore]`, no
//! feature gate). Requires Docker + a reachable `apachepulsar/pulsar` image.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use common::container::Container;
use futures_util::future::join_all;
use magnetar::proto::pb::command_subscribe::{InitialPosition, SubType};
use magnetar::{OutgoingMessage, PulsarClient};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;
use uuid::Uuid;

mod common;

use common::pulsar::{Broker, Pulsar, init_tracing};

/// Start a Pulsar 4.x standalone container; return (`broker_host`,
/// `broker_port`, `container_handle`). Dropping the guard stops the broker.
async fn start_pulsar() -> Result<(String, u16, Container), Box<dyn std::error::Error>> {
    init_tracing();
    let broker = Pulsar::new(Broker::Default).start().await?;
    Ok((broker.host, broker.binary_port, broker.container))
}

/// Handle to a kill-gate: a loopback TCP proxy in front of the broker. Call
/// [`KillGate::kill`] to drop every spliced connection (and refuse new ones),
/// forcing a terminal peer close on the client's driver.
struct KillGate {
    /// `host:port` the client dials.
    host_port: String,
    /// Fired by `kill()` — each splice task races it against its copy loops and
    /// returns (closing its sockets) the moment it is notified.
    kill: Arc<Notify>,
    /// Latched so new accepts are refused after a kill.
    killed: Arc<AtomicBool>,
}

impl KillGate {
    /// Drop every live spliced connection and refuse future ones.
    fn kill(&self) {
        self.killed.store(true, Ordering::SeqCst);
        self.kill.notify_waiters();
    }
}

/// Bind a loopback gate that splices client↔broker bytes until [`KillGate::kill`]
/// is called, at which point every spliced connection is torn down.
async fn spawn_kill_gate(
    broker_host: String,
    broker_port: u16,
) -> Result<KillGate, Box<dyn std::error::Error>> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let gate_addr = listener.local_addr()?;
    let kill = Arc::new(Notify::new());
    let killed = Arc::new(AtomicBool::new(false));
    let kill_task = Arc::clone(&kill);
    let killed_task = Arc::clone(&killed);

    tokio::spawn(async move {
        loop {
            let Ok((inbound, _peer)) = listener.accept().await else {
                return;
            };
            if killed_task.load(Ordering::SeqCst) {
                // Gate killed — drop the inbound socket immediately.
                drop(inbound);
                continue;
            }
            let host = broker_host.clone();
            let kill = Arc::clone(&kill_task);
            tokio::spawn(async move {
                let Ok(outbound) = TcpStream::connect((host.as_str(), broker_port)).await else {
                    return;
                };
                let (mut ri, mut wi) = inbound.into_split();
                let (mut ro, mut wo) = outbound.into_split();
                let c2b = tokio::io::copy(&mut ri, &mut wo);
                let b2c = tokio::io::copy(&mut ro, &mut wi);
                // Race the splice against the kill signal: a kill returns
                // immediately, dropping all four halves → both peers see EOF.
                tokio::select! {
                    _ = c2b => {}
                    _ = b2c => {}
                    () = kill.notified() => {}
                }
            });
        }
    });

    Ok(KillGate {
        host_port: format!("{}:{}", gate_addr.ip(), gate_addr.port()),
        kill,
        killed,
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn e2e_plain_client_in_flight_op_fails_fast_on_outage()
-> Result<(), Box<dyn std::error::Error>> {
    let (broker_host, broker_port, _container) = start_pulsar().await?;
    let gate = spawn_kill_gate(broker_host, broker_port).await?;
    let service_url = format!("pulsar://{}", gate.host_port);

    // PLAIN client: no `enable_reconnect`, so the supervisor is None and the
    // driver takes the terminal-exit path on a drop (ADR-0055 §1).
    let client = tokio::time::timeout(
        Duration::from_secs(40),
        PulsarClient::builder().service_url(service_url).build(),
    )
    .await
    .expect("client build must not exceed the test guard")
    .expect("plain client must connect through the live gate");

    let suffix = Uuid::new_v4().simple().to_string();
    let topic = format!("persistent://public/default/magnetar-e2e-terminal-exit-{suffix}");
    let subscription = format!("magnetar-e2e-terminal-exit-{suffix}");
    let producer = client.producer(&topic).create().await?;
    let consumer = client
        .consumer(&topic)
        .subscription(&subscription)
        .subscription_type(SubType::Exclusive)
        .initial_position(InitialPosition::Earliest)
        .subscribe()
        .await?;

    // Healthy warm-up: prove the spliced path is live end-to-end before we
    // kill it, so the terminal error below is unambiguously the outage.
    producer
        .send(OutgoingMessage::with_payload(b"before-outage".to_vec()).into())
        .await?;
    let warm = consumer.receive().await?;
    assert_eq!(warm.payload.to_vec(), b"before-outage".to_vec());
    consumer.ack(warm.message_id).await?;

    // Park an in-flight receive (no message pending), then KILL the gate so
    // the broker connection drops under the parked future. The plain driver
    // runs `fail_all_pending`; the receive must resolve with a terminal error
    // PROMPTLY — the timeout below is the no-hang guard, the regression this
    // test exists to catch.
    let recv_fut = consumer.receive();
    // Give the receive a beat to register its waker, then force the outage.
    tokio::time::sleep(Duration::from_millis(200)).await;
    gate.kill();

    let recv_res = tokio::time::timeout(Duration::from_secs(15), recv_fut)
        .await
        .expect("in-flight receive must resolve PROMPTLY after the outage, not hang");
    assert!(
        recv_res.is_err(),
        "the in-flight receive must surface a terminal error on the outage, got Ok({:?})",
        recv_res.ok().map(|m| m.message_id),
    );

    // The public liveness predicate is an observation of the driver-side state;
    // keep the assertion bounded so the test checks the eventual terminal state
    // without racing the socket teardown notification across tasks.
    tokio::time::timeout(Duration::from_secs(5), async {
        while client.is_connected() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("connection must be down after the outage");

    // ADR-0059: a NEW op issued AFTER the connection is
    // already terminal must fast-fail SYNCHRONOUSLY rather than register a
    // doomed pending op. `fail_all_pending` flipped the producer slot `closed`
    // and the plain driver latched `no_driver` on its terminal exit, so a fresh
    // `producer.send()` resolves with a terminal error PROMPTLY — the timeout is
    // the no-hang guard. (The earlier in-flight contract covered the op parked
    // AT the drop; this covers the op issued AFTER it.)
    let send_after = tokio::time::timeout(
        Duration::from_secs(15),
        producer.send(OutgoingMessage::with_payload(b"after-outage".to_vec()).into()),
    )
    .await
    .expect("a post-terminal send must fast-fail PROMPTLY, not hang");
    assert!(
        send_after.is_err(),
        "a send issued after the terminal drop must surface a terminal error, got Ok({:?})",
        send_after.ok(),
    );

    Ok(())
}

/// Subscribes launched around the outage by each racing test.
const RACERS: u32 = 16;
/// Spacing between two racers' starts: with the outage at [`RACE_KILL_AT`],
/// the first racers run while the gate is live and the last ones after it died.
const RACE_STAGGER: Duration = Duration::from_millis(3);
/// When the racing tests kill the gate, counted from the first racer's start.
const RACE_KILL_AT: Duration = Duration::from_millis(20);
/// Operation timeout of the racing clients. Before ADR-0165 a subscribe whose
/// lookup was admitted behind the driver's terminal sweep waited out this
/// deadline (issue #953). It sits far above [`RACE_BOUND`], so such a wait
/// fails the test instead of passing late.
const RACE_OPERATION_TIMEOUT: Duration = Duration::from_mins(2);
/// How long every racing subscribe may take to resolve. Each one either
/// completes before the outage or fails with a terminal error once its
/// connection is gone; none may wait for its operation deadline.
const RACE_BOUND: Duration = Duration::from_secs(20);

/// Assert the outcome of a race: every subscribe resolved within
/// [`RACE_BOUND`], and at least one failed, so the outage really happened while
/// subscribes were in flight.
fn assert_race_resolved<T, E: std::fmt::Debug>(
    results: &[Result<Result<T, E>, tokio::time::error::Elapsed>],
) {
    for (racer, result) in results.iter().enumerate() {
        assert!(
            result.is_ok(),
            "racing subscribe #{racer} did not resolve within {RACE_BOUND:?} of the outage: it \
             waited for its {RACE_OPERATION_TIMEOUT:?} operation timeout instead of failing fast \
             (ADR-0165)",
        );
    }
    assert!(
        results.iter().any(|result| matches!(result, Ok(Err(_)))),
        "the subscribes issued after the outage must fail, so at least one racer must have \
         raced it",
    );
}

/// ADR-0165 (issue #953): subscribes issued around an outage of a plain
/// connection all resolve promptly. The plain driver answers what is pending
/// when it exits and only then latches `no_driver`, so a subscribe can admit
/// its lookup between the two; before ADR-0165 that lookup waited out the
/// operation timeout. The racers start a few milliseconds apart across the
/// kill so that some are mid-lookup when the driver exits. The window is too
/// narrow to hit on every run: the proto and engine tests pin it
/// deterministically, this test pins the contract against a real broker.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn e2e_plain_client_subscribes_racing_an_outage_fail_fast()
-> Result<(), Box<dyn std::error::Error>> {
    let (broker_host, broker_port, _container) = start_pulsar().await?;
    let gate = spawn_kill_gate(broker_host, broker_port).await?;
    let client = tokio::time::timeout(
        Duration::from_secs(40),
        PulsarClient::builder()
            .service_url(format!("pulsar://{}", gate.host_port))
            .operation_timeout(RACE_OPERATION_TIMEOUT)
            .build(),
    )
    .await
    .expect("client build must not exceed the test guard")
    .expect("plain client must connect through the live gate");

    let suffix = Uuid::new_v4().simple().to_string();
    let subscription = format!("magnetar-e2e-terminal-race-{suffix}");
    // Healthy warm-up: one subscribe proves the spliced path is live.
    client
        .consumer(format!(
            "persistent://public/default/magnetar-e2e-terminal-race-{suffix}-warm"
        ))
        .subscription(&subscription)
        .subscribe()
        .await?;

    let client = &client;
    let subscription = subscription.as_str();
    let suffix = suffix.as_str();
    let racers = (0..RACERS).map(|racer| async move {
        tokio::time::sleep(RACE_STAGGER * racer).await;
        tokio::time::timeout(
            RACE_BOUND,
            client
                .consumer(format!(
                    "persistent://public/default/magnetar-e2e-terminal-race-{suffix}-{racer}"
                ))
                .subscription(subscription)
                .subscribe(),
        )
        .await
    });
    let kill = async {
        tokio::time::sleep(RACE_KILL_AT).await;
        gate.kill();
    };
    let (results, ()) = tokio::join!(join_all(racers), kill);
    assert_race_resolved(&results);
    Ok(())
}

/// The Moonpool engine's twin of
/// [`e2e_plain_client_subscribes_racing_an_outage_fail_fast`], through its
/// runtime client. `connect_plain_supervised` with no supervisor configured
/// keeps the plain terminal exit and adds the connection pool, which the
/// broker's proxied lookup answers through the gate need; `connect_plain` has
/// no pool and refuses them.
#[cfg(feature = "moonpool")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn e2e_plain_client_subscribes_racing_an_outage_fail_fast_moonpool()
-> Result<(), Box<dyn std::error::Error>> {
    use magnetar::proto::{ConnectionConfig, SubscribeRequest};
    use magnetar::runtime_moonpool::{Client, MoonpoolEngine};
    use moonpool_core::TokioProviders;

    let (broker_host, broker_port, _container) = start_pulsar().await?;
    let gate = spawn_kill_gate(broker_host, broker_port).await?;
    let client = tokio::time::timeout(
        Duration::from_secs(40),
        Client::connect_plain_supervised(
            &MoonpoolEngine::new(TokioProviders::new()),
            &gate.host_port,
            ConnectionConfig {
                operation_timeout: RACE_OPERATION_TIMEOUT,
                ..Default::default()
            },
            None,
            None,
        ),
    )
    .await
    .expect("client connect must not exceed the test guard")
    .expect("plain client must connect through the live gate");

    let suffix = Uuid::new_v4().simple().to_string();
    let request = |topic: String| SubscribeRequest {
        topic,
        subscription: format!("magnetar-e2e-terminal-race-{suffix}"),
        receiver_queue_size: 16,
        durable: true,
        ..Default::default()
    };
    // Healthy warm-up: one subscribe proves the spliced path is live.
    client
        .subscribe(request(format!(
            "persistent://public/default/magnetar-e2e-terminal-race-{suffix}-warm"
        )))
        .await?;

    let client = &client;
    let request = &request;
    let suffix = suffix.as_str();
    let racers = (0..RACERS).map(|racer| async move {
        tokio::time::sleep(RACE_STAGGER * racer).await;
        tokio::time::timeout(
            RACE_BOUND,
            client.subscribe(request(format!(
                "persistent://public/default/magnetar-e2e-terminal-race-{suffix}-{racer}"
            ))),
        )
        .await
    });
    let kill = async {
        tokio::time::sleep(RACE_KILL_AT).await;
        gate.kill();
    };
    let (results, ()) = tokio::join!(join_all(racers), kill);
    assert_race_resolved(&results);
    Ok(())
}

/// Errors the send races collect after the outage before they stop.
const SEND_RACE_ERRORS: usize = 32;
/// Sends the producer completes before the send races kill the gate, so the
/// outage lands on a live path, while a later send is in flight.
const SEND_RACE_WARM: usize = 3;

/// Kill the gate once the producer has completed [`SEND_RACE_WARM`] sends: a
/// fixed delay is not enough, a single receipt can take longer than
/// [`RACE_KILL_AT`] on a cold broker.
async fn kill_after_warm_sends(gate: &KillGate, sent: &AtomicUsize) {
    while sent.load(Ordering::SeqCst) < SEND_RACE_WARM {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    gate.kill();
}

/// Assert the outcome of a send race: every send issued after the outage, the
/// in-flight one and those issued right behind it alike, failed with
/// `PeerClosed`.
fn assert_sends_peer_closed<E: std::fmt::Debug>(errors: &[E], is_peer_closed: impl Fn(&E) -> bool) {
    assert_eq!(errors.len(), SEND_RACE_ERRORS);
    for (send, error) in errors.iter().enumerate() {
        assert!(
            is_peer_closed(error),
            "send #{send} after the outage must fail with PeerClosed (ADR-0166), got {error:?}",
        );
    }
}

/// ADR-0166 (issue #956): a producer sending back to back across an outage of
/// a plain connection sees every post-outage send fail with `PeerClosed`. The
/// driver's terminal sweep wakes the in-flight send before it latches
/// `no_driver`, so the next send can be issued in between; before ADR-0166 it
/// failed with the user-close `Closed`. Like the subscribe race, the window is
/// too narrow to hit on every run: the proto, engine and differential tests
/// pin it deterministically, this test pins the contract against a real
/// broker.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn e2e_plain_client_sends_racing_an_outage_are_peer_closed()
-> Result<(), Box<dyn std::error::Error>> {
    use magnetar::runtime_tokio::ClientError;

    let (broker_host, broker_port, _container) = start_pulsar().await?;
    let gate = spawn_kill_gate(broker_host, broker_port).await?;
    let client = tokio::time::timeout(
        Duration::from_secs(40),
        PulsarClient::builder()
            .service_url(format!("pulsar://{}", gate.host_port))
            .build(),
    )
    .await
    .expect("client build must not exceed the test guard")
    .expect("plain client must connect through the live gate");

    let suffix = Uuid::new_v4().simple().to_string();
    let producer = client
        .producer(format!(
            "persistent://public/default/magnetar-e2e-terminal-send-race-{suffix}"
        ))
        .create()
        .await?;
    // Healthy warm-up: one send proves the spliced path is live.
    producer
        .send(OutgoingMessage::with_payload(b"before-outage".to_vec()).into())
        .await?;

    let sent = AtomicUsize::new(0);
    let sender = async {
        let mut errors = Vec::new();
        while errors.len() < SEND_RACE_ERRORS {
            match producer
                .send(OutgoingMessage::with_payload(b"racing".to_vec()).into())
                .await
            {
                Ok(_) => {
                    sent.fetch_add(1, Ordering::SeqCst);
                }
                Err(error) => errors.push(error),
            }
        }
        errors
    };
    let (errors, ()) = tokio::time::timeout(RACE_BOUND, async {
        tokio::join!(sender, kill_after_warm_sends(&gate, &sent))
    })
    .await
    .expect("every send must resolve promptly across the outage");
    assert_sends_peer_closed(&errors, |error| matches!(error, ClientError::PeerClosed));
    Ok(())
}

/// The Moonpool engine's twin of
/// [`e2e_plain_client_sends_racing_an_outage_are_peer_closed`], through its
/// runtime client, connected like
/// [`e2e_plain_client_subscribes_racing_an_outage_fail_fast_moonpool`].
#[cfg(feature = "moonpool")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn e2e_plain_client_sends_racing_an_outage_are_peer_closed_moonpool()
-> Result<(), Box<dyn std::error::Error>> {
    use magnetar::proto::{ConnectionConfig, CreateProducerRequest};
    use magnetar::runtime_moonpool::{Client, ClientError, MoonpoolEngine};
    use moonpool_core::TokioProviders;

    let (broker_host, broker_port, _container) = start_pulsar().await?;
    let gate = spawn_kill_gate(broker_host, broker_port).await?;
    let client = tokio::time::timeout(
        Duration::from_secs(40),
        Client::connect_plain_supervised(
            &MoonpoolEngine::new(TokioProviders::new()),
            &gate.host_port,
            ConnectionConfig::default(),
            None,
            None,
        ),
    )
    .await
    .expect("client connect must not exceed the test guard")
    .expect("plain client must connect through the live gate");

    let suffix = Uuid::new_v4().simple().to_string();
    let producer = client
        .open_producer(CreateProducerRequest {
            topic: format!("persistent://public/default/magnetar-e2e-terminal-send-race-{suffix}"),
            ..Default::default()
        })
        .await?;
    // Healthy warm-up: one send proves the spliced path is live.
    producer
        .send(OutgoingMessage::with_payload(b"before-outage".to_vec()).into())
        .await?;

    let sent = AtomicUsize::new(0);
    let sender = async {
        let mut errors = Vec::new();
        while errors.len() < SEND_RACE_ERRORS {
            match producer
                .send(OutgoingMessage::with_payload(b"racing".to_vec()).into())
                .await
            {
                Ok(_) => {
                    sent.fetch_add(1, Ordering::SeqCst);
                }
                Err(error) => errors.push(error),
            }
        }
        errors
    };
    let (errors, ()) = tokio::time::timeout(RACE_BOUND, async {
        tokio::join!(sender, kill_after_warm_sends(&gate, &sent))
    })
    .await
    .expect("every send must resolve promptly across the outage");
    assert_sends_peer_closed(&errors, |error| matches!(error, ClientError::PeerClosed));
    Ok(())
}
