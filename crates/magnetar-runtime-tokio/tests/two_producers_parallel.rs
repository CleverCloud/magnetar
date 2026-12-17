// SPDX-License-Identifier: Apache-2.0

//! ADR-0038 Phase 3 — proves that `Producer::send` on the tokio engine
//! does NOT take the global `ConnectionShared.inner` mutex. Layer (b) of
//! the ADR-0024 four-layer test policy.
//!
//! The test acquires `shared.inner.lock()` from the test thread and
//! holds it while a separate thread drives `Producer::send` on a producer
//! whose slot was captured earlier. Pre-Phase-3 this would deadlock
//! (or sit in `lock()` until the test thread releases the global
//! mutex). Post-Phase-3 the send completes because it only touches the
//! per-slot mutex.

use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use magnetar_proto::producer::OutgoingMessage;
use magnetar_proto::{ConnectionConfig, CreateProducerRequest, pb};
use magnetar_runtime_tokio::ConnectionShared;

mod common;
use common::handshake_response_bytes;

/// Bring a `ConnectionShared` to `Connected` so `create_producer` runs
/// cleanly.
fn handshake_complete_shared() -> Arc<ConnectionShared> {
    let shared = ConnectionShared::new(ConnectionConfig::default());
    {
        let mut conn = shared.inner.lock();
        conn.begin_handshake().expect("handshake");
        conn.handle_bytes(Instant::now(), &handshake_response_bytes())
            .expect("connected");
    }
    shared
}

/// Capture the per-slot Arc for a producer the test just registered.
fn producer_slot_for(
    shared: &Arc<ConnectionShared>,
    handle: magnetar_proto::ProducerHandle,
) -> Arc<magnetar_proto::ProducerSlot> {
    shared
        .inner
        .lock()
        .producer(handle)
        .cloned()
        .expect("producer slot must exist")
}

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

/// Backstop for [`producer_send_does_not_take_global_connection_lock`]: how
/// long the send may stay unfinished while the test holds the global mutex. It
/// fires only on a regression, when the send waits for that mutex; a passing
/// run sees the send finish while the mutex is still held, however late either
/// thread is scheduled.
const SEND_BACKSTOP: Duration = Duration::from_mins(1);

/// While the test thread holds the global `ConnectionShared.inner` mutex, a
/// `ProducerSlot::queue_send` on another thread completes. The mutex stays
/// held until the send has finished, so a send that took it could only finish
/// after the release, and the verdict does not depend on how long either thread
/// waits to be scheduled. Issues #952 and #954: the former version held the
/// mutex for a fixed 50 ms from a blocking task and asserted the window was
/// still open after the send, which a loaded runner let lapse.
#[test]
fn producer_send_does_not_take_global_connection_lock() {
    let shared = handshake_complete_shared();
    let handle_a = shared.inner.lock().create_producer(CreateProducerRequest {
        topic: "persistent://public/default/parallel-a".to_owned(),
        ..Default::default()
    });
    let slot_a = producer_slot_for(&shared, handle_a);

    // The hot path queues the send through the per-slot mutex alone.
    // Pre-Phase-3 it would block on `shared.inner.lock()` until `guard` drops.
    let guard = shared.inner.lock();
    let sender = std::thread::spawn(move || {
        slot_a.queue_send(outgoing(b"parallel"), 1_700_000_000_000, Instant::now())
    });
    let held_since = Instant::now();
    while !sender.is_finished() {
        assert!(
            held_since.elapsed() < SEND_BACKSTOP,
            "Phase 3 contract: the per-slot send must complete while the global connection \
             mutex is held, but it is still waiting after {SEND_BACKSTOP:?}"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    drop(guard);

    let seq = sender
        .join()
        .expect("send thread panicked")
        .expect("send accepted");
    assert_eq!(seq.0, 0, "first send on slot_a is seq-id 0");
}

/// Two producers each enqueue many sends in parallel via per-slot locks;
/// confirms that the per-slot mutex partitions sequence-id allocation
/// per producer (i.e. no cross-talk) and that both producers reach the
/// expected pending counts under contention.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_producers_parallel_sequence_id_allocation_does_not_collide() {
    const N: usize = 200;
    let shared = handshake_complete_shared();
    let handle_a = shared.inner.lock().create_producer(CreateProducerRequest {
        topic: "persistent://public/default/par-a".to_owned(),
        ..Default::default()
    });
    let handle_b = shared.inner.lock().create_producer(CreateProducerRequest {
        topic: "persistent://public/default/par-b".to_owned(),
        ..Default::default()
    });
    let first = producer_slot_for(&shared, handle_a);
    let second = producer_slot_for(&shared, handle_b);

    let first_for_task = first.clone();
    let task_first = tokio::task::spawn_blocking(move || {
        for _ in 0..N {
            first_for_task
                .queue_send(outgoing(b"a"), 1_700_000_000_000, Instant::now())
                .expect("send a accepted");
        }
    });

    let second_for_task = second.clone();
    let task_second = tokio::task::spawn_blocking(move || {
        for _ in 0..N {
            second_for_task
                .queue_send(outgoing(b"b"), 1_700_000_000_001, Instant::now())
                .expect("send b accepted");
        }
    });

    task_first.await.expect("task_first panicked");
    task_second.await.expect("task_second panicked");

    // Each producer independently allocated 0..N-1 — no cross-producer
    // collision because the slots are independent.
    let first_state = first.state.lock();
    let second_state = second.state.lock();
    assert_eq!(
        first_state.pending.len(),
        N,
        "all of the first producer's sends are pending"
    );
    assert_eq!(
        second_state.pending.len(),
        N,
        "all of the second producer's sends are pending"
    );
    assert_eq!(first_state.last_sequence_id_pushed, (N as i64) - 1);
    assert_eq!(second_state.last_sequence_id_pushed, (N as i64) - 1);
}
