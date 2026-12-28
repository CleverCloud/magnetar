// SPDX-License-Identifier: Apache-2.0

//! A non-durable `Exclusive` / `Failover` consumer resumes behind the last message handed to the
//! application (issue #958, ADR-0167), on the moonpool engine's shared connection.
//!
//! The scenarios and the broker model they run against are in `resume_broker.rs`, which every
//! layer of the ADR-0024 test policy shares.

#[path = "../../magnetar-proto/tests/support/resume_broker.rs"]
mod resume_broker;

use magnetar_proto::ConnectionConfig;
use magnetar_runtime_moonpool::ConnectionShared;

fn run(scenario: resume_broker::Scenario) {
    let shared = ConnectionShared::new(ConnectionConfig::default());
    scenario(&mut shared.inner.lock());
}

#[test]
fn reconnect() {
    run(resume_broker::reconnect);
}

#[test]
fn failover_kept_by_another_consumer() {
    run(resume_broker::failover_kept_by_another_consumer);
}

#[test]
fn unload() {
    run(resume_broker::unload);
}

#[test]
fn failover() {
    run(resume_broker::failover);
}

#[test]
fn prefetched_messages_are_sent_again() {
    run(resume_broker::prefetched_messages_are_sent_again);
}

#[test]
fn unload_keeps_the_queue() {
    run(resume_broker::unload_keeps_the_queue);
}

#[test]
fn received_but_never_read() {
    run(resume_broker::received_but_never_read);
}

#[test]
fn nothing_received() {
    run(resume_broker::nothing_received);
}

#[test]
fn rollback_duration() {
    run(resume_broker::rollback_duration);
}

#[test]
fn rejected_subscribe_is_retried() {
    run(resume_broker::rejected_subscribe_is_retried);
}

#[test]
fn moved_to_another_connection() {
    run(resume_broker::moved_to_another_connection);
}

#[test]
fn partly_read_batch() {
    run(resume_broker::partly_read_batch);
}

#[test]
fn fully_read_batch() {
    run(resume_broker::fully_read_batch);
}

#[test]
fn partly_read_batch_keeps_its_acks() {
    run(resume_broker::partly_read_batch_keeps_its_acks);
}

#[test]
fn chunks_around_the_position() {
    run(resume_broker::chunks_around_the_position);
}

#[test]
fn queued_chunked_message() {
    run(resume_broker::queued_chunked_message);
}

#[test]
fn chunked_message_read_before_the_cut() {
    run(resume_broker::chunked_message_read_before_the_cut);
}

#[test]
fn repeated_chunk_of_a_durable_consumer() {
    run(resume_broker::repeated_chunk_of_a_durable_consumer);
}

#[test]
fn seek_targets() {
    run(resume_broker::seek_targets);
}

#[test]
fn seek_inside_a_batch() {
    run(resume_broker::seek_inside_a_batch);
}

#[test]
fn seek_to_a_chunked_message() {
    run(resume_broker::seek_to_a_chunked_message);
}

#[test]
fn awaited_seek_delivers_once() {
    run(resume_broker::awaited_seek_delivers_once);
}

#[test]
fn seek_drops_what_was_received() {
    run(resume_broker::seek_drops_what_was_received);
}

#[test]
fn rejected_seek() {
    run(resume_broker::rejected_seek);
}

#[test]
fn seek_lost_with_the_connection() {
    run(resume_broker::seek_lost_with_the_connection);
}

#[test]
fn superseded_seek() {
    run(resume_broker::superseded_seek);
}

#[test]
fn redelivery_after_the_reattach() {
    run(resume_broker::redelivery_after_the_reattach);
}

#[test]
fn redelivery_before_the_cut() {
    run(resume_broker::redelivery_before_the_cut);
}

#[test]
fn older_ledgers_are_not_filtered() {
    run(resume_broker::older_ledgers_are_not_filtered);
}

#[test]
fn seek_before_the_first_entry_of_a_ledger() {
    run(resume_broker::seek_before_the_first_entry_of_a_ledger);
}

#[test]
fn zero_queue() {
    run(resume_broker::zero_queue);
}

#[test]
fn dead_letters_survive() {
    run(resume_broker::dead_letters_survive);
}

#[test]
fn dead_letters_sent_again_are_dropped() {
    run(resume_broker::dead_letters_sent_again_are_dropped);
}

#[test]
fn other_consumers_are_unchanged() {
    run(resume_broker::other_consumers_are_unchanged);
}
