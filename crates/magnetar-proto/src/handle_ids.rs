// SPDX-License-Identifier: Apache-2.0

//! Client-wide producer and consumer id allocation (issue #935, ADR-0157).
//!
//! A [`crate::Connection`] numbers its producers and consumers from its own counters unless an
//! engine installs a shared [`HandleIdAllocator`] through
//! [`crate::Connection::set_handle_id_allocator`]. The engines install one allocator per
//! client on the bootstrap connection and on every pooled connection, mirroring Java's
//! client-wide `PulsarClientImpl#newProducerId` / `newConsumerId`. Ids are then unique across
//! every connection of the client and are never reused, which is what lets an established
//! handle move to the connection of its topic's new owner under its own id.
//!
//! The allocator is two atomic counters: no I/O, no clock, no lock.

use std::sync::atomic::{AtomicU64, Ordering};

/// Hands out producer and consumer ids that are unique across every connection sharing it.
#[derive(Debug, Default)]
pub struct HandleIdAllocator {
    next_producer: AtomicU64,
    next_consumer: AtomicU64,
}

impl HandleIdAllocator {
    /// A fresh allocator whose first producer id and first consumer id are both `0`.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Allocate the next producer id.
    pub fn next_producer_id(&self) -> u64 {
        self.next_producer.fetch_add(1, Ordering::Relaxed)
    }

    /// Allocate the next consumer id.
    pub fn next_consumer_id(&self) -> u64 {
        self.next_consumer.fetch_add(1, Ordering::Relaxed)
    }

    /// Never hand out an id below these floors again: a connection that already numbered
    /// handles from its own counters keeps them unique after it adopts the allocator.
    pub(crate) fn raise_floors(&self, producer: u64, consumer: u64) {
        self.next_producer.fetch_max(producer, Ordering::Relaxed);
        self.next_consumer.fetch_max(consumer, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::HandleIdAllocator;

    #[test]
    fn producer_and_consumer_ids_are_independent_sequences() {
        let ids = HandleIdAllocator::new();
        assert_eq!(ids.next_producer_id(), 0);
        assert_eq!(ids.next_producer_id(), 1);
        assert_eq!(ids.next_consumer_id(), 0);
        ids.raise_floors(1, 7);
        assert_eq!(
            ids.next_producer_id(),
            2,
            "a lower floor never rewinds the counter"
        );
        assert_eq!(ids.next_consumer_id(), 7);
    }
}
