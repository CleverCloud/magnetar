// SPDX-License-Identifier: Apache-2.0

//! Both engines re-attach a non-durable `Exclusive` / `Failover` consumer at the same positions
//! and hand over the same messages (issue #958, ADR-0167).
//!
//! The scenarios and the broker model they run against are in `resume_broker.rs`, which every
//! layer of the ADR-0024 test policy shares.

#[path = "../../magnetar-proto/tests/support/resume_broker.rs"]
mod resume_broker;

use magnetar_proto::ConnectionConfig;

#[test]
fn engines_agree_on_where_a_non_durable_consumer_resumes() {
    for (name, scenario) in resume_broker::SCENARIOS {
        let tokio = magnetar_runtime_tokio::ConnectionShared::new(ConnectionConfig::default());
        let moonpool =
            magnetar_runtime_moonpool::ConnectionShared::new(ConnectionConfig::default());
        let tokio = scenario(&mut tokio.inner.lock());
        let moonpool = scenario(&mut moonpool.inner.lock());
        assert_eq!(tokio, moonpool, "{name}");
        assert!(
            tokio.iter().any(|line| line.starts_with("subscribe")),
            "{name}: the trace must hold the start positions"
        );
    }
}
