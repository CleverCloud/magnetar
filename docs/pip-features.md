# PIP feature notes

User-facing how-to for the Pulsar Improvement Proposals and auth providers magnetar supports.
For the binding scope decisions, follow the per-section ADR links; for the parity-matrix view, see [`../README.md#java-client-parity-matrix`](../README.md#java-client-parity-matrix) and the [engine-by-engine surface coverage](../README.md#engine-by-engine-surface-coverage).

## Table of contents

1. [V5 client surface (PIP-466)](#v5-client-surface-pip-466)
2. [Shadow topics (PIP-180)](#shadow-topics-pip-180)
3. [Replicated subscriptions (PIP-33)](#replicated-subscriptions-pip-33)
4. [Auto-scaled receiver queue (PIP-74)](#auto-scaled-receiver-queue-pip-74)
5. [Scalable topics (PIP-460) — experimental](#scalable-topics-pip-460--experimental)
6. [Athenz auth provider](#athenz-auth-provider)

---

## V5 client surface (PIP-466)

**Status**: experimental (gated `feature = "experimental-v5-client"`, default off).
The surface targets Pulsar 4.x brokers.
Upstream Java V5 is still iterating; magnetar's V5 surface is a thin wrapper around the v4 wire commands, with V5-shaped types (`Duration`, `Option<usize>`, `V5SubscriptionInitialPosition`) on the caller-facing builders.

Locked by [ADR-0032](../specs/adr/0032-pip-466-v5-client-surface-scope.md) (Accepted).
See [`../README.md#java-client-parity-matrix`](../README.md#java-client-parity-matrix) for the parity-matrix row.

### When to use V5

- You want the Java V5 ergonomics today (`Duration`-typed timeouts, per-surface `StreamConsumer` vs `QueueConsumer` builders, named initial-position enum) without waiting for the upstream V5 release.
- You're building greenfield code on Pulsar 4.x — the V5 builders translate to the existing v4 wire commands, so there's no broker version gate.
- You're prototyping the V5 migration for an existing v4 codebase and want to mix-and-match V5 + v4 surfaces against the same connection (the [V5 v4 escape hatch](#v5-v4-escape-hatch) returns the inner v4 client, no double-init).

### When NOT to use V5

- You need a feature V5 hasn't lifted yet — `Reader`, `TableView`, transactions.
  Stay on the v4 surface; the V5 wrapper exposes `v4()` if you need a mixed setup.
- You're shipping to production with strict surface-stability requirements.
  V5 stays default-off behind `experimental-v5-client` even though ADR-0032 is Accepted and the parity-matrix row is ✅.

### Enable the V5 feature

```toml
[dependencies]
magnetar = { features = ["experimental-v5-client"] }
```

V5 is mutually composable with every other magnetar feature (`tokio`, `moonpool`, `auth-oauth2`, `encryption`, `crypto-aws-lc-rs`, …) — it's purely an additive surface.

### V5 quick start

```rust
use std::time::Duration;
use magnetar::v5::{PulsarClientV5, mapping::V5SubscriptionInitialPosition};
use magnetar::PulsarClient;

// 1. Build a v4 client as usual.
let v4 = PulsarClient::builder()
    .service_url("pulsar://broker:6650")
    .build()
    .await?;

// 2. Wrap it in the V5 surface.
let client = PulsarClientV5::from_v4(v4);

// 3. Producer with V5 ergonomics.
let producer = client
    .producer("persistent://public/default/topic")
    .send_timeout(Duration::from_secs(30))
    .max_pending_messages(Some(1000))
    .create()
    .await?;

// 4. Stream consumer (Exclusive default; .failover() for Failover).
let stream = client
    .stream_consumer("persistent://public/default/topic")
    .subscription("my-sub")
    .negative_ack_redelivery_delay(Duration::from_mins(1))
    .ack_timeout(Some(Duration::from_secs(30)))
    .subscribe()
    .await?;

// 5. Queue consumer (Shared default; .key_shared() for KeyShared).
let queue = client
    .queue_consumer("persistent://public/default/queue")
    .subscription("my-queue-sub")
    .key_shared()
    .subscribe()
    .await?;
```

### V5 → v4 mapping table

The V5 builders accept `Duration` / `Option<usize>` / `Option<Duration>` / `V5SubscriptionInitialPosition`, then translate to the v4 wire fields via the centralised [`v5::mapping`](../crates/magnetar/src/v5/mapping.rs) module.
The defaults match Java V5 (`org.apache.pulsar.client.api.v5`).

| V5 builder field                | V5 type                         | V5 default   | v4 wire field                            | v4 type | Translation function                                                             |
| ------------------------------- | ------------------------------- | ------------ | ---------------------------------------- | ------- | -------------------------------------------------------------------------------- |
| `send_timeout`                  | `Duration`                      | `30 s`       | `send_timeout` (millis)                  | `u64`   | [`send_timeout_to_ms`](../crates/magnetar/src/v5/mapping.rs)                     |
| `max_pending_messages`          | `Option<usize>`                 | `Some(1000)` | `max_pending_messages` (`0` = unlimited) | `usize` | [`max_pending_messages_to_v4`](../crates/magnetar/src/v5/mapping.rs)             |
| `ack_timeout`                   | `Option<Duration>`              | `None`       | `ack_timeout_ms` (`0` = disabled)        | `u64`   | [`ack_timeout_to_ms`](../crates/magnetar/src/v5/mapping.rs)                      |
| `negative_ack_redelivery_delay` | `Duration`                      | `60 s`       | `negative_ack_redelivery_delay_ms`       | `u64`   | [`negative_ack_redelivery_delay_to_ms`](../crates/magnetar/src/v5/mapping.rs)    |
| `receiver_queue_size`           | `usize`                         | `1000`       | `receiver_queue_size`                    | `usize` | _(direct)_                                                                       |
| `subscription_initial_position` | `V5SubscriptionInitialPosition` | `Latest`     | `pb::command_subscribe::InitialPosition` | enum    | [`V5SubscriptionInitialPosition::into_pb`](../crates/magnetar/src/v5/mapping.rs) |

#### V5 edge cases worth knowing

- **`ack_timeout = None` vs `Some(Duration::ZERO)`** — both translate to wire `0` (the v4 "disabled" sentinel).
  The V5 type distinguishes them, but the v4 wire collapses both.
  Pinned by `v5_builder_defaults::v5_translation_edge_cases`.
- **`max_pending_messages = None` vs `Some(0)`** — both translate to wire `0` (the v4 "unlimited" sentinel).
  Same pin.
- **`send_timeout` saturation** — pathological `Duration` values beyond `u64::MAX` millis clamp at `u64::MAX` rather than panic.
  The most-permissive interpretation.
  Pinned by the same test.

### V5 subscription types

| V5 builder                                  | v4 `SubType` | Notes                                                                                  |
| ------------------------------------------- | ------------ | -------------------------------------------------------------------------------------- |
| `client.stream_consumer(topic)` (default)   | `Exclusive`  | Single active consumer per partition; ordered delivery.                                |
| `client.stream_consumer(topic).failover()`  | `Failover`   | One active consumer per partition with automatic failover to backups.                  |
| `client.queue_consumer(topic)` (default)    | `Shared`     | Work-distribution across multiple active consumers per partition; no per-key ordering. |
| `client.queue_consumer(topic).key_shared()` | `KeyShared`  | Per-key ordering across a set of active consumers. Attaches default `KeySharedMeta`.   |

### V5 v4 escape hatch

`PulsarClientV5` holds no parallel state — it wraps the underlying v4 `PulsarClient` directly.
`v4()` borrows the inner client; `into_v4()` consumes the wrapper.

```rust
let v5 = PulsarClientV5::from_v4(v4_client);

// Mix surfaces on the same engine state:
let v4_reader = v5.v4().reader(topic).start_message_id(start).create().await?;
let v5_producer = v5.producer(topic).create().await?;

// Or migrate back wholesale:
let back_to_v4: PulsarClient = v5.into_v4();
```

ADR-0032 pins this contract via the `v5_client_v4_escape_hatch::v5_wrapper_is_zero_sized_over_v4_client` test — `mem::size_of::<PulsarClientV5>` must equal `mem::size_of::<PulsarClient>`.
A future refactor that added parallel state would fail that assertion.

### V5 test layers

The V5 mapping translations are covered by:

| Layer         | File                                                                                                            |
| ------------- | --------------------------------------------------------------------------------------------------------------- |
| Unit          | [`crates/magnetar/src/v5/mapping.rs::tests`](../crates/magnetar/src/v5/mapping.rs)                              |
| Producer wire | [`crates/magnetar/tests/v5_producer_mapping.rs`](../crates/magnetar/tests/v5_producer_mapping.rs)               |
| Stream wire   | [`crates/magnetar/tests/v5_stream_consumer_mapping.rs`](../crates/magnetar/tests/v5_stream_consumer_mapping.rs) |
| Queue wire    | [`crates/magnetar/tests/v5_queue_consumer_mapping.rs`](../crates/magnetar/tests/v5_queue_consumer_mapping.rs)   |
| Escape hatch  | [`crates/magnetar/tests/v5_client_v4_escape_hatch.rs`](../crates/magnetar/tests/v5_client_v4_escape_hatch.rs)   |
| Defaults      | [`crates/magnetar/tests/v5_builder_defaults.rs`](../crates/magnetar/tests/v5_builder_defaults.rs)               |

The wire-byte tests use [`magnetar_fakes::FrameRecorder`](../crates/magnetar-fakes/src/lib.rs) to drain a sans-io `Connection` and decode the resulting frames; they assert that V5 builder calls translate to the expected v4 `CommandProducer` / `CommandSubscribe` field values on the wire.

### V5 status note

The parity-matrix row sits at ✅ since ADR-0032 was Accepted alongside the engine-generic refactor.
The `experimental-v5-client` feature stays default-off; acceptance reflects the matrix state and unlocks moonpool-engine V5 usage, not the default-on flag.
What that acceptance covers:

- **Engine-generic surface.** `PulsarClientV5<E: Engine = TokioEngine>` is parametric, with the same v4 escape hatch and per-surface builders on either engine.
  `MessageEncryptor` / `MessageDecryptor` types live behind the per-engine [`MessageEncryptorApi`] / [`MessageDecryptorApi`] extension traits (tokio plugs in `Arc<dyn magnetar_runtime_tokio::MessageEncryptor>`; moonpool plugs in a no-op stub).
  `MessageRouter` is a façade-level trait (pure routing math), engine-agnostic by construction.
- **Test coverage.** The five mapping/wire test files have moonpool 1:1 mirrors at `crates/magnetar/tests/v5_*_moonpool.rs` (engine-shape pinning + sans-io wire assertions against `MoonpoolEngine<TokioProviders>`); the V5 surface has full deterministic-simulation coverage symmetric with the v4 surface.
  Three e2e tests (`crates/magnetar/tests/e2e_pulsar_v5.rs` + `e2e_sub_types_v5.rs`) gated `feature = "experimental-v5-client"` (no `e2e` feature, no `#[ignore]` per [ADR-0046](../specs/adr/0046-e2e-tests-as-casual-no-feature-flag-no-ignore.md)) cover Pulsar 4.x compatibility.
  `check-crypto-matrix` × V5 axis is green.
- **Per-surface builder lifts.** `PartitionedProducerBuilder<E>`, `TableViewBuilder<E>`, `TypedTableViewBuilder<S, E>` are engine-generic.
  The tokio-specialised `.create_with_encryption` / `.create_with_decryption` impls retain the PIP-4 carve-out.

[`MessageEncryptorApi`]: ../crates/magnetar/src/engine/mod.rs
[`MessageDecryptorApi`]: ../crates/magnetar/src/engine/mod.rs

### V5 references

- [PIP-466 proposal](../specs/proposals/pip-466-v5-client-surface.md)
- [ADR-0032 — V5 client surface scope](../specs/adr/0032-pip-466-v5-client-surface-scope.md)
- [Apache Pulsar V5 client (Java)](https://github.com/apache/pulsar-client-reactive) — upstream design source

---

## Shadow topics (PIP-180)

Status: ✅ supported — scope locked in [ADR-0033](../specs/adr/0033-pip-180-shadow-topic-scope.md).

PIP-180 introduces a read-only topic ownership model that shares the underlying BookKeeper ledgers of a **source topic** — a lightweight fan-out alternative to geo-replication, targeting up to ~100K shadow-side subscribers without re-paying the storage cost.

This section documents the magnetar surface for shadow topics: the admin REST methods, the producer-side replicator entry, the consumer-side classification contract, and the caveats inherited from upstream.

### When to use shadow topics

A shadow topic is the right tool when you need:

- **High-fanout read paths** sharing one source-of-truth ledger (broadcast / dashboards / cache-fill).
- **Lightweight geo-style read replicas** within a single cluster (PIP-180 is intra-cluster — for cross-cluster, use geo-replication).
- **Stable consumer groups** that should observe the **same** `MessageId` as the source-side reader (e.g. cross-side deduplication, cross-side correlation logs).

It is **not** a substitute for:

- Cross-cluster replication (use geo-replication).
- Independent storage / retention on the shadow side (the shadow shares the source's ledger).

### Shadow topics surface

#### `magnetar-admin::AdminClient` — three new methods

```rust
use magnetar_admin::{AdminClient, ShadowTopicProperties};

let admin = AdminClient::builder()
    .service_url("http://broker:8080".parse().unwrap())
    .build()
    .unwrap();

// Create the shadow on top of a source. `properties` is a free-form
// `BTreeMap<String, String>` (mirrors Java's
// `org.apache.pulsar.client.admin.Topics#createShadowTopic` third arg).
admin
    .create_shadow_topic(
        "persistent://public/default/source",
        "persistent://public/default/shadow",
        ShadowTopicProperties::default(),
    )
    .await?;

// List the shadows of a source.
let shadows = admin
    .get_shadow_topics("persistent://public/default/source")
    .await?;

// Resolve the source of a shadow. Returns `None` for a non-shadow topic.
let source = admin
    .get_shadow_source("persistent://public/default/shadow")
    .await?;

// Delete the shadow.
admin
    .delete_shadow_topic("persistent://public/default/shadow", /* force */ true)
    .await?;
```

Endpoint paths mirror the upstream broker (`pulsar-broker/.../v2/PersistentTopics.java`):

| Method                | Verb   | Path                                                               |
| --------------------- | ------ | ------------------------------------------------------------------ |
| `create_shadow_topic` | PUT    | `/admin/v2/persistent/{tenant}/{namespace}/{source}/shadowTopics`  |
| `delete_shadow_topic` | DELETE | `/admin/v2/persistent/{tenant}/{namespace}/{shadow}?force={force}` |
| `get_shadow_topics`   | GET    | `/admin/v2/persistent/{tenant}/{namespace}/{source}/shadowTopics`  |
| `get_shadow_source`   | GET    | `/admin/v2/persistent/{tenant}/{namespace}/{shadow}/shadowSource`  |

Errors reuse the existing `AdminError` taxonomy — `404` → `Status { code: 404, .. }` (topic not found), `409` → `Status { code: 409, .. }` (shadow already exists), `401`/`403` → `Status { code: 401|403, .. }` (auth).

#### Producer — replicator-style send

`magnetar_runtime_tokio::Producer::send_with_source_message_id` (mirror on the moonpool side) propagates a source-topic `MessageId` on the wire via `CommandSend.message_id`.
The broker echoes the asserted id back on the resulting `CommandSendReceipt`, so the returned `SendFut` resolves to a `MessageId` structurally equal to the asserted one.

```rust
use magnetar_proto::MessageId;

let source_id = MessageId {
    ledger_id: 99,
    entry_id: 42,
    partition: 0,
    batch_index: -1,
    batch_size: 0,
};
let receipt_id = producer
    .send_with_source_message_id(
        source_id,
        b"replicated payload".as_slice(),
        Default::default(),
    )
    .await?;
assert_eq!(receipt_id, source_id); // round-trip preservation
```

This entry **bypasses batching** by design — mirrors Java's `org.apache.pulsar.broker.service.persistent.Replicator`, which writes each entry one at a time.
Chunking still applies for payloads larger than `max_message_size`; in that case the same `source_msg_id` is stamped on every chunk (one logical message, multiple frames).
On the receive side, chunk reassembly (PIP-37) is bounded to match the Java client — `ConsumerBuilder::max_pending_chunked_message` (default 10) evicts the oldest incomplete message on cap breach and `expire_time_of_incomplete_chunked_message` (default 60s) sweeps stale buffers on the timeout tick, so a hostile/buggy broker streaming distinct-UUID first chunks cannot grow the reassembly map without bound.
Each accepted incomplete chunk also repays its broker flow permit immediately, while the chunk that completes reassembly is repaid when the resulting logical message is consumed.
This preserves Java-compatible per-chunk accounting without exposing partial payloads to user code; [ADR-0076](../specs/adr/0076-conserve-flow-permits-across-chunk-reassembly.md) defines the conservation and lock-staging contract.

The regular `Producer::send(...)` continues to emit `CommandSend.message_id = None` — byte-identical on the wire (no proto bump).
The new field on `OutgoingMessage` defaults to `None` so callers that don't use the replicator entry see no change.

#### Consumer — shadow-side classification

A shadow-attached `Consumer` emits a distinct event variant on every shadow-presented message so callers can observe the source-topic context without an out-of-band lookup.
Like `ConnectionEvent::Message`, the variant is observational: the connection queues it only when `ConnectionConfig::emit_observational_events` is set, which neither runtime engine nor the façade ever sets; only a caller that builds its own `ConnectionConfig` for a runtime client can turn it on ([ADR-0159](../specs/adr/0159-emit-observational-events-only-on-opt-in.md)).

```rust
use magnetar_proto::ConnectionEvent;

// At subscribe time, pre-populate the shadow metadata. The runtime's
// admin REST helper does this automatically via `get_shadow_source`;
// direct callers (tests, integration scenarios) can set it themselves.
consumer.set_shadow_source("persistent://public/default/source-t");

// On every inbound message carrying `MessageMetadata.replicated_from`,
// the connection emits `MessageReceivedFromShadow` instead of `Message`:
//
//   ConnectionEvent::MessageReceivedFromShadow {
//       handle,
//       source_topic,           // resolved at subscribe time
//       source_message_id,      // == shadow_message_id (structural equality)
//       shadow_message_id,
//       message,                // the full IncomingMessage
//   }
//
// Callers that don't care about the shadow context can collapse this
// variant onto `Message` by inspecting `message`. The variant is
// non-breaking by convention (`ConnectionEvent` is treated as
// `#[non_exhaustive]` per ADR-0033's "new sum-variant is additive"
// risk note).
```

#### Shadow `MessageId` equality contract

PIP-180 promotes the existing structural-equality on `MessageId` to a **documented contract**:

> Two `MessageId`s compare equal iff they share `(ledger_id, entry_id, partition, batch_index, batch_size)`.
> On a shadow topic, the broker presents messages with the **source** `MessageId` (same ledger/entry pointers as the original write).
> The shadow-side reader observes ids that compare equal to the source-side reader's ids — "same message" is structurally evident.

This means cross-side deduplication needs no out-of-band correlation key: a `HashSet<MessageId>` populated by a source-side reader will collide with shadow-side ids on the same physical entry.

See the pinned unit test in [`crates/magnetar-proto/src/types.rs`](../crates/magnetar-proto/src/types.rs) (`message_id_equality_shadow_vs_source`) for the contract guard.

### Shadow topics CLI

```sh
# Create a shadow topic
magnetar admin topics shadow create persistent://public/default/source \
                       persistent://public/default/shadow

# List the shadows of a source
magnetar admin topics shadow list persistent://public/default/source

# Resolve a shadow's source
magnetar admin topics shadow source persistent://public/default/shadow

# Delete a shadow
magnetar admin topics shadow delete persistent://public/default/shadow --force
```

### Shadow topic caveats

#### Client-asserted source `MessageId`

`Producer::send_with_source_message_id` lets the client assert any `MessageId` it wants on the outbound `CommandSend.message_id`.
The broker validates that the producer is authorised to write to the shadow topic, but does **not** cryptographically prove that the source-message-id matches a real entry on the source topic.
This is upstream's behaviour (see PIP-180 §"Security"), mirrored verbatim by magnetar.

In practice, the source-id chain is asserted by trusted replicator processes (the broker-internal `Replicator` on the source side, or a trusted aggregation pipeline).
Callers should treat `source_message_id` as an **assertion** by the writer, not a broker-validated invariant.

#### Subscribe-time shadow metadata cache

The runtime engine resolves a consumer's shadow attachment at subscribe time via `AdminClient::get_shadow_source(topic)`.
The result is cached on the per-consumer state for the lifetime of the consumer.
If a new shadow is created on a topic after a consumer has subscribed to it (an unusual but legal flow), the consumer will not pick up the new shadow attachment until it is re-subscribed.

The CLI's `magnetar admin topics shadow list <source>` makes the broker-side cache inspectable so operators can detect the race.

#### Receive-path event variant

The new `ConnectionEvent::MessageReceivedFromShadow` variant is **additive**. Callers that exhaustively match on `ConnectionEvent` need to add the arm.
By convention, magnetar treats `ConnectionEvent` as `#[non_exhaustive]`, so the addition is non-breaking — but a stale match arm will fail to compile.

### Shadow replicator-role e2e setup

The producer-side replicator entry (`Producer::send_with_source_message_id`) is exercised by [`crates/magnetar/tests/e2e_shadow_topic_replicator.rs`](../crates/magnetar/tests/e2e_shadow_topic_replicator.rs) (the executable reference). The test runs on the default broker of the shared e2e fixture (`crates/magnetar/tests/common/pulsar.rs`, [ADR-0115](../specs/adr/0115-share-one-version-agnostic-pulsar-e2e-fixture.md)); `MAGNETAR_PULSAR_IMAGE_TAG` can select an explicit compatibility image. The earlier 4.0.4 description is historical, not the image selected by the current default or CI.
Shadow topics are opt-in on Pulsar 4.0.14, 4.2.5 and 5.0.0 (`enableShadowTopics=false` in `standalone.conf`, the admin REST answers `405 Shadow topics are disabled`), so both shadow-topic e2e suites enable them with `.config("enableShadowTopics", "true")` ([ADR-0116](../specs/adr/0116-run-the-e2e-suite-on-a-pulsar-version-matrix.md)); a broker you run yourself needs `enableShadowTopics=true` before `create-shadow-topic` works.
The fixture is **self-hosting** — one standalone container through the shared Docker fixture, no external broker dependency, no second cluster (PIP-180 is intra-cluster; cross-cluster geo-replication is PIP-33, covered by [Replicated subscriptions (PIP-33)](#replicated-subscriptions-pip-33)).

#### Shadow fixture (`start_pulsar_with_token_auth_and_replicator_role`)

1. Boot one standalone container of the shared fixture's default image, or the `MAGNETAR_PULSAR_IMAGE_TAG` image when set, with token auth turned on through the fixture's `.config(…)` calls (`authenticationEnabled=true`, `authenticationProviders=…AuthenticationProviderToken`, `authorizationEnabled=true`, `superUserRoles=admin`), which the fixture applies to `conf/standalone.conf` with `bin/apply-config-from-env.py` before the broker starts and whose admin token authenticates its readiness probe. Before ADR-0115 these were exported as `PULSAR_PREFIX_*` variables to a plain `bin/pulsar standalone`, which ignores them, so this suite ran against a broker with authentication off. CI does not set the image-tag override; this documents the selected image, not a compatibility result for 4.0.4.
   The HS256 signing secret is seeded inline as `tokenSecretKey=data:;base64,<b64>` — no bind-mount.
2. Mint three HS256 JWTs in-process (`sub` claim = role), hand-encoded with `aws-lc-rs::hmac`: `admin` (super-user), `replicator`, `magnetar-test-user`.
3. Pre-seed the namespace by exec'ing `pulsar-admin --auth-plugin … --auth-params token:<admin> namespaces grant-permission public/default --role replicator --actions produce,consume` inside the container (waits for exit and requires exit zero). The CLI reads `client.conf`, which the broker configuration does not touch, so it authenticates as the admin role explicitly.
   The non-replicator role is deliberately left **un-granted**.

#### Shadow broker contract pinned

The replicator-style send is gated by the broker on **two orthogonal axes**:

| Gate              | Enforced on              | Failure surfaced                                                                                                                                                                    |
| ----------------- | ------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Authorisation** | producer attach          | role lacks `produce` on the namespace → wire-level rejection on `producer.create()`                                                                                                 |
| **Topic type**    | `CommandSend.message_id` | target is not a registered shadow → `SendRejected { code: 22, message: "Only shadow topic supports sending messages with messageId" }` (`code 22` = `ServerError::NotAllowedError`) |

The two tests pin both:

- `e2e_v4_replicator_role_can_assert_source_message_id` — one authorised `replicator` producer.
  On a **regular** topic the source-id assertion is refused with `code 22`; on a **shadow** topic (created via in-container `pulsar-admin topics create-shadow-topic`) the same call is **accepted** on the wire.
- `e2e_v4_non_replicator_role_send_with_source_id_is_rejected` — a producer whose role has no `produce` grant is rejected at attach time, before the topic-type gate is even reached.

#### Shadow caveat — no receipt echo on a live shadow

The receipt-echo contract documented under [Producer — replicator-style send](#producer--replicator-style-send) (`receipt_id == source_id`) is a property of the **scripted** broker in the differential harness, which deterministically reflects the asserted id back.
A **live** Pulsar 4.0.4 shadow topic does NOT: its managed ledger is _source-backed_ (`ShadowManagedLedgerImpl`), so a client-fabricated source id pointing at no real source entry is silently absorbed — no `CommandSendReceipt`, no consumer delivery.
The e2e test therefore pins "the send is **accepted** on a shadow but **rejected** on a regular topic", not a receipt round-trip.
Running the suite:

```sh
cargo test -p magnetar \
    --test e2e_shadow_topic_replicator -- --nocapture
```

> **Admin-client wire-shape note.** Pulsar 4.0.4's `PUT .../{source}/shadowTopics` endpoint deserialises the body as a bare `List<String>` (not an envelope object); `magnetar_admin::AdminClient::create_shadow_topic` matches that contract today and is verified against the broker by the replicator e2e fixture.
> The fixture still provisions the shadow link via `pulsar-admin` exec'd inside the container — it's a single-step bootstrap that piggybacks the existing container-side admin auth, not a workaround for an admin-client bug.

### Shadow topics references

- [PIP-180 (upstream)](https://github.com/apache/pulsar/blob/master/pip/pip-180.md)
- [ADR-0033 — PIP-180 shadow topic scope](../specs/adr/0033-pip-180-shadow-topic-scope.md)
- [ADR-0024 — Cross-runtime test + coverage policy](../specs/adr/0024-cross-runtime-test-and-coverage-policy.md)
- [ADR-0004 — Sans-io protocol core](../specs/adr/0004-sans-io-protocol-core.md)
- Apache Pulsar Java — [`org.apache.pulsar.client.admin.Topics`](https://github.com/apache/pulsar/blob/master/pulsar-client-admin-api/src/main/java/org/apache/pulsar/client/admin/Topics.java)

---

## Replicated subscriptions (PIP-33)

**Scope**: [ADR-0034](../specs/adr/0034-pip-33-replicated-subscriptions-scope.md) · **Upstream**: [PIP-33 (Apache Pulsar wiki)](https://github.com/apache/pulsar/wiki/PIP-33%3A-Replicated-subscriptions)

PIP-33 keeps a subscription's cursor position in sync across geo-replicated Pulsar clusters at sub-second granularity.
A consumer that fails over from cluster A to cluster B resumes near its previous position (up to ~1s of duplicate messages, by design).

The mechanism is entirely **broker-driven**: the broker periodically injects `REPLICATED_SUBSCRIPTION_*` markers into the topic's data stream and propagates cursor positions across clusters via geo-replication.
The client's job is small: (1) flip one builder flag so the broker enables the machinery, and (2) filter the markers off the user-visible message stream so they never surface as application payload.

### Replicated subscriptions quick reference

```rust
use magnetar::PulsarClient;

let client = PulsarClient::builder()
    .service_url("pulsar://cluster-a:6650")
    .build()
    .await?;

let consumer = client
    .consumer("persistent://public/default/orders")
    .subscription("orders-shared")
    .replicate_subscription_state(true)    // PIP-33 on
    .subscribe()
    .await?;

// Application code is unchanged — markers never appear here.
while let Ok(msg) = consumer.receive().await {
    process(msg).await?;
    consumer.ack(msg.message_id).await?;
}
```

CLI:

```sh
magnetar consumer subscribe \
    persistent://public/default/orders \
    --subscription orders-shared \
    --replicate-subscription-state
```

### Replicated subscriptions broker prerequisites

The flag is a **no-op against a single-cluster broker**. PIP-33 only delivers cross-cluster cursor sync when:

1. **At least two clusters** know about each other:

   ```sh
   bin/pulsar-admin clusters create cluster-a \
       --url http://broker-a:8080 --broker-url pulsar://broker-a:6650
   bin/pulsar-admin clusters create cluster-b \
       --url http://broker-b:8080 --broker-url pulsar://broker-b:6650
   ```

2. The tenant allows both clusters:

   ```sh
   bin/pulsar-admin tenants update public --allowed-clusters cluster-a,cluster-b
   ```

3. The namespace replicates between both:

   ```sh
   bin/pulsar-admin namespaces set-clusters public/default \
       --clusters cluster-a,cluster-b
   ```

4. The namespace has **replicated subscription status** enabled — without this, the broker silently ignores the `replicateSubscriptionState` flag on `CommandSubscribe`:

   ```sh
   bin/pulsar-admin namespaces set-replicated-subscription-status \
       public/default --enable
   ```

5. (Optional) Pin the snapshot interval. The default is 1000ms; lower values tighten the cursor-resume window at the cost of more marker traffic:

   ```ini
   # broker.conf
   replicatedSubscriptionsSnapshotFrequencyMillis = 1000
   ```

A working reference fixture lives at [`crates/magnetar/tests/fixtures/docker-compose.replicated-subs.yml`](../crates/magnetar/tests/fixtures/docker-compose.replicated-subs.yml) with a one-shot setup script at [`configure_replicated_subs.sh`](../crates/magnetar/tests/fixtures/configure_replicated_subs.sh).

### What the client does (PIP-33)

1. **Encoder**. With `replicate_subscription_state(true)`, the encoder sets `CommandSubscribe.replicate_subscription_state = true` ([wire field 14](../crates/magnetar-proto/proto/PulsarApi.proto)).
   The default (`None`) leaves the wire bytes unchanged.

2. **Receive-path filter**. When a frame arrives with `MessageMetadata.marker_type ∈ {10, 11, 12, 13}` — `REPLICATED_SUBSCRIPTION_SNAPSHOT_REQUEST`, `…RESPONSE`, `…SNAPSHOT`, or `…UPDATE` — `magnetar_proto::Connection` decodes it via [`magnetar_proto::markers::decode_replicated_subscription_marker`](../crates/magnetar-proto/src/markers.rs), drops it from the user-visible event stream, and emits a `ConnectionEvent::ReplicatedSubscriptionMarkerObserved` event instead.
   The consumer's flow-control counter is bumped so the broker can still send the next batch of permits-worth of messages.

3. **Observation buffer (optional)**. The driver pushes every observation into a per-client buffer.
   Advanced callers read it via `PulsarClient::poll_replicated_subscription_marker` or `PulsarClient::next_replicated_subscription_marker` — useful for metrics, regression tests, and operational dashboards.
   Most applications can ignore this surface entirely.

### What the client deliberately does **not** do (PIP-33)

- **Origination.** Magnetar never emits `REPLICATED_SUBSCRIPTION_*` markers; snapshot generation is broker-side.
  The proto's `Producer` surface has no hook to construct one and won't grow one.
- **Broker-side replication state.** Magnetar does not implement cross-cluster cursor synchronisation.
  `replicate_subscription_state(true)` only flips the wire flag; correctness depends entirely on the broker's geo-replication setup.

These are the two explicit non-goals locked in [ADR-0034](../specs/adr/0034-pip-33-replicated-subscriptions-scope.md).

### Replicated subscriptions failure modes / caveats

| Symptom                                                | Cause                                                                                                                          | Fix                                                                                         |
| ------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------- |
| Flag has no observable effect                          | Single-cluster broker, or namespace lacks `replicated_subscription_status=true`                                                | Run all four `pulsar-admin` steps above.                                                    |
| Consumer sees garbage payload that looks like protobuf | Bug — please file. The receive-path filter is supposed to catch every kind 10–13 marker.                                       | Capture the wire bytes via `tcpdump` or a recording broker and open an issue with the dump. |
| Cursor-resume tolerance > 1s on failover               | Broker's `replicatedSubscriptionsSnapshotFrequencyMillis` is higher than expected, or geo-replication lag is significant       | Pin the snapshot frequency lower; check geo-replication health on both clusters.            |
| Markers observed but cursor doesn't sync               | Namespace not flagged with `replicated-subscription-status=true` (separate from `replicateSubscriptionState` on the subscribe) | `bin/pulsar-admin namespaces set-replicated-subscription-status … --enable`.                |

### Replicated subscriptions testing

- **Unit / proto**: 11 tests in `crates/magnetar-proto/src/markers.rs` + `…/src/conn.rs` cover the decoder, the filter, and the `CommandSubscribe` wire field.
  Run via `cargo test -p magnetar-proto`.
- **Runtime parity (ADR-0024)**: 6 tokio + 6 moonpool integration tests across `crates/magnetar-runtime-{tokio,moonpool}/tests/replicated_subscriptions.rs` (5) + `crates/magnetar-runtime-{tokio,moonpool}/tests/marker_lost_wakeup.rs` (1, enroll-before-drain lost-wakeup twin), with identical names — verified by `cargo run -p xtask -- check-runtime-test-parity`.
- **Moonpool-only sim harness**: `crates/magnetar-runtime-moonpool/tests/replicated_subscriptions_sim.rs` drives the delayed-marker `SimProviders` harness under the enroll-before-drain discipline; parity-exempt (no tokio twin) per ADR-0024.
- **Differential**: 2 equivalence tests at `crates/magnetar-differential/tests/replicated_subscriptions_equivalence.rs` assert tokio ↔ moonpool produce the same `EventStream` + byte-identical `CommandSubscribe`.
- **End-to-end**: 2 tests at `crates/magnetar/tests/e2e_replicated_subscriptions.rs` against the two-cluster Docker fixture: cursor-resume across a cluster failover, and remote materialization of the replicated subscription once the acked position crosses a snapshot window.
  The client-side marker observation channel is exercised by the scripted sim suites only — real Pulsar dispatchers filter `REPLICATED_SUBSCRIPTION_*` marker entries off consumer delivery, so an e2e can never observe one.
  Runs as a regular `cargo test` per ADR-0046: the two-cluster fixture comes up in the default-broker run of the per-PR `e2e` job of [`ci.yml`](../.github/workflows/ci.yml) (every PR and push; [ADR-0116](../specs/adr/0116-run-the-e2e-suite-on-a-pulsar-version-matrix.md)), and additionally on a weekly schedule in [`.github/workflows/e2e-replicated-subs.yml`](../.github/workflows/e2e-replicated-subs.yml) as a dedicated standalone gate retained per ADR-0075.

### Replicated subscriptions references

- [ADR-0034](../specs/adr/0034-pip-33-replicated-subscriptions-scope.md) — scope and non-goals.
- [ADR-0024](../specs/adr/0024-cross-runtime-test-and-coverage-policy.md) — cross-runtime test + coverage policy.
- [ADR-0036](../specs/adr/0036-moonpool-seed-sweep-daily-random.md) — weekly-workflow precedent for cost-shifting heavy fixtures.
- [`crates/magnetar-proto/src/markers.rs`](../crates/magnetar-proto/src/markers.rs) — decoder + types.
- Apache Pulsar Java — `org.apache.pulsar.client.impl.ConsumerBuilderImpl#replicateSubscriptionState`.

---

## Auto-scaled receiver queue (PIP-74)

The consumer's receiver queue size — the number of permits handed to the broker so it may push messages without further consent — is sized by a pluggable [`ReceiverQueuePolicy`](../crates/magnetar-proto/src/receiver_queue.rs).
The binding scope decision is [ADR-0071](../specs/adr/0071-pluggable-receiver-queue-policy.md) (issue #301).

### When to use a policy

- **`Fixed` (the default)** — pins the queue to a constant size.
  This is the historical behaviour, byte-for-byte identical to the pre-policy client, so existing code needs no change.
  Use it when you want a predictable, static memory-vs-throughput trade-off.
- **`Auto` (PIP-74 `autoScaledReceiverQueueSizeEnabled`)** — self-tunes the queue: grows under starvation, shrinks under memory pressure.
  Use it for consumers draining a deep, bursty backlog where a fixed size either starves throughput (too small) or pins memory (too large).

### Quick start

```rust,no_run
use std::sync::Arc;
use std::time::Duration;
use magnetar::{PulsarClient, proto::pb::command_subscribe::{InitialPosition, SubType}};
use magnetar_proto::Auto;

# async fn demo(client: &PulsarClient) -> Result<(), Box<dyn std::error::Error>> {
let consumer = client
    .consumer("persistent://public/default/orders")
    .subscription("orders-sub")
    .subscription_type(SubType::Exclusive)
    .initial_position(InitialPosition::Earliest)
    // Opt into the auto-scaled queue: floor of 1000 permits, 128 MiB byte budget.
    .receiver_queue_policy(Arc::new(Auto::new(1_000, 128 * 1024 * 1024)))
    // Optional: override the 5-second default adjust cadence.
    .receiver_queue_adjust_interval(Duration::from_secs(2))
    .subscribe()
    .await?;

// The current auto-tuned target is observable at any time.
let _target = consumer.current_receiver_queue_size();
# Ok(())
# }
```

`ConsumerBuilder::receiver_queue_size(n)` still works and is sugar for `Fixed(n)`; the two setters are last-setter-wins.
The policy is threaded through partitioned, multi-topics, and pattern consumers too — each per-topic / per-partition child gets the same policy.

### How `Auto` decides

`Auto { min, max_bytes }` recomputes the target from the observed [`FlowStats`](../crates/magnetar-proto/src/receiver_queue.rs) on each adjust tick:

- **Grow** (bounded doubling) while received dispatch units have drained the client-accounted balance to zero (`available_permits == 0`, the starvation signal) and the byte budget still has room.
  A grown target emits an incremental `CommandFlow` so the broker is fed more.
- **Shrink** (gentle halving toward `min`) when the buffered-queue bytes reach the byte budget (the OOM guard).
  Permits already granted cannot be un-granted, so a shrink emits nothing and records the difference as `ConsumerState::window_surplus`: the owed refunds settle against it instead of being granted, so the broker window comes down to the new target as the application pops.
  A later growth is covered by the surplus first and grants only the rest ([ADR-0147](../specs/adr/0147-size-auto-growth-against-the-broker-window-and-shrink-it-on-refunds.md)).
- **Hold** otherwise — the target only moves on a clear starve/OOM signal, so it converges without thrashing.

For partitioned consumers the byte budget is divided across the live partition count, so the **aggregate** buffered bytes across all partitions stay within `max_bytes`.

### Determinism contract

`adjust` and `initial` are **pure functions** of their inputs — no clock, no randomness, no I/O.
The adjust tick is driven from the connection's sans-io timeout (`handle_timeout`) on the injected clock, never from a wall clock inside the policy ([ADR-0004](../specs/adr/0004-sans-io-protocol-core.md), [ADR-0011](../specs/adr/0011-clock-injection-sans-io.md)).
The schedule itself is armed once, at subscribe-ack time, by `Connection::initial_flow(handle, now)` — so the first tick's deadline is `now + adjust_interval` and nothing on the connection can defer it ([ADR-0084](../specs/adr/0084-arm-auto-adjust-schedule-at-initial-flow.md)).
That matters for a busy consumer: every decoded inbound frame refreshes the keepalive baseline, so a receive loop that awaits each individual ack would otherwise keep the connection's only other deadline permanently out of reach.
This keeps the production tokio engine and the deterministic moonpool simulation engine bit-for-bit identical ([ADR-0024](../specs/adr/0024-cross-runtime-test-and-coverage-policy.md)).
**Custom user policies MUST honour the same purity contract** — a policy that reads a clock or an RNG inside `adjust` would diverge the two engines.

### PIP-74 references

- [ADR-0071](../specs/adr/0071-pluggable-receiver-queue-policy.md) — scope, design, and the five-layer test coverage.
- [ADR-0084](../specs/adr/0084-arm-auto-adjust-schedule-at-initial-flow.md) — why the adjust schedule is armed at initial-flow time rather than on the first elapsed deadline.
- [`crates/magnetar-proto/src/receiver_queue.rs`](../crates/magnetar-proto/src/receiver_queue.rs) — the trait, `FlowStats`, `Fixed`, `Auto`.
- Apache Pulsar Java — `org.apache.pulsar.client.api.ConsumerBuilder#autoScaledReceiverQueueSizeEnabled`.

---

## Scalable topics (PIP-460) — experimental

> **⚠️ EXPERIMENTAL.** This surface lives behind the default-off `scalable-topics` feature.
> It speaks the wire protocol vendored from Apache Pulsar **5.0.0** (GA), the release that carries [PIP-460](https://github.com/apache/pulsar/blob/master/pip/pip-460.md); the surface was first vendored from the 5.0.0 milestone and moved to GA by an [ADR-0093](../specs/adr/0093-pip-460-upstream-wire-surface.md) amendment on 2026-10-12.
> It stays experimental because QueueConsumer and CheckpointConsumer remain incomplete and upstream has not defined a distributed assignment generation (see [Scalable topics out of scope](#scalable-topics-out-of-scope)).
> Against a **Pulsar 4.x** broker the client negotiates the capability away and refuses to emit a scalable-topic command — see [Broker compatibility](#scalable-topics-broker-compatibility) below.
> See [ADR-0093](../specs/adr/0093-pip-460-upstream-wire-surface.md), which supersedes [ADR-0031](../specs/adr/0031-pip-460-scalable-subscription-scope.md).

### What PIP-460 is

PIP-460 introduces a third topic shape alongside non-partitioned and partitioned topics: a **scalable topic**, addressed by a new `topic://...` URL scheme.
A scalable topic is backed by a **segment DAG**: hash-key-ranged segments that can split into children or merge into a descendant at runtime, each served by a segment leader and coordinated by a controller broker.
The lookup carries a client-allocated session id and doubles as the DAG-watch subscribe; the controller then pushes whole layout snapshots on that session.
A separate scalable-consumer registration grants one member its current set of `segment://` topics, and ordinary `Exclusive` consumers provide the message data plane for those assigned segments.

### What ships

The default-off feature provides a bounded, assignment-driven typed aggregate rather than the old high-level layout observer:

- **`topic://...` URL scheme** recognition (`is_scalable_topic_url`), routed to the scalable lookup path.
  The `persistent://` / `non-persistent://` paths are untouched.
- **Three wire commands**, vendored from upstream and encoded as ordinary `BaseCommand` frames: `CommandScalableTopicLookup` (which is also the subscribe), `CommandScalableTopicUpdate` (the initial layout and every pushed one), and `CommandScalableTopicClose`.
  Every lookup carries the caller's `create_if_missing` **explicitly**; see [Lookup auto-creation](#scalable-topics-lookup-auto-creation).
- **`SegmentDescriptor` / `SegmentId` / `KeyRange` / `SegmentState`** types. `SegmentState` is `Active` or `Sealed` — upstream has no split/merge _state_, only topology edges. `broker_url` is optional: placement arrives in a parallel `SegmentBrokerAddress` list and a sealed segment may carry none. `MessageId` is **not** extended — Pulsar 5.0.0's `MessageIdData` has no segment field, and segment identity travels in the `segment://` topic name.
- **`DagWatchSession`** — a sans-io state machine that tracks the current layout, orders updates by the **monotonic layout `epoch`**, replaces the layout wholesale on each _advancing_ update, and derives split / merge from the incoming segments' `parent_ids` / `child_ids` edges.
  An update whose `epoch` does **not** advance is ignored — `handle_update` returns `Ok(None)`, the layout is untouched, no event is emitted, and the session stays open.
  That is not a detail: Pulsar 5.0.0 answers the lookup with the current layout and then pushes that same layout, at that same epoch, on the watch the lookup just opened, so treating a duplicate as a protocol error ended the watch before it had ever seen a change ([ADR-0095](../specs/adr/0095-ignore-a-re-sent-scalable-layout-epoch.md)).
  A duplicate or reordered epoch is the no-op; a session-id mismatch, broker-side error, bodyless update, or invalid forward snapshot rejects the raw update without partially replacing the graph and closes that raw session.
  When the client itself refuses the update (a bodyless one, or a layout that fails whole-snapshot validation) the close also reaches the broker as `CommandScalableTopicClose`, because the broker keeps pushing on a session until it receives that command; a failure the broker reported already ended the session there and is not closed again.
  The namespace scalable-topics watch and the TC-assignment watch follow the same rule for a bodyless update, with `CommandWatchScalableTopicsClose` and `CommandWatchTcAssignmentsClose` ([ADR-0149](../specs/adr/0149-close-a-scalable-topic-watch-the-client-rejects-at-the-broker.md)).
  A transport reset ends all three: the broker reaps them with the connection that carried them and nothing sends their subscribe again, so `Connection::reset()` forgets the raw DAG sessions, namespace watches and TC-assignment watches.
  Afterwards `dag_snapshot`, `scalable_resolved_topic_name` and `scalable_topics_snapshot` answer `None` for an id of the dead session, an update pushed for it is ignored, and closing it stages no frame; a caller that wants the watch on the new session opens it again and receives a fresh id ([ADR-0150](../specs/adr/0150-forget-the-raw-scalable-registrations-on-a-reset.md)).
- **`scalable::StreamConsumer<S, E>`** on the façade, schema-generic and available on both Tokio and Moonpool.
  Public runtime clients remain non-`Clone`; each runtime gives the aggregate an internal owned `SegmentSubscriber`, while the aggregate itself is cheap to clone over shared state.
- **Consumer registration with the controller leader** — `CommandScalableTopicSubscribe` / `…SubscribeResponse` / `…AssignmentUpdate` grant and rebalance segment ownership.
  Changed equal-epoch assignments are valid and apply in one controller incarnation's receive order.
- **Typed incarnation-fenced routes** — high-level consumers never compete on the global low-level event queue, and stale controller callbacks cannot mutate replacement state.
- **An ordinary data plane per assigned source** — one manual-FLOW `Exclusive` child uses the aggregate subscription and a child name derived from its consumer name.
- **A namespace-level topic watch** — `CommandWatchScalableTopics`, delivering snapshot + diff membership updates for the scalable topics matching a property filter.
- **Transaction-coordinator discovery** (PIP-473) — `CommandWatchTcAssignments`, negotiated on its own feature flag.
- A **`magnetarctl topic-info topic://...`** CLI subcommand that prints the current segment DAG.

The old high-level drop-on-DAG-change scope is superseded.
The owned aggregate reconciles layout and assignment changes in place; only the raw diagnostic layout-session API still exposes `DagChangedDuringConsume` classification events.

### Builder and typed delivery

The builder retains an `Arc<S>` because the schema instance carries wire metadata and decode state.
A subscription is required; an explicit stable consumer name is recommended for operational identity, while omission generates one.
The example uses a valid 16 MiB aggregate budget and spells out Strict even though it is the default:

```rust,no_run
use std::sync::Arc;

use magnetar::PulsarClient;
use magnetar::proto::schema::BytesSchema;
use magnetar::scalable::{
    OrderingMode, PositionVector, ReceiverBudget, SegmentSource, StreamMessageId,
};

# async fn run() -> Result<(), Box<dyn std::error::Error>> {
let client = PulsarClient::builder()
    .service_url("pulsar://broker:6650")
    .build()
    .await?;

let consumer = client
    .scalable_stream_consumer(
        "topic://public/default/orders",
        Arc::new(BytesSchema::new()),
    )
    .subscription("orders-workers")
    .consumer_name("worker-a")
    .receiver_budget(ReceiverBudget::bytes(16 * 1024 * 1024)?)
    .ordering_mode(OrderingMode::Strict)
    .subscribe()
    .await?;

let message = consumer.receive().await?;
let source: &SegmentSource = message.source();
let message_id: &StreamMessageId = message.message_id();
let position: PositionVector = message.position().clone();
println!("{} {message_id:?}: {} bytes", source.topic(), message.value().len());

// Fan out the source-complete vector through segment-local cumulative acks.
consumer.acknowledge_positions(&position).await?;
consumer.close().await?;
# Ok(())
# }
```

`StreamMessage<S>` owns `S::Owned` and exposes its decoded value, raw ordinary child message, canonical `SegmentSource`, source-qualified `StreamMessageId`, delivered `PositionVector`, and process-local `DeliveryToken`.
Neither the schema, owned value, message, nor runtime client needs `Clone`.

### DAG validation and ordering

GA hash ranges are inclusive `[start,end]` within `0..=65535`.
There is no half-open `65536` sentinel.

A replacement snapshot applies atomically only after validating unique segment and placement ids, placement-set agreement, lifecycle states and epochs, dangling/conflicting/reciprocal edges, acyclicity, bounded nodes/edges/depth/serialized size, canonical assignment attachment identity, split containment and exact parent coverage, merge union coverage, and non-overlapping active leaves covering the key space.
A malformed replacement leaves no partial graph and stops delivery fail-closed.

`OrderingMode::Strict` is the default.
It withholds descendant FLOW until retained local ownership history proves every transitive ancestor terminal and every delivered message, pre-terminal reservation, required ack, and participating transaction commit resolved.
Cross-member or otherwise unknown ancestry is observable as `OrderingUnprovable` and blocks only the affected descendant.

`OrderingMode::BrokerManaged` is an explicit compatibility mode.
It keeps every locally provable barrier but relies on the GA controller for an ancestor owned by another group member and therefore promises no cross-member parent-before-child order.
Neither mode defines a total order between independent branches; broker FIFO remains per segment.

### Aggregate receive budget

All children use manual FLOW.
One aggregate budget covers granted-but-unconsumed permits, encoded and decompressed payload, batch/chunk work, queue and ledger nodes, every retained canonical-id/source sidecar, position-map nodes, DAG-barrier holding state, delivery leases, source-qualified authority, and retiring children.
An explicit `receiver_budget` is fixed: adding segments redistributes its capacity and never multiplies it.
The default budget is the exception ([ADR-0141](../specs/adr/0141-default-stream-consumer-budget-grows-per-assigned-segment.md), proposed): it starts at `DEFAULT_RECEIVER_BUDGET_BYTES` for one assigned segment and grows by one `MAX_FRAME_SIZE` for each further assigned segment (16,777,216 bytes for one, 22,020,096 for two), counting draining children, and the limit never shrinks.
`StreamConsumerStatus::receiver_budget_limit` reports the grown limit, and `ReceiverBudget::growing_bytes` builds the same kind of budget for a caller that wants another starting size.

The exact minimum is:

```text
MAX_FRAME_SIZE
+ 5 * MAX_STREAM_POSITION_SIZE
+ 3 * MAX_POSITION_COMPONENTS * POSITION_COMPONENT_NODE_OVERHEAD
+ 2 * DELIVERY_AUTHORITY_OVERHEAD
+ DELIVERY_ACK_GENERATION_OVERHEAD
+ 64 KiB control-plane cleanup reserve
= 13,697,160 bytes
```

`DELIVERY_ACK_GENERATION_OVERHEAD` is one `u64` per live delivery lease. It is charged once with the lease; the canonical delivered-position map keeps its existing charge.

The examples set an explicit 16 MiB, and the default starts at 16 MiB for one segment.
An 8 MiB budget is invalid.
The guarantee covers allocations Magnetar controls or derives from the wire; arbitrary additional memory allocated inside user-defined `S::Owned` during decoding is outside it.

Budget exhaustion stops new FLOW or returns a typed resource failure.
It never marks an ordering predecessor complete, and cleanup retains its independent 64 KiB reserve.

Each granted FLOW permit is charged `MAX_FRAME_SIZE` and Pulsar cannot take a granted permit back, so a permit stays charged until a frame arrives on its segment, the segment ends, is sought or closes.
After every arrival the arbiter hands the freed capacity to the next eligible segment in turn.
A fixed budget that holds fewer permits than there are assigned segments therefore lets a permit granted to a segment without traffic keep every busier segment waiting in `OpenBlocked(Budget)`.
Two rules keep such a budget live ([ADR-0164](../specs/adr/0164-reclaim-idle-flow-permits-and-prioritise-opening-siblings.md), issue #946):

- **Idle-permit reclaim.** A permit that sat unused for `DEFAULT_IDLE_PERMIT_RECLAIM` (1 s) while a sibling waited for budget is reclaimed: its child drains, closes once the application has settled every delivery from it, and reopens on the same segment, and the close returns the permit to the waiting sibling.
  The delay doubles after each reclaim that no arrival followed, up to eight times, and any arrival resets it.
  `ReceiverBudget::with_idle_permit_reclaim(delay)` changes the delay (10 ms at least), and `without_idle_permit_reclaim()` turns both rules off.
- **Opening priority.** The arbiter does not hand the permit back to the segment it served last while a sibling is still opening and the budget could not hold a permit for both, so the sibling takes it as soon as it attaches; the priority lapses after one reclaim delay, so a sibling whose broker does not answer holds its neighbour back for one delay at most.

Neither rule can take a permit from a child whose deliveries the application still holds: an application that keeps a message unacknowledged while it waits for a message from a sibling without a permit still stalls until it settles that message.
On one permit, a busy segment next to an idle one delivers about one message per reclaim delay, because each arrival rotates the permit to the idle sibling and only the reclaim brings it back.
An explicit budget that must neither stall nor wait on the reclaim holds one permit per assigned segment: `13,697,160 + (n − 1) × 5,242,880` bytes is the smallest that does for `n` segments, and it leaves no room for retained messages, so a segment gets its next permit only after its previous message was acknowledged; add room for the messages you keep in flight.
A draining child that waits for a flow drain pins its permit until it receives a frame.

Chunked messages (PIP-37) are reassembled per child, with one chain per chunk `uuid`, because the chunks of several producers interleave on one segment.
A child holds at most `MAX_PENDING_CHUNK_CHAINS` chains at once (10, the ordinary consumer's `max_pending_chunked_message` default); opening an eleventh is a malformed delivery and requests resynchronization.
Each chain reserves `buffered bytes + announced size` from the aggregate budget before its first chunk is retained, together with one `MAX_FRAME_SIZE` permit for the next entry, so the budget bounds every open chain.
An entry that is not part of a chain, a complete message, a batch, or the chunks of another chain, spends the child's permit as itself and leaves every chain open; the flow arbiter serves a child that holds a chain before any sibling, so a sibling cannot take the frame its chain needs to finish.

A chain whose assemblies and continuation frame cannot fit the budget even when nothing else is retained, that is `buffered + announced size + MAX_FRAME_SIZE` above the data limit minus the authority headroom (8,322,936 bytes at the default 16 MiB budget, and the room a growing budget added for further segments is not counted), can never be assembled: the broker redelivers the unacknowledged first chunk after every resynchronization.
It therefore fails the consumer with the typed `MessageTooLargeForBudget` text (`receive` and `next_event` return `StreamConsumerError::Failed`, naming the required bytes and the data budget) instead of requesting resynchronization, and the remedy is a larger `receiver_budget`.
A message chunked because it exceeds the broker's default 5 MiB `max_message_size` is above that bound at the default budget; the bound holds for any `max_message_size` of about 1.54 MB or more.
A chain that would fit alone but meets a budget held by sibling children or retained messages fails with `Exhausted` and still resynchronizes, because that pressure can clear.
Decompression and batch-assembly budget failures keep their resynchronization disposition.
When the broker ends a child's topic nothing more can arrive on it, so the child abandons every chain it still holds open: the assemblies are released with the flow permit and the chunks they retained are dropped (`StreamReceiveState::observe_terminal`).
A chunk chain whose last chunk never arrives therefore cannot keep a terminal segment from completing, which is what unblocks its descendants and lets a draining child close.
The child hands over every entry it received before it reports the end of the topic, so only a chain that can no longer finish is abandoned.
The broker reports the end of the topic only once every entry is acknowledged, so this applies after a cumulative acknowledgement of a later entry covered the chain's first chunk; a chain whose first chunk stays unacknowledged keeps the segment from completing, because nothing abandons or acknowledges it.
A chain on a segment that is still live has no expiry: it stays open until the child closes or the aggregate resynchronizes.

### Concurrent receive and batch ordering

`receive(&self)` and `receive_batch(&self, policy)` allow concurrent callers.
Each message is reserved once, and reservation/dequeue order is linearized under aggregate state; future completion order and per-waiter FIFO are unspecified.
Callers that need processing completion in dequeue order keep one receive outstanding.

Cancellation before reservation consumes nothing.
Cancellation after reservation returns an owned delivery synchronously or puts the same authority back at its original dequeue sequence.
Concurrent fencing that makes restoration impossible requests aggregate resynchronization instead of silently losing the delivery.
After its first-message wait, a batch reserves and removes its complete count/byte-bounded set atomically, so another receive cannot interleave inside the returned batch.

### Positions, acknowledgements, transactions, and seek

`DeliveryToken` binds one live delivery to the consumer instance, controller and child incarnations, source, ordinary id, delivery epoch, and dequeue sequence.
Foreign, pre-seek, pre-rebalance, or retired-source tokens fail before wire I/O unless that source is deliberately retained for drain.

`StreamMessageId` and `PositionVector` use Magnetar's strict version-1 `MSTR` binary envelope.
Ordinary `MessageIdData` has no scalable segment field; scalable identity is the canonical source carried by these values.
`DeliveryToken` is not serializable, and deserialization restores a position value rather than live acknowledgement authority.
The canonical ordinary-id component is capped at 64 KiB on construction and decode, before a value can enter aggregate state.

The aggregate supports individual acknowledgement, batch acknowledgement, cumulative acknowledgement of a live delivery's vector, acknowledgement of a restored `PositionVector`, negative acknowledgement, and individual or cumulative/vector acknowledgement inside a Pulsar transaction.
Vector ack fans out through segment-local semantics.
Partial failure reports confirmed and failed components; confirmed components cannot be rolled back and retry is idempotent.
Retrying the same cumulative token reconciles every source in its saved vector and omits only independently confirmed components; it does not restore receive or individual-acknowledgement authority.
When a broker dispatch carries `ack_set`, only selected batch members are exposed and their canonical ids retain that mask; individual and cumulative acknowledgement preserve the residual mask for later selected members in the same broker entry.
Cancelling an acknowledgement before the broker confirms it leaves every delivery lease in place.
Once the broker confirms, the model commits the settlement and the follow-up actions it returned (completing acknowledged segments, closing a drained segment, granting flow) run inline in the caller's future; a caller dropped before they finish hands the unfinished work to an owned task that `close()` joins, so a drained segment's close and removal still complete, and a failure of that work requests resynchronization because no caller is left to receive it.

Transactional acknowledgement registers every represented `(segment topic, subscription)` and admits every component before commit closes admission.
Commit waits for all admitted operations.
Any failed admitted registration or ack permanently poisons commit: `commit_transaction` returns `TransactionPoisoned` and sends no `EndTxn(Commit)`; abort remains available.
Commit advances participating positions only after confirmation, abort leaves cursors unchanged and permits redelivery, and an unknown outcome fails every participant closed and requires resynchronization. The first installation of an unknown outcome emits `ResyncRequired` as well as the transaction outcome; retries of retained cleanup do not repeat that resynchronization event.
The first installation also discards every message the consumer had received but not yet handed out, because each is bound to a child generation the fence has closed; `receive` then waits for the resynchronized children instead of failing on that stale queue head.
A resynchronization retires every transactional authority admitted before it, but the aggregate keeps them in the per-transaction list until the transaction ends, ahead of the authorities admitted after the reconnect.
Propagating a commit or an abort therefore skips an authority the model refuses as retired (`InvalidAggregatePhase` while fenced, `StaleAcknowledgementAuthority` after the reconnect), because it has nothing left to settle, and settles the others; the outcome is reported once, and any other refusal still fails the propagation.
Once the coordinator confirms commit or abort, an owned completion task records that terminal state and checkpoints each completed local participant action, so cancellation causes neither a second `EndTxn` nor replay of an already-issued FLOW prefix.
The aggregate keeps the record of its 1,024 most recently propagated transactions and evicts the oldest first, so a repeated outcome for a transaction inside that window is answered without propagating again; a record whose propagation failed stays until it is retried or the consumer closes, as does the facade's own entry for that transaction, and `close()` drops them all.
A participant that refuses a confirmed outcome (an aggregate closed while its handle is alive) keeps the client's coordinator entry so a retried commit resumes; once every participant left in such an entry is dropped, the next `new_transaction` reclaims the entry, and a further commit or abort of that transaction answers `UnknownTransaction` ([ADR-0138](../specs/adr/0138-forget-abandoned-transaction-requests-and-reclaim-unfinishable-coordinator-entries.md)).

Vector seek is limited to the exact current layout epoch and every currently owned, attached active leaf.
It rejects an omitted source and any live receive, batch, delivery, or transactional-ack reservation.
It cannot cross a layout transition, rewind a sealed or remote ancestor, or infer earliest/latest for an omitted segment.
A chunk position is projected to its first chunk, while a batch position is projected to the residual suffix in `ack_set`; The wire handler ignores the richer batch/chunk fields on `CommandSeek`, so they are not transmitted as authority.
Both runtimes stage every child SEEK before awaiting any child response.
A staged seek that is never awaited, because an earlier one failed or the caller was dropped first, is cancelled on its child connection, so the broker's late reply is ignored there instead of being stored for the life of that connection; an awaited one whose caller is dropped is handed to the connection instead (ADR-0133).
A successful seek clears pre-seek buffers and invalidates old tokens; any child failure leaves the aggregate resynchronization-required.
It also discards each child's confirmed cumulative-acknowledgement watermark, because the broker cursor no longer sits where that watermark was confirmed: a cumulative or vector acknowledgement of a replayed position at or below the pre-seek watermark admits a component and reaches the broker, instead of returning success with no wire acknowledgement and no lease release.

### Ownership handoff, routing, and close

When assignment removes a source, the aggregate stops new FLOW and receive reservations, fences old child completions, and keeps the child as an acknowledgement target for already permitted, reserved, or delivered work.
That drain is bounded by the aggregate memory budget and unbounded in time: if the application never resolves a delivery, handoff may wait forever.
The replacement opens only after the old `Exclusive` child confirms release.
When an assigned active parent becomes sealed without replacement placement, its existing connected child instead drains under the same generation until terminal and retained work settle.
The broker may emit that shape for sealed segments, so the aggregate does not attempt an unrouteable parent reopen; every other routeable descriptor change uses the replacement fence.
If the retained connection fails before completion, normal child-failure resynchronization applies and no sealed authority is synthesized.
Once locally complete, a sealed segment can remain or reappear in a complete assignment without reopening an ordinary child or claiming pending ownership; active gains in that assignment still attach.

A gained source remains observable as `PendingOwnership` while another process owns the old child.
Each subscribe attempt is bounded by the ordinary operation deadline, while `ConsumerBusy` schedules another provider-timed attempt as long as the assignment remains current.

Direct controller and segment routing selects the broker-authored authority matching the bootstrap transport: plaintext remains plaintext and TLS remains TLS.
Every target passes the existing redirect allow-list before credentials are reused.
GA may omit the controller URL before leader election publishes one; only then does registration reuse the already-authenticated direct bootstrap, matching the official V5 client.
Missing segment authority, a transport mismatch, a rejected published target, or proxy-any-broker controller registration still fails closed; the client neither guesses another target nor downgrades TLS.

Explicit close through any clone is globally definitive locally and awaits typed-route, task, and child cleanup; final drop fences synchronously on a best-effort basis and never blocks or spawns.
On GA, close marks in-flight registrations to leave after their subscribe responses arrive, then sends `CommandScalableTopicUnsubscribe` (type 82) and completes local teardown without waiting for its broker response. M1 has no unsubscribe command and retains its connection-close cleanup behavior. A cancelled registration retains its fixed-size request record until the response or physical connection reset; these control-plane records sit outside the aggregate receive budget, and the low-level connection API has no admission cap.

### Scalable topics consumer registration

A layout says what segments exist; an **assignment** says which of them are yours.
Resolving a topic does not grant a share of it — that comes from registering with the controller leader:

1. `PulsarClient::scalable_topic_subscribe(topic, subscription, consumer_name, consumer_id, type)` emits `CommandScalableTopicSubscribe`.
2. The controller leader persists the registration and answers with the initial `ConsumerAssignment` — a `layout_epoch` plus the `segment://...` topics this consumer owns.
3. After every rebalance (a peer joining or leaving the subscription, or a segment split / merge) the broker pushes `CommandScalableTopicAssignmentUpdate`, reconciled as a new full assignment and an attachment delta.

Changed assignments at the same `layout_epoch` are valid because that epoch versions the DAG, not group membership.
Within one controller incarnation they apply in wire order; exact duplicates are discarded and lower epochs fail closed.
On reconnect the validated subscribe response is the replacement incarnation's baseline, buffered pre-response pushes replay on top, and old-incarnation work is fenced.

The low-level wire enum offers `Stream` and `Checkpoint`, but the public aggregate implements only StreamConsumer.
`QueueConsumer` and `CheckpointConsumer` remain out of scope under ADR-0120.

### Scalable topics namespace watch

`PulsarClient::watch_scalable_topics(namespace, property_filters)` opens a watch over the set of scalable topics in a namespace matching a (possibly empty) set of AND property filters.
The broker answers with a full snapshot and then pushes incremental diffs.
A diff applies `removed` **before** `added`, which is the order upstream specifies: applying them the other way round would drop a topic named in both lists.

### Transaction-coordinator discovery

PIP-473 lets a v5 client discover which broker serves each transaction-coordinator partition through `CommandWatchTcAssignments`, instead of resolving the coordinator topic by lookup.
It is negotiated on its **own** feature flag, `supports_tc_metadata_discovery` — a broker may serve scalable topics without it, so `supports_scalable_topics` alone does not unlock the watch.
The `scalable` routing bit PIP-473 adds to the PIP-31 transaction commands is sent **absent**, which selects the legacy coordinator this client speaks today.

### High-level layout changes and the raw diagnostic event

The assignment-driven aggregate does not drop on a split, merge, add, or removal. It validates the replacement DAG atomically, reconciles the authoritative assignment, opens gained children, drains lost children, and applies the selected ancestry barrier before granting FLOW.
Controller loss starts an incarnation-fenced replacement lookup/registration flow; an invalid regression or unrouteable replacement moves the aggregate to observable resynchronization-required state rather than accepting stale authority.
When the broker closes the retained DAG watch, the aggregate re-resolves it in place.
A failed reopen is classified like every other control-plane failure: only physical connection closure, explicit route closure and peer closure fail the aggregate on the spot.
A lookup timeout, a lookup the broker rejected before its baseline, a replaced connection, a rejected assignment or a model rejection of the aligned replacement instead requests resynchronization, and the reconnect loop then applies its own rules to the replacement lookup and registration.
The replacement waits for the broker to push whichever epoch (layout or assignment) it lacks before it applies; like the reconnect loop's alignment, that wait has no deadline of its own.
Closing or dropping the aggregate interrupts the wait: close removes the controller registration, so no assignment push could ever complete it, and an uninterrupted wait would leave `close()` joining the control task forever and a dropped aggregate holding its DAG session and controller route.
Resynchronization marks reconnect intent before old-child teardown and waits for confirmed children and in-flight opens to finish. It registers the same logical consumer id with a newer local incarnation without logical unsubscribe, then synchronously retires the old local authority after success. Aggregate retries retain terminal cleanup capabilities for admitted attempts, deduplicated by physical connection and latest local incarnation; a rejected or timed-out attempt loses its assignment authority without logical unsubscribe. Successful handoff carries outstanding cleanup capabilities forward. Terminal close and failed or cancelled publicly owned replacements perform logical-leave cleanup after tracked subscribe responses settle. These control-plane capabilities and pending request records are outside the receiver byte budget; their cardinality follows the physical connections encountered, without a fixed connection cap. A late server registration can still reattach an older connection because the GA protocol has no broker-side incarnation term; local late responses and pushes cannot restore rejected authority. Direct `Connection` callers retain responsibility for explicit terminal registration removal after a rejection.

A successful ordinary SEEK response from a retired child generation is rejected before it can restore aggregate FLOW. The adapter releases the aggregate state lock after checking the generation and before invoking resynchronization recovery; that recovery acquires the same lock independently.

The low-level raw layout-session API still emits `DagUpdated` and `DagChangedDuringConsume` classifications for diagnostics and `magnetarctl topic-info`-style tooling.
Those raw events are not the high-level `StreamConsumer` lifecycle contract and are never duplicated into an owned aggregate route.

### Scalable topics lookup auto-creation

Pulsar 5.0.0 added `create_if_missing` (field 3, default `true`) to `CommandScalableTopicLookup`.
On the 5.0.0-M1 milestone a lookup of a missing `topic://` topic failed with "Scalable topic not found" (`DagWatchSession.java:127-137` at `v5.0.0-M1`); on 5.0.0 a lookup that leaves the field unset creates the topic, gated by the broker's and namespace's topic auto-creation policy (`DagWatchSession.java:138-157` at `v5.0.0`).
An existing topic ignores the flag.
Measured on 2026-10-12 against standalone brokers, `magnetarctl topic-info topic://public/default/never-created` resolves a one-segment layout on `apachepulsar/pulsar:5.0.0` and an admin `GET /admin/v2/scalable/public/default/never-created`, 404 before the lookup, then returns the persisted topic; on `apachepulsar/pulsar:5.0.0-M1` the command fails with "Scalable topic not found".

The caller chooses, and magnetar writes the choice **explicitly** on every lookup, `true` and `false` alike, so a lookup means the same thing to a 5.0.0 broker whether or not the field's default moves again.
A 5.0.0-M1 broker skips the unknown field.

- **`PulsarClient::scalable_stream_consumer` sends `true`.**
  It opens a consumer on an explicit single topic, which is what the Java v5 client does on every such path (`DagWatchClient.java:77-79`, `Commands.java:1793-1799`, at `v5.0.0`).
- **`PulsarClient::lookup_scalable_topic` sends `false`.**
  It is the read-only path behind `magnetarctl topic-info`, and a diagnostic lookup of a mistyped name must not create a topic.
  A missing topic is reported as not found because the lookup explicitly sends `false`.
  The upstream schema comment limits the `true` default to explicit single-topic producers and consumers.
- **`scalable_topic_subscribe` is unchanged.**
  It sends `CommandScalableTopicSubscribe`, which has no such field.
- **A namespace (multi-topic) consumer must send `false`** too, as the Java client's does (`MultiTopicQueueConsumer.java:169`), so a reconnecting per-topic watch cannot resurrect a deleted topic.
  magnetar has no such consumer yet.

The flag is a `create_if_missing: bool` parameter of `Connection::open_scalable_topic_session`, of `Client::scalable_topic_lookup` on both runtimes, and of the `ScalableTopicsApi::scalable_topic_lookup` trait method ([ADR-0093](../specs/adr/0093-pip-460-upstream-wire-surface.md) amendment 2026-10-12).
`scalable_stream_consumer` uses the owned builder from [ADR-0120](../specs/adr/0120-assignment-driven-m1-hardened-stream-consumer.md) on both engines. The read-only lookup test exercises `false`; the aggregate consumer tests exercise `true` through the façade and runtime layers.

### Scalable topics out of scope

`StreamConsumer` supports PIP-486 bucket ranges and sticky `Key_Shared` child subscriptions, including more keyed owners than assigned segments, and sends `CommandScalableTopicUnsubscribe` when closing a scalable subscription. The send is ordered after any pending subscribe response; local close does not wait for the unsubscribe response. `QueueConsumer` and `CheckpointConsumer`, multi-topic scalable aggregates, and a distributed assignment generation/controller term remain out of scope.
Proxy-any-broker controller registration also remains unsupported until upstream defines leader routing and a real proxy StreamConsumer e2e passes.

The implementation does not claim these upstream contracts are solved:

| Issue                                                                | Gap                                                                    | Current bounded behavior                                                                                                                                             |
| -------------------------------------------------------------------- | ---------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [apache/pulsar#26272](https://github.com/apache/pulsar/issues/26272) | Upstream M1 lacks logical unregister on a pooled controller connection | GA `StreamConsumer` stages unsubscribe after registration settles without making its response a local close gate; M1 keeps the documented connection-close fallback. |
| [apache/pulsar#26273](https://github.com/apache/pulsar/issues/26273) | No assignment generation/controller term across connections            | Local incarnations fence stale work without claiming a distributed term.                                                                                             |
| [apache/pulsar#26274](https://github.com/apache/pulsar/issues/26274) | No complete cross-member/deep-DAG completion contract                  | Strict requires local proof; BrokerManaged names its weaker cross-member guarantee.                                                                                  |
| [apache/pulsar#26275](https://github.com/apache/pulsar/issues/26275) | Proxy-any-broker registration does not establish leader routing        | Direct validated routing is supported; proxy registration fails closed.                                                                                              |

For a GA assignment with non-empty PIP-486 `bucket_ranges`, each assigned range is attached through a sticky `Key_Shared` child with `entryBucketDispatch = true`; cumulative acknowledgements are translated into individual tracked message IDs. Empty ranges use the ordinary exclusive-child path. The M1 wire surface has neither bucket metadata nor the unsubscribe command, so the M1 implementation retains its connection-close cleanup behavior.

### Scalable topics broker compatibility

The surface is negotiated **per connection**, in both directions:

1. A client compiled with `scalable-topics` sets `CommandConnect.feature_flags.supports_scalable_topics = true`.
2. The broker answers on `CommandConnected.feature_flags`.
3. Every scalable-topic command is gated on that answer.
   Against a peer that did not advertise support, opening a session returns `ScalableTopicError::BrokerUnsupported` and **writes nothing to the wire**.

That covers a **Pulsar 4.x** broker, which has no PIP-460 surface at all, and a **5.x** broker started with `scalableTopicsEnabled=false`.
The capability is a feature flag, not a protocol-version bump: upstream's `ProtocolVersion` still tops at `v21` in 5.0.0, and the client advertises exactly that.

There is also a wire-level compatibility path in the other direction.
For a regular, unmigrated topic the broker answers with a **synthetic single-segment layout** whose segment carries `legacy_topic_name`, wrapping the ordinary `persistent://...` topic; `SegmentDescriptor::is_legacy()` surfaces it.

### Scalable topics vendored wire commands

The commands are vendored, not hand-written: `crates/magnetar-proto/proto/PulsarApi.proto` is pinned at `apache/pulsar` `b7b03f72` (`v5.0.0`) and `pb/pulsar.proto.rs` is generated from it, so there is no separate module and no bespoke envelope — a scalable-topic frame is an ordinary `BaseCommand` frame.
Refreshing it is a dedicated `cargo run -p xtask -- vendor-proto --rev <sha>` commit per [ADR-0026 §D4](../specs/adr/0026-design-decisions-d1-d4-from-fdb-pulsar-codex-review.md).

Before [ADR-0093](../specs/adr/0093-pip-460-upstream-wire-surface.md) these commands lived in a hand-maintained `pb/scalable_topics.rs` written against the then-`Draft` proposal. Every field number, message shape, and lifecycle assumption in it turned out to differ from what upstream shipped, and because the test fakes implemented the same projection the whole suite was green against bytes no broker could parse.
That module is deleted; ADR-0093 records the divergence.

### Scalable topics feature flag

`scalable-topics` on the `magnetar` crate, **default off**. Compiling without it leaves the non-scalable surface bit-for-bit unchanged on the wire.
The feature gates the **client surface** only — the generated wire types are always compiled, since `pb/pulsar.proto.rs` is not feature-gated.
The CLI picks it up via `--features magnetarctl/scalable-topics`.

### Scalable topics test and coverage evidence

| Layer            | Evidence                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| ---------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Proto            | Complete DAG, aggregate lifecycle/budget, authority, `MSTR`, transaction, and seek suites under `magnetar-proto`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| Tokio + Moonpool | Matched runtime integration suites for typed routes, children, receive/ack, ownership, close, and plaintext/TLS controller routing.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| Stateful fake    | `magnetar-fakes::m1` models controller plus segment endpoints, assignments, ordinary data-plane commands, failures, transactions, drain, and resource counts using generated Pulsar 5.0.0 frames.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| Differential     | 32 paired public aggregate scenarios, fourteen baseline and eighteen advanced, across `stream_consumer_equivalence.rs` and `stream_consumer_advanced_equivalence.rs`, plus one public type/value test.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| Real GA e2e      | With `--features scalable-topics`, `e2e_hardened_scalable_stream_consumer_contract` compiles and is discovered; when Docker is available it runs the public builder, typed multi-segment delivery, vector ack, broker-effective inclusive vector-seek replay, transaction commit/abort, single-member split progression in Strict mode, BrokerManaged cross-member behavior, direct-bootstrap controller fallback when GA omits its controller URL, reachable broker-authored segment authorities matching the bootstrap transport, and close residue against `apachepulsar/pulsar:5.0.0`. First transaction creation looks up coordinator partition 0 and handshakes on the bootstrap connection, matching the existing Tokio path; this does not establish Java-equivalent per-connection TC handshakes after multi-broker redirects or reconnects. Broker-controlled assignment timing also means this does not isolate client-side Strict gating or prove same-cluster multi-broker routing. |

The real GA contract suite is ordinary, unignored E2E coverage. The inventory in [testing.md](testing.md) includes the multi-owner bucket-sharing contract as well as the single-consumer contract. Runtime-specific execution results belong to the pull-request validation record.

Patch coverage uses seven-plus-one isolated domains: Moonpool+differential owns the seven shared/sim packages, while Tokio unit/integration+differential owns only the Tokio adapter package (ADR-0121).
Façade Docker e2e targets do not execute in either domain; `magnetar-admin`, `magnetarctl`, and other unowned packages remain advisory `not gated`.
Each report is retained from domain scratch through the verdict before atomic diagnostic publication.
A gated record-less file containing a non-test function body now hard-fails even if its crate emitted sibling records; genuinely non-executable files remain advisory.
`check-sim-coverage` diffs `<merge-base>..HEAD` and cannot validate uncommitted worktree changes.
The complete implementation diff must be represented by `HEAD` and the enforcing gate rerun before a green result is acceptance evidence for this surface.

### Scalable topics references

- [ADR-0120](../specs/adr/0120-assignment-driven-m1-hardened-stream-consumer.md) — the current high-level assignment, delivery, ordering, budget, authority, and lifecycle contract.
- [ADR-0121](../specs/adr/0121-isolate-moonpool-and-tokio-coverage-evidence.md) — the amended coverage topology and provenance contract.
- [ADR-0095](../specs/adr/0095-ignore-a-re-sent-scalable-layout-epoch.md) — duplicate raw layout snapshots are idempotent.
- [ADR-0093](../specs/adr/0093-pip-460-upstream-wire-surface.md) — the upstream wire surface and per-connection negotiation.
- [ADR-0031](../specs/adr/0031-pip-460-scalable-subscription-scope.md) — historical original scope, superseded first on wire by ADR-0093 and then on the assignment-driven data-plane decision by ADR-0120.
- [assignment-driven StreamConsumer proposal](../specs/proposals/feat-m1-hardened-stream-consumer.md) — implemented aggregate map and evidence.
- [Historical PIP-460 proposal](../specs/proposals/pip-460-scalable-topics.md) — projected wire delta and original test plan.
- [ADR-0024](../specs/adr/0024-cross-runtime-test-and-coverage-policy.md) — the four-layer test plan.
- Upstream [PIP-460](https://github.com/apache/pulsar/blob/master/pip/pip-460.md).

---

## Athenz auth provider

The [`magnetar-auth-athenz`](../crates/magnetar-auth-athenz/) crate ships the client side of Apache Pulsar's Athenz authentication method: the tenant signs an N-token / OAuth2 `client_assertion` JWT with its RSA private key, exchanges it at the Athenz ZTS endpoint for a role token, and presents the role-token bytes as the Pulsar CONNECT `auth_data` payload.

This section covers the **client-side configuration matrix** — which backend signs the JWT, how to wire it from the [`magnetar`](../crates/magnetar/) façade, and what the deterministic-signature guarantee buys callers that run the moonpool simulation engine.
The as-built design — the testability seams (`ensure_role_token`, injected `wall_clock`, the pluggable `ZtsClient` trait) and the aws-lc-rs / ring RS256 JWT exchange — is locked in [ADR-0041](../specs/adr/0041-athenz-provider-testability-seams.md), which supersedes the originally-proposed [ADR-0030](../specs/adr/0030-athenz-zts-round-trip-scope.md); the cross-workspace crypto-provider selection is locked in [ADR-0035](../specs/adr/0035-pluggable-crypto-provider.md).

### Athenz surface at a glance

```text
AthenzProvider::with_role_token(config, role_token)   ← out-of-band sidecar (pinned token)
AthenzProvider::with_default_signer(config)            ← in-tree backend + HttpZtsClient
AthenzProvider::builder()                              ← custom signer / ZtsClient / wall_clock
    .config(config).signer(signer).zts_client(client).build()
```

The refresh + cache state machine lives on the provider: `ensure_role_token(now: Instant)` performs a ZTS exchange when the cache is missing or within `refresh_margin` of expiry; `needs_refresh(now)` queries that decision; `AuthProvider::initial()` returns the cached role-token bytes (or `AuthError::Unsupported` before the first fetch).

- `with_role_token` skips the JWT signer entirely — useful when a sidecar (`zts-agent`, custom mint service) already holds the role token; the pinned token never expires and `ensure_role_token` is a no-op.
- `with_default_signer` wires the cfg-active in-tree signer to a production [`zts::HttpZtsClient`].
- `builder()` is the general path: supply a custom [`zts::JwtSigner`] (HSM, `jsonwebtoken`, …), a custom [`zts::ZtsClient`] (the deterministic-simulation tests inject a scripted fake here), and an injected `wall_clock` for reproducible JWT `iat` / `exp`.

### Athenz crypto-provider matching

The two concrete signer backends are gated on the same feature flags that select the rustls crypto provider (ADR-0035).
The mapping is deliberately 1:1 so a single feature flip switches every consumer (rustls + Athenz signer + PIP-4 message encryption) at once and the workspace stays internally consistent.

| Workspace feature            | rustls provider                          | Athenz signer            | PIP-4 message crypto |
| ---------------------------- | ---------------------------------------- | ------------------------ | -------------------- |
| `crypto-aws-lc-rs` (default) | aws-lc-rs (with post-quantum hybrid KEX) | [`AwsLcRsSigner`]        | aws-lc-rs (always)   |
| `crypto-ring`                | ring                                     | [`RingSigner`]           | aws-lc-rs (always)   |
| `crypto-openssl`             | rustls-openssl                           | _none_ (use [`builder`]) | aws-lc-rs (always)   |
| `crypto-fips`                | aws-lc-rs FIPS                           | _none_ (use [`builder`]) | aws-lc-rs (always)   |

`crypto-openssl` and `crypto-fips` do not currently ship an Athenz signer because:

- `crypto-openssl` carves OpenSSL into the graph **only** as a transitive dep of `rustls-openssl` (ADR-0035 §4 `deny.toml` `wrappers = [...]` carve-out).
  Adding an `openssl`-backed signer would re-open the ban; callers wanting it should use [`builder`] with their own `openssl::sign` implementation.
- `crypto-fips` already pulls aws-lc-rs (FIPS module).
  FIPS callers who also want the in-tree signer should enable `crypto-aws-lc-rs` + `crypto-fips` simultaneously; the cfg cascade picks the FIPS-validated aws-lc-rs provider for rustls and the same library backs the signer (FIPS-validated RSA sign path).

When both `crypto-aws-lc-rs` and `crypto-ring` are enabled (e.g. `--all-features`) the cfg cascade in [`crates/magnetar-auth-athenz/src/jwt_signer/mod.rs`](../crates/magnetar-auth-athenz/src/jwt_signer/mod.rs) picks aws-lc-rs first, matching the ADR-0035 priority `aws-lc-rs > fips > openssl > ring`.
The ring path stays compiled and publicly callable via [`RingSigner`] in case a downstream consumer wants to instantiate it explicitly.

[`AwsLcRsSigner`]: ../crates/magnetar-auth-athenz/src/jwt_signer/aws_lc_rs.rs
[`RingSigner`]: ../crates/magnetar-auth-athenz/src/jwt_signer/ring.rs
[`builder`]: ../crates/magnetar-auth-athenz/src/lib.rs

### Athenz usage

#### From the façade with the default backend

```rust
use magnetar_auth_athenz::{AthenzConfig, AthenzProvider};

let config = AthenzConfig {
    tenant_domain:    "mydomain".to_owned(),
    tenant_service:   "myservice".to_owned(),
    provider_domain:  "pulsar.tenant".to_owned(),
    key_id:           "key0".to_owned(),
    private_key_pem:  std::fs::read_to_string("tenant.pkcs8.pem")?,
    zts_url:          "https://zts.example.com:4443/zts/v1/".to_owned(),
    principal_header: None,
    role_header:      None,
};
let provider = AthenzProvider::with_default_signer(config)?;
// pump the cache before the connection's first use; `now` is the
// engine-snapshotted monotonic instant (sans-io clock injection).
provider.ensure_role_token(std::time::Instant::now()).await?;
```

Requires `magnetar-auth-athenz` to be built with both `crypto-aws-lc-rs` (or `crypto-ring`) **and** `zts`.
The façade's `auth-athenz-zts` feature propagates `zts`; the workspace's `crypto-*` features propagate the matching backend.

#### Athenz with a caller-supplied signer

```rust
use std::sync::Arc;
use magnetar_auth_athenz::{AthenzConfig, AthenzProvider, zts::{HttpZtsClient, JwtSigner, ZtsGrant}};

#[derive(Debug)]
struct HsmSigner { /* ... */ }
impl JwtSigner for HsmSigner { /* ... */ }

let signer: Arc<dyn JwtSigner> = Arc::new(HsmSigner { /* ... */ });
let client = Arc::new(HttpZtsClient::new(&config.zts_url, ZtsGrant::default())?);
let provider = AthenzProvider::builder()
    .config(config)
    .signer(signer)
    .zts_client(client)
    .build()?;
```

The `ZtsClient` trait is the HTTPS seam: production wires [`zts::HttpZtsClient`], while the moonpool / differential test layers inject a scripted fake so the refresh + cache mechanics are exercised without an HTTP endpoint (ADR-0030 §moonpool, ADR-0041).

### Athenz ADR-0030 close-out: zeroization

Both backends wrap the parsed PKCS#8 DER bytes in [`zeroize::Zeroizing`] so the secret material is wiped from memory when the signer drops.
The aws-lc-rs / ring `RsaKeyPair` types themselves are opaque wrappers around C-allocated `EVP_PKEY` / BIGNUM structures and cannot be made `Zeroize`-friendly from Rust.
The implementation therefore stores the **DER bytes** under `Zeroizing<Vec<u8>>` and reconstructs the keypair on each sign.
The trade-off:

- **Cost.** One PKCS#8 ASN.1 parse + RSA structure rebuild per sign call.
  Negligible alongside the 2048-bit modular exponentiation that the signature itself drives.
- **Benefit.** A hard guarantee that the parsed private key does not linger in memory after the signer drops, closing the deferral recorded in [ADR-0030 §Security implications (a)](../specs/adr/0030-athenz-zts-round-trip-scope.md).

The `AthenzConfig::private_key_pem` field itself is **not** zeroized — the PEM string is owned by the caller's configuration scope and is expected to be redacted via the `Debug` impl (`<redacted>` sentinel) rather than wiped on drop.
Callers handling rotating secrets should zero their own PEM after constructing the signer.

### Athenz deterministic signatures

RSASSA-PKCS1-v1_5 with SHA-256 is deterministic per RFC 8017 §8.2 — the same key + payload produces byte-identical signature bytes across calls and across libraries.
This buys two properties:

1. **moonpool reproducibility.** With `wall_clock` frozen at the call site (sans-io clock injection per [ADR-0011](../specs/adr/0011-clock-injection-sans-io.md)) the entire JWT emission is bit-for-bit deterministic.
   The same `(seed, commit)` pair always produces the same network bytes — load-bearing for the [moonpool-engine](moonpool-engine.md) chaos pack.
2. **Cross-backend equivalence.** aws-lc-rs and ring must produce identical signature bytes for the same key + payload.
   Pinned by the [`magnetar_auth_athenz::jwt_signer::ring::tests::cross_backend_signature_byte_identity`](../crates/magnetar-auth-athenz/src/jwt_signer/ring.rs) test (gated on both features enabled).
   If this assertion ever fails, that is a bug in one of the libraries (we have produced a reproducer).

### Athenz end-to-end testing against a real ZTS

End-to-end coverage lives in [`crates/magnetar/tests/e2e_athenz_zts.rs`](../crates/magnetar/tests/e2e_athenz_zts.rs) behind `feature = "auth-athenz-zts"`; per [ADR-0046](../specs/adr/0046-e2e-tests-as-casual-no-feature-flag-no-ignore.md) the file carries no `e2e` feature and no `#[ignore]`, so it runs on every `cargo test --all-features`.
Run the file in isolation with:

```sh
cargo test --features auth-athenz-zts \
  -p magnetar --test e2e_athenz_zts -- --nocapture
```

#### Athenz hybrid fixture shape

The Athenz ZTS server is operationally non-trivial to spin up in one container — the upstream image expects a co-deployed ZMS (manager), per-tenant public-key seeding via the ZMS admin REST, and a chained TLS server certificate (Athenz's [`make deploy-dev`](https://github.com/AthenZ/athenz/blob/master/docker/README.md) orchestrates four containers + a cert-bootstrap pre-flight that together take ~15 minutes to build).
The test file therefore takes a hybrid shape:

| Test                                                       | Fixture                                     | What it proves                                                                                                                                                                                    |
| ---------------------------------------------------------- | ------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `e2e_athenz_zts_refresh_then_cached_initial`               | wiremock-stub                               | `ensure_role_token` populates the cache; `AuthProvider::initial()` returns the cached bytes; bearer header is a compact-JWS three-segment payload from the §3 signer.                             |
| `e2e_athenz_zts_expiry_aware_refresh_fires_on_near_expiry` | wiremock-stub                               | Driving the injected `now: Instant` past the cached deadline (`t0 + ttl − refresh_margin`) triggers a fresh exchange and rotates the cached bytes — no wall-clock wait.                           |
| `e2e_athenz_zts_cached_token_used_on_auth_challenge`       | wiremock-stub                               | `AuthChallengeState::handle_challenge` routes through `respond_to_challenge`, which echoes the cached role-token bytes verbatim; no extra ZTS round-trip.                                         |
| `e2e_athenz_zts_image_pulls_and_serves_status`             | Docker (`athenz/athenz-zts-server:1.12.47`) | CI's required pre-pull verifies image availability. The test attempts startup and port mapping; without a co-deployed ZMS it can report the expected bootstrap failure and pass before readiness. |

The wiremock tests run against a real `reqwest` client + real HTTP server (deterministic responses, no Docker dep — wiremock binds an ephemeral local port).
They cover every behavioural assertion the follow-up `/goal` enumerates.
The Docker probe wires the upstream image into the e2e surface so a downstream consumer with a fully-bootstrapped ZMS+ZTS topology can layer their own pre-seed step on top.

#### Athenz full ZMS+ZTS topology

Full ZMS+ZTS+cert-bootstrap testing requires running the Athenz `make deploy-dev` topology as a shared CI fixture (four containers, MySQL persistence, a CA hierarchy, ZMS-side `zms-cli add-public-key` seeding for the tenant).
Adding it would replace the lightweight Docker reachability probe with a full multi-container compose fixture similar to [`crates/magnetar/tests/fixtures/docker-compose.replicated-subs.yml`](../crates/magnetar/tests/fixtures/docker-compose.replicated-subs.yml).
That work is out of scope for the current Athenz surface.

### Athenz cross-runtime test coverage (ADR-0024)

The testability seams (injected `wall_clock`, the `ZtsClient` trait, and `ensure_role_token(now)`) let the Athenz provider carry the full four-layer coverage ADR-0024 mandates — the same bar SASL meets:

| Layer            | File                                                                                                                                   | What it pins                                                                                                                                                              |
| ---------------- | -------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| (a) unit         | [`src/lib.rs`](../crates/magnetar-auth-athenz/src/lib.rs) / [`src/zts.rs`](../crates/magnetar-auth-athenz/src/zts.rs)                  | `build_claims` populates `iss`/`sub`/`kid` + the `iat`/`exp` window; `needs_refresh` cache transitions; `HttpZtsClient` URL validation.                                   |
| (b) tokio        | [`magnetar-runtime-tokio/tests/athenz_zts_round_trip.rs`](../crates/magnetar-runtime-tokio/tests/athenz_zts_round_trip.rs)             | The real `HttpZtsClient` against a `wiremock` ZTS stub: mint+cache, cache-hit absorption, expiry-driven rotation.                                                         |
| (c) moonpool     | [`magnetar-runtime-moonpool/tests/athenz_refresh_edge.rs`](../crates/magnetar-runtime-moonpool/tests/athenz_refresh_edge.rs)           | A scripted `ZtsClient` fake + injected `now: Instant`: refresh fires exactly at the virtual deadline; `with_role_token` bypass; ZTS failure leaves the cache un-poisoned. |
| (d) differential | [`magnetar-differential/tests/athenz_auth_data_equivalence.rs`](../crates/magnetar-differential/tests/athenz_auth_data_equivalence.rs) | Two independently-built providers on the same `(now, action)` schedule mint byte-identical JWTs and cache byte-identical CONNECT `auth_data`.                             |

The moonpool / differential layers never speak HTTPS — they inject the scripted `ZtsClient` fake, exactly as [ADR-0030 §moonpool](../specs/adr/0030-athenz-zts-round-trip-scope.md) and [ADR-0041](../specs/adr/0041-athenz-provider-testability-seams.md) prescribe — while the aws-lc-rs signer still mints a real, deterministic RS256 JWT.

### Athenz — what is _not_ here

- **ES256 (EC) keys.** The /goal mentioned ES256 as a fallback for EC keys, but Pulsar's Athenz integration and the Athenz Java client itself only emit RS256.
  The shape is ready (the JWS header builder already takes the alg as a parameter) but no consumer requests ES256 today.
- **SVC-token flow.** Out of scope per [ADR-0030](../specs/adr/0030-athenz-zts-round-trip-scope.md).
  Requires ZMS-side provisioning and an `instance_id` claim that the current `ZtsClaims` struct does not model.
