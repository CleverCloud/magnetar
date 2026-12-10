# ADR-0162 — Keep the broker's error code typed on the engine-generic façade paths

- **Status**: Accepted
- **Date**: 2026-12-10
- **Decider**: Florentin Dubois
- **Tags**: facade, error-handling, partitioned-producer, partition-metadata, issue-945

## Context

[Issue #945](https://github.com/CleverCloud/magnetar/issues/945), parts 2 and 3: a client that uses `client.partitioned_producer(topic)` directly cannot match on the broker's error code.

The engine-generic façade surfaces know an engine's error only as an associated type (`ProducerApi::Error`, `BrokerMetadataApi::Error`, `CreateProducerApi::Error`, `SubscribeApi::Error`), and before this decision every one of them stringified it into `PulsarError::Other`:

- `PartitionedProducer::send` through `engine::producer_send_error` (`"send: {err}"`, unless the child was broker-terminal, issue #935), `PartitionedProducer::close` (`"close: {e}"`) and `PartitionedProducer::flush` (`"flush: {e}"`).
- `PulsarClient::partitions_for_topic` (`"partitions_for_topic: {err}"`), which is also the lookup of `PartitionedConsumerBuilder::subscribe` and of the three `refresh_partitions` helpers.
- The partition-metadata lookup and the per-partition producer open of `open_partitioned_with_metadata` (`PartitionedProducerBuilder::create`).
- The same two calls in the bare `ProducerBuilder::create` (ADR-0051's metadata pre-check, then the open), and `ConsumerBuilder::subscribe`, which is the per-partition subscribe of `PartitionedConsumer` and `MultiTopicsConsumer`.

A caller therefore could not tell a transient refusal (`ServiceNotReady` while a bundle moves, `TooManyRequests`, a producer quota) from a permanent one (`TopicNotFound`, `AuthorizationError`, `TopicTerminatedError`) without parsing a message.
The runtimes do carry the code: the tokio engine reports `ClientError::Broker { code, message }` (and `SendRejected` for a publish), the moonpool engine `ClientError::Broker { code, message }` for both, and the tokio-specific `PartitionedProducerBuilder::create_with_encryption` already returned the tokio error unchanged.

`PulsarError` is not `#[non_exhaustive]`; it already wraps the tokio engine's error as `PulsarError::Client(ClientError)`, and `PulsarError::Terminated` was added in a minor release for issue #935.

Alternatives considered:

1. **Lift by downcasting the associated error type in one façade function** (chosen).
   `PulsarError::from_engine_error<E: Error + Send + Sync + 'static>(err)` boxes the error and downcasts it to each built-in engine's `ClientError`.
   No trait changes, one place to maintain, and a custom engine that reuses a built-in error type is typed for free.
2. **A provided lifting method on each engine trait** (`ProducerApi`, `CreateProducerApi`, `BrokerMetadataApi`, `SubscribeApi`), defaulting to the stringified `Other` and overridden by the two engines.
   Statically dispatched and open to custom engines, but it adds four public extension points whose defaults no in-tree engine uses — `BackgroundApi`, a supertrait of two of them, is not meant to be implemented outside the workspace.
   It can still be added later without breaking anything if a custom engine needs its own typing.
3. **Bound the associated `Error` types by `Into<PulsarError>`.**
   Breaks every custom engine, and `PulsarError` lives in the façade, not in the runtimes.
4. **Translate the moonpool engine's errors into the tokio engine's `ClientError`**, so both engines produce `PulsarError::Client`.
   One match shape for both engines, but it presents a moonpool failure as a tokio one, and the moonpool error has variants with no tokio counterpart (`EngineError::HandshakeFailed` / `Config`, a `ScalableRouteError` of another type, an operation-deadline expiry reported as `Other`).
5. **Re-shape the tokio engine's refusals into a new variant too.**
   Breaks every caller already matching `PulsarError::Client(ClientError::Broker { .. })`, including the `create_with_encryption` path.

## Decision

The engine-generic façade paths lift the engine error through `PulsarError::from_engine_error` instead of stringifying it.

- `PulsarError` gains `Broker { code: i32, message: String }`: a broker refusal reported by an engine whose error is not the tokio engine's `ClientError`.
- `PulsarError::from_engine_error(err)` keeps the error typed:
  - the tokio engine's `ClientError` goes through `from_client`, so `ClientError::Terminated` stays `PulsarError::Terminated` (issue #935) and everything else is `PulsarError::Client`;
  - the moonpool engine's goes through the new `PulsarError::from_moonpool` (feature `moonpool`): `Broker` becomes `PulsarError::Broker`, `Terminated` becomes `PulsarError::Terminated`, and anything else is stringified into `PulsarError::Other`;
  - any other error type is stringified into `PulsarError::Other`, as before.
- Where a path stringifies, it keeps its former context prefix (`"send: …"`, `"close: …"`, `"partitions_for_topic: …"`, `"open_producer: …"`, `"subscribe: …"`), so a custom engine's message is unchanged.
- Engine-agnostic accessors: `PulsarError::server_error_code() -> Option<i32>` reads the broker's code from `Broker`, from `Client` wrapping `ClientError::Broker` or `SendRejected`, and from a `Terminated` failure the broker answered (a negative synthetic code is `None`); `server_error() -> Option<pb::ServerError>` translates it.
  Combined with `magnetar_proto::is_retryable_broker_error(OperationKind, code)` (ADR-0080) they tell a transient refusal from a permanent one under the client's own retry policy.
  No separate `is_retryable` classifier is added: retryability in the Java client and in ADR-0080 depends on the operation, which an error value does not carry.
- Paths changed: `PartitionedProducer::send` / `close` / `flush`, `PulsarClient::partitions_for_topic` (and so `PartitionedConsumerBuilder::subscribe` and `refresh_partitions`), `open_partitioned_with_metadata`'s lookup and per-partition open, `ProducerBuilder::create`'s lookup and open, and `ConsumerBuilder::subscribe` (the per-partition subscribe of the wrapper consumers).
  `PartitionedProducer::send` and `flush` still report a broker-terminal child as `PulsarError::Terminated` first.
- Not swept, and still stringified: `TypedProducer::send` (it shares `producer_send_error`, and its differential expectation pins the stringified oversized-send shape on both engines), the moonpool-specific `create_with_encryption` / `subscribe_with_decryption`, and the remaining `PulsarError::Other` paths of the wrapper consumers, readers and table views.

## Consequences

- A caller of `partitioned_producer(topic)`, `partitioned_consumer(topic)` or `partitions_for_topic` matches on the broker's code with `err.server_error()`, whichever engine runs it.
- The shape still depends on the engine: a tokio refusal is `PulsarError::Client(ClientError::Broker | SendRejected)`, a moonpool refusal `PulsarError::Broker`.
  Code that matched the tokio shape keeps working; engine-agnostic code uses the accessors.
- On the tokio engine, every failure of these paths is now `PulsarError::Client` (a lookup that runs out of `operation_timeout` with no broker answer is `ClientError::Timeout`, a closed producer `ClientError::Closed`); on the moonpool engine a non-broker failure stays `PulsarError::Other`.
  The moonpool engine reports an operation-deadline expiry as its own `ClientError::Other`, so on that engine a timeout without a broker answer cannot be told from other stringified failures; giving the moonpool `ClientError` a `Timeout` variant is a follow-up.
- **Breaking for exhaustive matches**: a `match` on `PulsarError` without a wildcard arm must handle `Broker`, as with `Terminated` in 2.2.
  A caller that matched `PulsarError::Other` on these paths for a broker refusal now receives `Client` or `Broker`.
- The lifting costs one boxing and one or two downcasts on the error path only.

## References

- `crates/magnetar/src/client.rs` — `PulsarError::Broker`, `from_moonpool`, `from_engine_error`, `server_error_code`, `server_error`, `partitions_for_topic`.
- `crates/magnetar/src/partitioned_producer.rs` — `PartitionedProducer::send` / `close` / `flush`, `keep_first_error`, `open_partitioned_with_metadata`.
- `crates/magnetar/src/engine/mod.rs` — `producer_error`.
- `crates/magnetar/src/builders.rs` — `ProducerBuilder::create`, `ConsumerBuilder::subscribe_with_deadline`.
- `crates/magnetar-runtime-tokio/tests/typed_broker_refusal.rs`, `crates/magnetar-runtime-moonpool/tests/typed_broker_refusal.rs` — the typed runtime shapes the lift reads.
- `crates/magnetar-differential/tests/facade_typed_broker_error_equivalence.rs` — the façade paths on both engines.
- `crates/magnetar/tests/e2e_typed_broker_error.rs` — a real broker's `TopicTerminatedError` and `TopicNotFound`.
- [ADR-0051](0051-producer-create-partition-metadata-precheck.md), [ADR-0080](0080-configurable-operation-retry-policy.md), [ADR-0157](0157-reattach-established-handles-until-closed-and-rehome-on-ownership-move.md).
