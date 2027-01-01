# Changelog

All notable changes to `@birwal/kafka` are documented in this file.

## [1.0.2] - 2027-01-01

### Added
- **Consumer (`src/features/consume/`):** Added opt-in bounded `retryPolicy` (`RetryPolicy` with `maxRetries`, `delayMs`, `backoffFactor`, `retryOnSerializationError`, and `heartbeat()` during backoff) and dead-letter queue `dlq` (`DlqOptions` with custom/default `${topic}.dlq` routing, `x-dlq-*` diagnostic headers, `onDeadLetter` hook, and post-DLQ `offset + 1` commit).
- **Publisher (`src/features/publish/api/publish.ts`):** Added internal `sendRaw()` helper used by `createKafka` to forward unparsed DLQ payloads via the shared producer.
- **Exports (`src/index.ts`):** Exported `RetryPolicy` and `DlqOptions` types.

### Changed
- **Architecture (`src/`):** Refactored `app/`, `features/publish/`, `features/consume/`, `entities/event/`, and `shared/` into single-responsibility FSD segments (`config/`, `model/`, `lib/`, `api/`) while preserving the public API.

## [1.0.1] - 2026-12-31

### Fixed
- **Codec (`src/shared/codec.ts`):** JSON-serialize `string` payloads consistently with `decodePayload` and throw `SerializationError` for `undefined` / non-serializable values (`undefined`, functions, symbols).
- **Consumer (`src/features/consume/consume.ts`):** Reset `start()` state on connection/subscription failure so `start()` can be retried cleanly, deduplicate concurrent `start()` calls, and await in-flight `start()` in `stop()`.
- **Publisher (`src/features/publish/publish.ts`):** Guard `ensureConnected()` against `disconnect()` races and encode batch payloads before opening a broker connection.
- **Event Registry (`src/entities/event/event-registry.ts`):** Make `registerMany()` atomic by validating all keys before mutating the registry.

### Added
- Exported `defaultProducerConfig` and added comprehensive TSDoc hover documentation across all public exports.
- Expanded `README.md` with full API reference, edge-case behavior, and end-to-end examples.

## [1.0.0] - 2026-12-31

### Added
- Initial release with `createEventRegistry`, `createKafka`, typed `produce` / `produceBatch`, manual-commit `createConsumer`, header normalization, and `KafkaLibError` / `SerializationError`.
