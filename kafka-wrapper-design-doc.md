# Engineering Design Doc: Production-Grade Kafka Wrapper (`kafkajs` + TypeScript)

> **Purpose:** A complete development reference for building a lightweight, zero-bloat, TypeScript-first Kafka wrapper on top of `kafkajs` (`peerDependency`) with built-in **typed topics, non-blocking Retry/DLQ, idempotency hooks, graceful shutdown, and an in-memory test kit**.

---

## 1. Why This Wrapper Exists (The Gap in `kafkajs`)

`kafkajs` is low-level by design. Every backend/microservice team using it ends up re-implementing the same fragile boilerplate:
1. No **typed topic contracts** (topic names and payloads are untyped `string` / `Buffer`).
2. No **non-blocking Retry Topics or Dead Letter Queue (DLQ)** (throwing in `eachMessage` blocks the entire partition!).
3. No **poison-pill protection** (malformed JSON or validation errors crash/rebalance consumers forever).
4. **Rebalance & offset traps** (slow handlers miss heartbeats; manual offset commits are error-prone).
5. **No built-in graceful shutdown** or **in-memory unit-testing mock**.

---

## 2. Architecture & Folder Structure

Keep `kafkajs` as a **`peerDependency`** so your bundle stays tiny and works with the user's existing `kafkajs` version:

```text
src/
├── index.ts                  # Public exports (full TSDoc/JSDoc on every export)
├── testing.ts                # Secondary entrypoint: MockBroker / in-memory test kit
├── core/
│   ├── types.ts              # TopicMap, MessageContext, RetryPolicy, ErrorClassifier
│   ├── errors.ts             # NonRetryableError, SerializationError, TimeoutError
│   ├── headers.ts            # Safe Buffer/string header normalization & trace propagation
│   └── codec.ts              # JSON / custom serializer & deserializer
├── client/
│   └── create-kafka.ts       # Factory: createKafkaClient(config, topics)
├── producer/
│   └── typed-producer.ts     # Idempotent producer, batching, auto-headers, validation
├── consumer/
│   ├── typed-consumer.ts     # Partition-safe runner, concurrency, heartbeat keep-alive
│   └── lifecycle.ts          # SIGTERM/SIGINT drain + K8s readiness/liveness hooks
└── retry-dlq/
    ├── retry-policy.ts       # Exponential backoff, jitter, maxAttempts, error classifier
    ├── retry-router.ts       # Routes failed messages to retry topics or DLQ
    └── delay-pauser.ts       # Partition pause/resume until x-retry-next-at timestamp
```

---

## 3. Target Developer Experience (API Design)

### A. Define Typed Topic Contracts Once
```ts
import { defineTopics } from 'your-kafka-lib';

export const topics = defineTopics({
  'order.created': {
    // Optional validator (Zod, Valibot, or custom parse fn)
    parse: (raw: unknown) => raw as { orderId: string; amount: number },
    retry: {
      maxAttempts: 3,
      delaysMs: [10_000, 60_000, 300_000], // 10s -> 1m -> 5m -> DLQ
    },
  },
  'email.send': {
    parse: (raw: unknown) => raw as { to: string; template: string },
  },
});
```

### B. Produce with Full Autocomplete & Safety
```ts
const kafka = createKafka({
  clientId: 'order-service',
  brokers: ['localhost:9092'],
  topics,
});

await kafka.produce('order.created', {
  key: order.id, // Partition key for ordering
  value: { orderId: order.id, amount: 499 },
  headers: { 'x-correlation-id': reqId },
});
```

### C. Consume with Automatic Retry, DLQ & Deduplication
```ts
const consumer = kafka.createConsumer({
  groupId: 'billing-worker',
  dedupeStore: redisDedupeStore, // Optional: prevents duplicate processing
  onError: (err, ctx) => logger.error({ err, topic: ctx.topic, offset: ctx.offset }),
});

consumer.on('order.created', async (payload, ctx) => {
  // Throw NonRetryableError('Invalid amount') -> skips retries, goes straight to DLQ
  // Throw normal Error('DB timeout') -> routes to order.created.retry.0
  await chargeCustomer(payload.orderId, payload.amount);
});

await consumer.start();
```

---

## 4. Deep Dive: Non-Blocking Retry & DLQ Engine

### Why Throwing in `eachMessage` Is Dangerous
If you let `eachMessage` throw and rely on `kafkajs` default retries, **that partition freezes** for all other users/orders until the message succeeds or crashes the pod.

### The Standard Topology
For a topic `order.created` with `delaysMs: [10_000, 60_000, 300_000]`:
- `order.created` (main topic)
- `order.created.retry.0` (10s delay)
- `order.created.retry.1` (1m delay)
- `order.created.retry.2` (5m delay)
- `order.created.dlq` (Dead Letter Queue)

### Required Metadata Headers
Always attach these headers when routing to retry/DLQ:
- `x-retry-attempt`: `"1"` (stringified integer, 0-indexed)
- `x-retry-max`: `"3"`
- `x-retry-next-at`: ISO timestamp or epoch ms when the message is eligible to run
- `x-original-topic`: `"order.created"`
- `x-original-partition`: `"2"`
- `x-original-offset`: `"18492"`
- `x-error-name`: `"TimeoutError"`
- `x-error-message`: Truncated error message (cap length, e.g., 512 chars, to avoid oversized headers!)

### How Delay Works Without Blocking Other Topics
1. Consumer subscribes to `order.created` **and** `order.created.retry.0..N`.
2. When a message arrives on `order.created.retry.1`:
   - Read `x-retry-next-at`.
   - If `Date.now() < nextAt`:
     - **Pause that specific `(topic, partition)`** using `consumer.pause([{ topic, partitions: [partition] }])`.
     - Schedule a timer for `Math.min(nextAt - Date.now(), maxPauseMs)` to call `consumer.resume([{ topic, partitions: [partition] }])`.
     - **Important:** Do NOT commit the offset yet! And do NOT use `sleep()` inside `eachMessage` (sleeping blocks heartbeats and causes consumer group rebalances!).

---

## 5. Edge Cases & Failure Modes Checklist

Handle every one of these explicitly in your design:

| # | Edge Case | What Goes Wrong Naively | Proper Handling |
| :--- | :--- | :--- | :--- |
| 1 | **Poison Pill (Bad JSON / Schema Error)** | Consumer crashes, rebalances, re-reads same bad message infinitely. | Catch parse/validation errors, wrap as `NonRetryableError`, route **directly to DLQ**, and commit offset. |
| 2 | **Long Handler Misses Heartbeat** | Handler takes > `sessionTimeout` (default 30s) → Kafka kicks consumer out → rebalance → duplicate processing. | Call `ctx.heartbeat()` periodically during long work, or enforce `handlerTimeoutMs < sessionTimeout` via `AbortSignal`. |
| 3 | **Premature Offset Commit** | Auto-commit commits offset while async work is still in flight; pod crashes → message lost. | Disable `autoCommit` (or use `autoCommit: false` + explicit `commitOffsets` **only after** handler OR retry/DLQ publish succeeds). |
| 4 | **DLQ Publish Fails** | Handler fails AND publishing to DLQ fails → if offset is committed, message is silently lost forever. | Never commit offset if retry/DLQ publish fails. Throw to trigger `kafkajs` backoff + alert `onFatalError`. |
| 5 | **`kafkajs` Header Types** | Headers arrive as `Buffer`, `string`, `string[]`, or `undefined`. Calling `.toString()` crashes on `undefined`. | Write a dedicated `getHeaderString(headers, key)` helper handling `Buffer`, `string`, `Array`, and `undefined`. |
| 6 | **Oversized Error Stacks in Headers** | Putting full stack traces in Kafka headers can exceed broker `message.max.bytes` or header limits. | Truncate `x-error-message` (e.g., 512 chars) and store stack trace in logs or DLQ envelope payload if needed. |
| 7 | **Graceful Shutdown (`SIGTERM`)** | `process.exit()` kills in-flight handlers mid-DB-write, causing partial state & uncommitted offsets. | On `SIGTERM`/`SIGINT`: `consumer.pause()` all partitions → wait for in-flight promises (up to `shutdownTimeoutMs`) → commit completed offsets → `consumer.disconnect()` & `producer.disconnect()`. |
| 8 | **Timer Leak on Rebalance / Shutdown** | `setTimeout` for retry `resume()` fires *after* partition was reassigned or consumer disconnected. | Track all active pause timers in a `Map<string, NodeJS.Timeout>` and clear them on `GROUP_JOIN` rebalance event and `disconnect()`. |
| 9 | **Ordering vs Non-Blocking Retries** | Non-blocking retry topics break strict per-key ordering (message #2 may process before retried message #1). | Document this clearly and offer `retryMode: 'non-blocking' | 'blocking'` per topic so users choose per use case. |
| 10 | **Duplicate Delivery (At-Least-Once)** | Network blip after handler finishes but before offset commit → message redelivered. | Provide an optional `dedupeStore` hook (`tryAcquire(key, ttlMs)`) using `x-message-id` or `(topic, partition, offset)` / business key. |
| 11 | **Null / Tombstone Messages** | Compacted topics send `message.value === null` (tombstones). `JSON.parse(null)` or `.toString()` throws. | Check `if (message.value === null)` early; either skip tombstones or pass `null` to an explicit `onTombstone` handler. |
| 12 | **Producer Idempotency & `acks`** | Default producer settings can lose messages on leader failover or duplicate on retry. | Default producer to `idempotent: true` and `acks: -1` (`all`) with `maxInFlightRequests: 5`. |

---

## 6. Testing Strategy (Zero-Docker First!)

You don't need a heavy Kafka cluster to develop and test 95% of this library:
1. **Unit Tests (90% of suite — Zero Infra):**
   - Build a small `MockKafka` / `MockBroker` adapter that implements the subset of `kafkajs` (`producer.send`, `consumer.subscribe`, `consumer.run`, `pause`, `resume`, `commitOffsets`).
   - Test retry routing, DLQ routing, `NonRetryableError`, poison pills, header normalization, `dedupeStore`, and graceful shutdown in milliseconds!
2. **Integration Tests (Optional CI / Local):**
   - Use **Redpanda** (`redpandadata/redpanda` single-container Docker image) — starts in ~2 seconds with ~256–512 MB RAM and is 100% Kafka-protocol compatible.

---

## 7. Phased Build Roadmap

- **Phase 1 — Core MVP (`v0.1.0`):**
  - `defineTopics()`, `createKafka()`, `TypedProducer` (`idempotent: true`), `TypedConsumer` (`autoCommit: false` + safe offset commits), `NonRetryableError`, `MockKafka` unit tests.
- **Phase 2 — Reliability (`v0.2.0`):**
  - Non-blocking Retry Topics + DLQ router, `delay-pauser` (`pause`/`resume` with timer cleanup), poison-pill handling, `SIGTERM` graceful drain.
- **Phase 3 — Production Polish (`v1.0.0`):**
  - `dedupeStore` interface (Memory + Redis example), OpenTelemetry/correlation ID header propagation, `testing` subpath export, full JSDoc hover docs (`@param`, `@returns`, `@example`) on every export.
