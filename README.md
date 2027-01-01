# @birwal/kafka

[![npm downloads (all-time)](https://img.shields.io/npm/dt/@birwal/kafka?label=total%20downloads)](https://www.npmjs.com/package/@birwal/kafka)
[![npm downloads (weekly)](https://img.shields.io/npm/dw/@birwal/kafka?label=weekly%20downloads)](https://www.npmjs.com/package/@birwal/kafka)
[![npm downloads (monthly)](https://img.shields.io/npm/dm/@birwal/kafka?label=monthly%20downloads)](https://www.npmjs.com/package/@birwal/kafka)
[![npm downloads (yearly)](https://img.shields.io/npm/dy/@birwal/kafka?label=yearly%20downloads)](https://www.npmjs.com/package/@birwal/kafka)

> Download badges are dynamically served by Shields.io from npm's available download records (not unique users or installations) and update automatically as npm publishes new daily totals.

## 1. Library Description

A lightweight, ESM-only, TypeScript-first Kafka wrapper built on [`kafkajs`](https://kafka.js.org/) (`^2.2.4`) using **FSD (Feature-Sliced Design) + DDD (Domain-Driven Design)**, featuring a central typed event registry, idempotent producer defaults, automatic JSON serialization with schema validation, and manual post-handler offset commits.

---

## 2. All Features

- **Typed Event Registry (`createEventRegistry`):** Centralize event definitions with `.register()` and `.registerMany()`, full TypeScript payload autocomplete, runtime `parse` validation, and duplicate-event protection (`KafkaLibError`).
- **Idempotent Publisher (`produce`, `produceBatch`):** Lazy broker connection, idempotent defaults (`idempotent: true`, `acks: -1`, `maxInFlightRequests: 5`), fail-fast payload encoding before connecting, and empty-batch short-circuiting.
- **Safe Consumer (`createConsumer`, `on`, `start`, `stop`):** Uses `autoCommit: false` and commits `offset + 1` (via `BigInt`) **only after** your handler or `onTombstone` resolves, plus retry-safe `start()` recovery on connection failure.
- **JSON Codec & Validation:** Automatic `JSON.stringify` / `JSON.parse` with `SerializationError` wrapping, `Buffer` passthrough for pre-encoded payloads, and rejection of non-serializable values (`undefined`, functions, symbols).
- **Normalized Headers:** Converts `kafkajs` `string`, `Buffer`, `(string | Buffer)[]`, and `undefined` headers into a clean `Record<string, string>` (`ctx.headers`).
- **Tombstone & Error Hooks:** Dedicated `onTombstone(ctx)` for `message.value === null` records and `onError(err, ctx)` before rethrowing on handler or serialization failures.
- **Bounded Retries & Dead-Letter Queue (`retryPolicy`, `dlq`):** Opt-in exponential-backoff retries with automatic heartbeats and DLQ routing (preserving raw bytes and failure headers) before committing `offset + 1`.
- **Unified Lifecycle (`kafka.disconnect`):** Cleanly disconnects the shared producer and every consumer created by `createKafka`.

---

## 3. Difference Between `kafkajs` and `@birwal/kafka`

| Feature | Raw `kafkajs` | `@birwal/kafka` |
| :--- | :--- | :--- |
| **Topic & Payload Typing** | Untyped `string` topics & `Buffer` payloads | Central `createEventRegistry()` with full TypeScript inference & optional `parse` validator |
| **Duplicate Event Protection** | None | `.register()` / `.registerMany()` throws `KafkaLibError` on duplicate event names (atomic in `registerMany`) |
| **Offset Commits** | `autoCommit` can commit in-flight messages before work finishes | `autoCommit: false` + commits `BigInt(offset) + 1n` **only after** handler succeeds |
| **Producer Setup** | Manual `producer.connect()` and non-idempotent defaults | Lazy connect, `idempotent: true`, `acks: -1`, `maxInFlightRequests: 5`, and `produceBatch()` |
| **Serialization** | Manual `JSON.stringify` / `JSON.parse` everywhere | Automatic JSON codec with `SerializationError` wrapping & fail-fast encoding |
| **Headers** | `Buffer \| string \| (string \| Buffer)[] \| undefined` | Normalized `Record<string, string>` on `ctx.headers` |
| **Tombstones (`null` value)** | `message.value.toString()` throws if unchecked | Explicit `onTombstone(ctx)` hook (or clean skip) + offset commit |
| **Lifecycle** | Track producer and every consumer manually | Single `kafka.disconnect()` disconnects producer and all created consumers |

---

## 4. Installation

```bash
npm install @birwal/kafka kafkajs
```

> **Requirements:** Node.js `>= 26`, ESM (`"type": "module"`), and `kafkajs` (`^2.2.4` peerDependency).

---

## 5. Using `createEventRegistry` & `createKafka` (All Keys & Options)

```ts
import { createEventRegistry, createKafka } from '@birwal/kafka';

// 1. Define typed events once
const registry = createEventRegistry()
  .register('order.created', {
    parse: (raw) => {
      const data = raw as { orderId?: unknown; amount?: unknown };
      if (typeof data?.orderId !== 'string' || typeof data?.amount !== 'number') {
        throw new Error('Invalid order.created payload');
      }
      return { orderId: data.orderId, amount: data.amount };
    },
  })
  .registerMany({
    'email.send': {
      parse: (raw) => raw as { to: string; template: string },
    },
  });

// 2. Create Kafka client (extends kafkajs KafkaConfig)
const kafka = createKafka({
  // --- Required by @birwal/kafka ---
  registry, // Required: EventRegistry instance

  // --- Standard kafkajs KafkaConfig ---
  clientId: 'orders-service',
  brokers: (process.env.KAFKA_BROKERS ?? 'localhost:9092').split(','),

  // --- Optional ProducerConfig overrides ---
  producerConfig: {
    idempotent: true, // Default: true
    maxInFlightRequests: 5, // Default: 5
    allowAutoTopicCreation: true,
  },
});
```

---

## 6. Configuration & Options Reference

### `CreateKafkaConfig<TEvents>` (extends `kafkajs` `KafkaConfig`)

| Key | Description | Default |
| :--- | :--- | :--- |
| `registry` | `EventRegistry<TEvents>` containing registered event definitions | **Required** |
| `producerConfig` | Optional `kafkajs` `ProducerConfig` overrides | `{ idempotent: true, maxInFlightRequests: 5 }` |
| `...kafkaConfig` | Any standard `kafkajs` `KafkaConfig` fields (`clientId`, `brokers`, `ssl`, `sasl`, etc.) | Passed directly to `new Kafka(...)` |

### `ProduceOptions<TPayload>` / `BatchMessage<TPayload>`

| Key | Description | Default |
| :--- | :--- | :--- |
| `value` | Event payload (JSON-serialized, or `Buffer` for pre-encoded JSON bytes) | **Required** |
| `key` | Partition key (`string \| Buffer \| null`) for per-key ordering | `null` |
| `headers` | Optional `Record<string, string \| Buffer \| undefined>` (`undefined` keys are stripped) | `undefined` |
| `partition` | Optional explicit target partition number | `undefined` |
| `compression` | Optional `kafkajs` `CompressionTypes` (`produce` option or 3rd arg of `produceBatch`) | `undefined` |

### `CreateConsumerOptions` (extends `Omit<ConsumerConfig, 'groupId'>`)

| Key | Description | Default |
| :--- | :--- | :--- |
| `groupId` | Consumer group ID | **Required** |
| `fromBeginning` | Start consuming from the earliest offset when no committed offset exists | `false` |
| `onError` | `(error, ctx) => Promise<void> \| void` invoked before rethrowing when not handled by `dlq` | `undefined` |
| `onTombstone` | `(ctx) => Promise<void> \| void` invoked when `message.value === null` | `undefined` |
| `retryPolicy` | `{ maxRetries, delayMs?, backoffFactor?, retryOnSerializationError? }` bounded retry policy | `undefined` |
| `dlq` | `{ topic?, onDeadLetter? }` dead-letter queue configuration for exhausted/poison-pill messages | `undefined` |
| `...consumerConfig` | Any standard `kafkajs` `ConsumerConfig` fields (`sessionTimeout`, `heartbeatInterval`, etc.) | Passed directly to `kafka.consumer(...)` |

### `EventContext<K>`

| Field | Type | Description |
| :--- | :--- | :--- |
| `topic` | `K` | Event/topic name |
| `partition` | `number` | Partition number |
| `offset` | `string` | Message offset |
| `timestamp` | `string` | Message timestamp |
| `key` | `string \| null` | UTF-8 decoded message key, or `null` |
| `headers` | `Record<string, string>` | Normalized message headers |
| `heartbeat` | `() => Promise<void>` | Keep-alive heartbeat function for long-running handlers |

---

## 7. How to Publish Messages (All Arguments & Options)

```ts
import { CompressionTypes } from 'kafkajs';

// Publish a single typed event (connects lazily on first call)
await kafka.produce('order.created', {
  key: 'order-101', // optional: partition key for ordering
  value: { orderId: 'order-101', amount: 499 }, // typed from registry
  headers: { 'x-correlation-id': 'req-123' }, // optional
  partition: undefined, // optional: explicit partition
  compression: CompressionTypes.GZIP, // optional
});

// Publish a batch in a single broker request
await kafka.produceBatch(
  'email.send',
  [
    {
      key: 'user-1',
      value: { to: 'a@example.com', template: 'welcome' },
      headers: { 'x-tenant-id': 'tenant_1' },
    },
    {
      key: 'user-2',
      value: { to: 'b@example.com', template: 'receipt' },
    },
  ],
  CompressionTypes.GZIP, // optional compression
);
```

---

## 8. How to Consume Messages (All Arguments & Options)

### 8.1 Basic & Advanced Consumption

```ts
const consumer = kafka.createConsumer({
  groupId: 'billing-worker',
  fromBeginning: true,
  onTombstone: async (ctx) => {
    console.log('Tombstone received:', ctx.topic, ctx.key, ctx.offset);
  },
  onError: async (err, ctx) => {
    console.error('Failed processing', ctx.topic, ctx.offset, err);
  },
});

consumer
  .on('order.created', async (payload, ctx) => {
    console.log('Order:', payload.orderId, payload.amount);
    console.log('Key:', ctx.key, 'Headers:', ctx.headers);
    await ctx.heartbeat();
  })
  .on('email.send', async (payload) => {
    console.log('Sending email to:', payload.to, payload.template);
  });

await consumer.start();

// Stop this consumer later if needed
await consumer.stop();
```

### 8.2 Bounded Retries & Dead-Letter Queue (DLQ)

```ts
const resilientConsumer = kafka.createConsumer({
  groupId: 'billing-worker',
  retryPolicy: {
    maxRetries: 3,
    delayMs: 250,
    backoffFactor: 2, // 250ms -> 500ms -> 1000ms (with heartbeat() before each wait)
  },
  dlq: {
    // Defaults to `${originalTopic}.dlq` when omitted
    topic: (originalTopic) => `${originalTopic}.dlq`,
    onDeadLetter: (err, ctx, dlqTopic) => {
      console.error(`Routed ${ctx.topic}:${ctx.offset} to ${dlqTopic}`, err);
    },
  },
});
```

When `dlq` is enabled, failed messages (including `SerializationError` poison pills, which skip retries by default) are published with their original `key`, raw `value` bytes, and `x-dlq-*` diagnostic headers (`x-dlq-original-topic`, `x-dlq-original-partition`, `x-dlq-original-offset`, `x-dlq-error-name`, `x-dlq-error-message`, `x-dlq-failed-at`), then `offset + 1` is committed so the partition does not stall.

### 8.2 Modular DDD Bounded Contexts (`registerMany`)

Keep each domain's events in its own module and compose them at startup:

```ts
// orders/order.events.ts
export const orderEvents = {
  'order.created': {
    parse: (raw: unknown) => raw as { orderId: string; amount: number },
  },
};

// notifications/email.events.ts
export const emailEvents = {
  'email.send': {
    parse: (raw: unknown) => raw as { to: string; template: string },
  },
};

// app/registry.ts
import { createEventRegistry } from '@birwal/kafka';

export const registry = createEventRegistry()
  .registerMany(orderEvents)
  .registerMany(emailEvents);
```

---

## 9. Edge Cases & How `@birwal/kafka` Handles Them

| Edge Case | What Happens in `@birwal/kafka` |
| :--- | :--- |
| **Poison Pill (bad JSON or `parse` failure)** | Wraps the error in `SerializationError`. Without `dlq`, invokes `onError(err, ctx)` and **does not commit** the offset; with `dlq`, skips retries by default, routes raw bytes + `x-dlq-*` headers to the DLQ topic, and commits `offset + 1`. |
| **Non-serializable payload (`undefined`, fn, symbol)** | Throws `SerializationError` **before** opening a broker connection. |
| **Tombstone (`message.value === null`)** | Calls `onTombstone(ctx)` if provided (otherwise skips cleanly) and commits `offset + 1`. |
| **Handler throws / process crashes** | `autoCommit` is `false`; offset (`BigInt(offset) + 1n`) is only committed after `handler()` resolves. |
| **Consumer `start()` fails** | Resets internal start state so `start()` can be retried cleanly without getting stuck. |
| **Producer `disconnect()` during `connect()`** | Generation-guarded connection state prevents a resolving `connect()` from marking a disconnected producer as connected. |
| **Slow handler risks session timeout** | Call `await ctx.heartbeat()` inside long-running handlers to keep the consumer group session alive. |
| **Duplicate event registration** | `register()` throws `KafkaLibError`; `registerMany()` validates all keys atomically before mutating the registry. |
| **Unregistered event name** | `produce()`, `produceBatch()`, and `consumer.on()` throw `KafkaLibError` immediately. |
| **Empty batch** | `produceBatch(event, [])` validates the event name and returns `[]` without making a broker call. |

---

## 10. Using with Docker & Local Kafka

> **Common Docker Gotcha:** Inside a Docker container, `localhost:9092` refers to **the app container itself**, not the Kafka container. This repo's `docker-compose.yml` exposes `localhost:9092` for your host machine and `kafka:29092` for containers on the same Docker network.

```bash
# Start Kafka and the Node 26 app container
docker compose up -d --build

# Run typecheck and build inside the container
docker compose exec app npm run typecheck
docker compose exec app npm run build
```

---

## 11. Complete End-to-End Workflow

```ts
import {
  createEventRegistry,
  createKafka,
  KafkaLibError,
  SerializationError,
} from '@birwal/kafka';

// 1. Registry
const registry = createEventRegistry().register('order.created', {
  parse: (raw) => {
    const data = raw as { orderId?: unknown; amount?: unknown };
    if (typeof data?.orderId !== 'string' || typeof data?.amount !== 'number') {
      throw new Error('Invalid order.created payload');
    }
    return { orderId: data.orderId, amount: data.amount };
  },
});

// 2. Client
const kafka = createKafka({
  clientId: 'orders-service',
  brokers: (process.env.KAFKA_BROKERS ?? 'localhost:9092').split(','),
  registry,
});

// 3. Consumer
const consumer = kafka.createConsumer({
  groupId: 'billing-worker',
  fromBeginning: true,
  onTombstone: (ctx) => {
    console.warn(`Tombstone on ${ctx.topic} key=${ctx.key}`);
  },
  onError: (err, ctx) => {
    if (err instanceof SerializationError) {
      console.error(`Invalid payload at ${ctx.topic}:${ctx.offset}`, err);
      return;
    }
    console.error(`Handler failed at ${ctx.topic}:${ctx.offset}`, err);
  },
});

consumer.on('order.created', async (payload, ctx) => {
  console.log(`[order.created] ${payload.orderId} ($${payload.amount})`, ctx.headers);
  await ctx.heartbeat();
});

await consumer.start();

// 4. Producer
try {
  await kafka.produce('order.created', {
    key: 'ord-1001',
    value: { orderId: 'ord-1001', amount: 499 },
    headers: { 'x-correlation-id': 'req-123' },
  });
} catch (err) {
  if (err instanceof KafkaLibError) {
    console.error('Kafka wrapper error:', err.message);
  }
  throw err;
}

// 5. Graceful Shutdown
process.on('SIGTERM', async () => {
  await kafka.disconnect();
  process.exit(0);
});
```

---

## 12. Architecture (FSD + DDD) & Scripts

Strict top-down dependency flow: **`app` → `features` → `entities` → `shared`**

```text
src/
├── app/
│   ├── model/kafka-client.types.ts                 # CreateKafkaConfig & KafkaClient contracts
│   ├── lib/sanitize-consumer-options.ts            # Strips @birwal/kafka options before kafkajs
│   └── create-kafka.ts                             # Composition root (createKafka)
├── features/
│   ├── publish/
│   │   ├── config/producer.config.ts               # defaultProducerConfig
│   │   ├── model/publish.types.ts                  # BatchMessage, ProduceOptions & RawMessage
│   │   ├── model/producer-connection.ts            # Generation-guarded connect()/disconnect()
│   │   ├── lib/prepare-batch-messages.ts           # Fail-fast JSON encoding & header mapping
│   │   └── api/publish.ts                          # Produce, batch publish & raw DLQ send
│   └── consume/
│       ├── model/consume.types.ts                  # Consumer, RetryPolicy & DlqOptions contracts
│       ├── model/retry-runner.ts                   # Bounded exponential backoff with heartbeat()
│       ├── model/subscription-state.ts             # Deduplicated start()/stop() state machine
│       ├── lib/build-event-context.ts              # KafkaMessage -> EventContext mapper
│       ├── lib/dlq-headers.ts                      # x-dlq-* diagnostic header builder
│       ├── api/offset-committer.ts                 # BigInt(offset) + 1n manual commit adapter
│       ├── api/message-processor.ts                # Tombstone vs handler + schema validation
│       ├── api/dlq-handler.ts                      # Dead-letter routing & onDeadLetter hook
│       └── consume.ts                              # Consumer coordinator
├── entities/
│   └── event/
│       ├── model/event.types.ts                    # EventDefinition, EventMap, EventPayload, EventContext
│       ├── model/event-registry.ts                 # createEventRegistry() domain service
│       └── lib/validate-event-names.ts             # Atomic duplicate event validation
├── shared/
│   ├── codec/json-codec.ts                         # JSON encode / decode + schema validation
│   ├── errors/kafka-errors.ts                      # KafkaLibError & SerializationError
│   └── headers/kafka-headers.ts                    # Header normalization & conversion
└── index.ts                                        # Public package entrypoint
```

### Scripts

```bash
npm run typecheck                  # tsc --noEmit
npm run build                      # tsdown (dist/index.js + dist/index.d.ts)
```
