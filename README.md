# @birwal/kafka

Simple, lightweight, ESM-only TypeScript wrapper around [`kafkajs`](https://kafka.js.org/) (`^2.2.4`) built with **FSD (Feature-Sliced Design) + DDD (Domain-Driven Design)**.

---

## Why `@birwal/kafka` Exists

`kafkajs` is intentionally low-level. In real-world services, teams end up repeating the same fragile boilerplate on every microservice:

| Raw `kafkajs` Pain Point | How `@birwal/kafka` Solves It |
| :--- | :--- |
| Untyped `string` topics & `Buffer` payloads | Central `createEventRegistry()` with full TypeScript autocomplete & runtime `parse` validation |
| Duplicate or inconsistent topic definitions | `.register()` / `.registerMany()` throws `KafkaLibError` on duplicate event names |
| Premature `autoCommit` losing in-flight messages | `autoCommit: false` + commits `offset + 1` **only after** your handler succeeds |
| Repetitive `JSON.parse` & `Buffer` header decoding | Automatic JSON serialization, `SerializationError` wrapping, and normalized `Record<string, string>` headers |
| Verbose producer setup per service | Lazy connection, idempotent defaults (`idempotent: true`, `acks: -1`, `maxInFlightRequests: 5`), and `produceBatch()` |

`kafkajs` is kept as a **`peerDependency`** so the library stays tiny and uses your project's installed `kafkajs` version.

---

## Version-Wise Features

### `v1.0.0` (Current — Event Registry + Publish & Consume)
- **Event Registry Service (`createEventRegistry`)**: `.register()`, `.registerMany()`, `.get()`, `.has()`, `.list()`, plus duplicate-event protection.
- **Typed Publisher (`produce`, `produceBatch`)**: Lazy connect, idempotent defaults (`acks: -1`), JSON encoding, and empty-batch short-circuit.
- **Safe Consumer (`createConsumer`, `on`, `start`, `stop`)**: Manual post-handler offset commits, `SerializationError`, `onError` hook, `onTombstone` hook, normalized headers, and `ctx.heartbeat()`.
- **ESM + Types**: Built with `tsdown` (`dist/index.js` + `dist/index.d.ts`).

### Planned Roadmap
- **`v1.1.0` (Reliability)**: Non-blocking Retry Topics, Dead Letter Queue (DLQ), `NonRetryableError` routing, and `SIGTERM`/`SIGINT` graceful drain.
- **`v1.2.0` (Production & Testing Kit)**: Idempotency `dedupeStore` hook, trace/correlation header propagation, and `@birwal/kafka/testing` in-memory mock export.

---

## Installation

```bash
npm install @birwal/kafka kafkajs
```

> **Requirements:** Node.js `>= 26`, ESM (`"type": "module"`).

---

## Using with Docker (No Local Node.js Required)

You can typecheck, build, and run everything inside Docker using `Dockerfile` and `docker-compose.yml`:

```bash
# Start Kafka and the Node 26 app container
docker compose up -d --build

# Run typecheck and build inside the container
docker compose exec app npm run typecheck
docker compose exec app npm run build

# Or run one-off commands without keeping the app container running
docker compose run --rm app npm run typecheck
docker compose run --rm app npm run build
```

Inside the `app` container, `KAFKA_BROKERS` is preconfigured to `kafka:29092` (the internal Docker network listener).

---

## Using Locally (Host Machine + Docker Kafka)

### 1. Start Kafka Locally with Docker (KRaft Mode, No Zookeeper)

Create a `docker-compose.yml` for local development:

```yaml
services:
  kafka:
    image: apache/kafka:latest
    container_name: local-kafka
    ports:
      - "9092:9092"
    environment:
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: broker,controller
      KAFKA_LISTENERS: PLAINTEXT://:9092,CONTROLLER://:9093
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@localhost:9093
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_AUTO_CREATE_TOPICS_ENABLE: "true"
```

Start Kafka:

```bash
docker compose up -d
```

### 2. Link or Install `@birwal/kafka` in Your Local App

If you are testing this repo locally before publishing to npm:

```bash
# Inside birwal-kafka-lib
npm install
npm run build
npm link

# Inside your app repo
npm link @birwal/kafka
```

*(Or reference it directly in your app's `package.json`: `"@birwal/kafka": "file:../birwal-kafka-lib"`.)*

### 3. Run a Local Producer & Consumer

```ts
import { createEventRegistry, createKafka } from '@birwal/kafka';

const registry = createEventRegistry().register('order.created', {
  parse: (raw) => raw as { orderId: string; amount: number },
});

const kafka = createKafka({
  clientId: 'local-order-service',
  brokers: (process.env.KAFKA_BROKERS ?? 'localhost:9092').split(','),
  registry,
});

// Consumer
const consumer = kafka.createConsumer({
  groupId: 'billing-worker',
  fromBeginning: true,
  onError: (err, ctx) => {
    console.error('Failed processing', ctx.topic, ctx.offset, err);
  },
});

consumer.on('order.created', async (payload, ctx) => {
  console.log('Received:', payload, 'Key:', ctx.key, 'Headers:', ctx.headers);
  await ctx.heartbeat();
});

await consumer.start();

// Producer
await kafka.produce('order.created', {
  key: 'order-101',
  value: { orderId: 'order-101', amount: 499 },
  headers: { 'x-correlation-id': 'req-123' },
});

// Clean shutdown
await kafka.disconnect();
```

---

## Using with Dockerized Microservices (`docker-compose`)

> **Common Docker Gotcha:** Inside a Docker container, `localhost:9092` refers to **the app container itself**, not the Kafka container. Expose **two listeners** on Kafka: `localhost:9092` for your host machine and `kafka:29092` for containers on the same Docker network.

```yaml
services:
  kafka:
    image: apache/kafka:latest
    ports:
      - "9092:9092"
    environment:
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: broker,controller
      KAFKA_LISTENERS: INTERNAL://:29092,EXTERNAL://:9092,CONTROLLER://:9093
      KAFKA_ADVERTISED_LISTENERS: INTERNAL://kafka:29092,EXTERNAL://localhost:9092
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT
      KAFKA_INTER_BROKER_LISTENER_NAME: INTERNAL
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka:9093
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_AUTO_CREATE_TOPICS_ENABLE: "true"

  order-service:
    build: .
    depends_on:
      - kafka
    environment:
      KAFKA_BROKERS: kafka:29092
```

In your app, read `process.env.KAFKA_BROKERS ?? 'localhost:9092'` so the **exact same code** works both locally and inside Docker.

---

## Real-World Scenarios & Examples

### 1. E-Commerce Order Processing (Ordering + Schema Validation)
Use `key: orderId` so all events for the same order land on the same partition in order, and validate payloads with `parse`:

```ts
const registry = createEventRegistry().register('order.created', {
  parse: (raw) => {
    const data = raw as { orderId?: unknown; amount?: unknown };
    if (typeof data?.orderId !== 'string' || typeof data?.amount !== 'number') {
      throw new Error('Invalid order.created payload');
    }
    return { orderId: data.orderId, amount: data.amount };
  },
});

await kafka.produce('order.created', {
  key: 'order-42',
  value: { orderId: 'order-42', amount: 1200 },
});
```

### 2. High-Throughput Notification / Email Fan-Out (`produceBatch`)
Send multiple events in a single broker request:

```ts
await kafka.produceBatch('email.send', [
  { key: 'user-1', value: { to: 'a@example.com', template: 'welcome' } },
  { key: 'user-2', value: { to: 'b@example.com', template: 'receipt' } },
]);
```

### 3. Modular DDD Bounded Contexts (`registerMany`)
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

## Edge Cases & How `@birwal/kafka` Handles Them

| Edge Case | What Happens in `@birwal/kafka` (`v1.0.0`) |
| :--- | :--- |
| **Poison Pill (bad JSON or `parse` failure)** | Wraps the error in `SerializationError`, invokes `onError(err, ctx)`, and **does not commit** the offset. |
| **Tombstone (`message.value === null`)** | Calls `onTombstone(ctx)` if provided (otherwise skips cleanly) and commits `offset + 1`. |
| **Handler throws / process crashes** | `autoCommit` is `false`; offset is only committed after `handler()` resolves, preventing silent message loss. |
| **Slow handler risks session timeout** | Call `await ctx.heartbeat()` inside long-running handlers to keep the consumer group session alive. |
| **KafkaJS header variants** | `Buffer`, `string`, `string[]`, and `undefined` headers are normalized into `ctx.headers` (`Record<string, string>`). |
| **Duplicate event registration** | `registry.register()` / `registerMany()` throws `KafkaLibError` if an event name is already registered. |
| **Unregistered event name** | `produce()`, `produceBatch()`, and `consumer.on()` throw `KafkaLibError` immediately. |
| **Empty batch** | `produceBatch(event, [])` validates the event name and returns `[]` without making a broker call. |

---

## Architecture (FSD + DDD)

Strict top-down dependency flow: **`app` → `features` → `entities` → `shared`**

```text
src/
├── app/
│   └── create-kafka.ts         # Composition root (createKafka)
├── features/
│   ├── publish/publish.ts      # Produce & batch publish use cases
│   └── consume/consume.ts      # Subscribe & message handling use cases
├── entities/
│   └── event/
│       ├── event.types.ts      # EventDefinition, EventMap, EventPayload, EventContext
│       └── event-registry.ts   # createEventRegistry() service
├── shared/
│   ├── codec.ts                # JSON encode / decode + schema validation
│   ├── errors.ts               # KafkaLibError, SerializationError
│   └── headers.ts              # Header normalization & conversion
└── index.ts                    # Public package entrypoint
```

## Scripts

```bash
npm run typecheck   # tsc --noEmit
npm run build       # tsdown
```
