import type {
  CompressionTypes,
  Producer,
  ProducerConfig,
  RecordMetadata,
} from 'kafkajs';
import type {
  EventMap,
  EventPayload,
} from '../../entities/event/event.types.js';
import type { EventRegistry } from '../../entities/event/event-registry.js';
import { serializeJson } from '../../shared/codec.js';
import { KafkaLibError } from '../../shared/errors.js';
import { toKafkaHeaders } from '../../shared/headers.js';

/**
 * Default KafkaJS producer configuration applied by `createKafka` (`idempotent: true`, `maxInFlightRequests: 5`).
 */
export const defaultProducerConfig: Readonly<ProducerConfig> = {
  idempotent: true,
  maxInFlightRequests: 5,
};

/**
 * Single message entry passed to `kafka.produceBatch()`.
 *
 * @typeParam TPayload - Event payload type inferred from the `EventRegistry`.
 */
export interface BatchMessage<TPayload> {
  /** Partition key (`string | Buffer | null`) for deterministic partition ordering. */
  key?: string | Buffer | null;
  /** Event payload (JSON-serialized, or `Buffer` for pre-encoded JSON bytes). */
  value: TPayload;
  /** Optional message headers (`undefined` entries are omitted). */
  headers?: Record<string, string | Buffer | undefined>;
  /** Optional explicit partition index. */
  partition?: number;
}

/**
 * Options for publishing a single typed Kafka event via `kafka.produce()`.
 *
 * @typeParam TPayload - Event payload type inferred from the `EventRegistry`.
 */
export interface ProduceOptions<TPayload> extends BatchMessage<TPayload> {
  /** Optional KafkaJS `CompressionTypes` codec. */
  compression?: CompressionTypes;
}

export function createPublisher<TEvents extends EventMap>(
  createProducer: (config?: ProducerConfig) => Producer,
  registry: EventRegistry<TEvents>,
  producerConfig?: ProducerConfig,
) {
  const producer = createProducer({
    ...defaultProducerConfig,
    ...producerConfig,
  });

  let connected = false;
  let connectPromise: Promise<void> | null = null;
  let connectionId = 0;

  const ensureConnected = async () => {
    if (connected) return;
    const currentId = connectionId;
    connectPromise ??= producer
      .connect()
      .then(() => {
        if (connectionId === currentId) {
          connected = true;
        }
      })
      .catch((err: unknown) => {
        if (connectionId === currentId) {
          connectPromise = null;
        }
        throw err;
      });
    await connectPromise;
  };

  const produceBatch = async <K extends keyof TEvents & string>(
    event: K,
    messages: BatchMessage<EventPayload<TEvents, K>>[],
    compression?: CompressionTypes,
  ): Promise<RecordMetadata[]> => {
    if (!registry.has(event)) {
      throw new KafkaLibError(`Unknown event "${event}"`);
    }
    if (messages.length === 0) return [];
    const serializedMessages = messages.map((m) => ({
      key: m.key ?? null,
      value: serializeJson(m.value),
      headers: toKafkaHeaders(m.headers),
      partition: m.partition,
    }));
    await ensureConnected();
    return producer.send({
      topic: event,
      acks: -1,
      compression,
      messages: serializedMessages,
    });
  };

  return {
    produce: <K extends keyof TEvents & string>(
      event: K,
      options: ProduceOptions<EventPayload<TEvents, K>>,
    ): Promise<RecordMetadata[]> =>
      produceBatch(event, [options], options.compression),

    produceBatch,

    async disconnect(): Promise<void> {
      if (!connected && !connectPromise) return;
      connectionId += 1;
      connected = false;
      connectPromise = null;
      await producer.disconnect();
    },
  };
}
