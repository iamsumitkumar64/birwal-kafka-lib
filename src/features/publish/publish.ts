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
import { encodePayload } from '../../shared/codec.js';
import { KafkaLibError } from '../../shared/errors.js';
import { toKafkaHeaders } from '../../shared/headers.js';

export interface ProduceOptions<TPayload> {
  key?: string | Buffer | null;
  value: TPayload;
  headers?: Record<string, string | Buffer | undefined>;
  partition?: number;
  compression?: CompressionTypes;
}

export interface BatchMessage<TPayload> {
  key?: string | Buffer | null;
  value: TPayload;
  headers?: Record<string, string | Buffer | undefined>;
  partition?: number;
}

export function createPublisher<TEvents extends EventMap>(
  createProducer: (config?: ProducerConfig) => Producer,
  registry: EventRegistry<TEvents>,
  producerConfig?: ProducerConfig,
) {
  const producer = createProducer({
    idempotent: true,
    maxInFlightRequests: 5,
    ...producerConfig,
  });

  let connected = false;
  let connectPromise: Promise<void> | null = null;

  const ensureConnected = async () => {
    if (connected) return;
    connectPromise ??= producer
      .connect()
      .then(() => {
        connected = true;
      })
      .catch((err: unknown) => {
        connectPromise = null;
        throw err;
      });
    await connectPromise;
  };

  const assertRegistered = (event: string) => {
    if (!registry.has(event)) {
      throw new KafkaLibError(`Unknown event "${event}"`);
    }
  };

  return {
    produce<K extends keyof TEvents & string>(
      event: K,
      options: ProduceOptions<EventPayload<TEvents, K>>,
    ): Promise<RecordMetadata[]> {
      return this.produceBatch(event, [options], options.compression);
    },

    async produceBatch<K extends keyof TEvents & string>(
      event: K,
      messages: BatchMessage<EventPayload<TEvents, K>>[],
      compression?: CompressionTypes,
    ): Promise<RecordMetadata[]> {
      assertRegistered(event);
      if (messages.length === 0) return [];
      await ensureConnected();
      return producer.send({
        topic: event,
        acks: -1,
        compression,
        messages: messages.map((m) => ({
          key: m.key ?? null,
          value: encodePayload(m.value),
          headers: toKafkaHeaders(m.headers),
          partition: m.partition,
        })),
      });
    },

    async disconnect(): Promise<void> {
      if (!connected && !connectPromise) return;
      connected = false;
      connectPromise = null;
      await producer.disconnect();
    },
  };
}
