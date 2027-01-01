import type {
  CompressionTypes,
  KafkaConfig,
  ProducerConfig,
  RecordMetadata,
} from 'kafkajs';
import type {
  EventMap,
  EventPayload,
} from '../../entities/event/model/event.types.js';
import type { EventRegistry } from '../../entities/event/model/event-registry.js';
import type {
  CreateConsumerOptions,
  TypedConsumer,
} from '../../features/consume/model/consume.types.js';
import type {
  BatchMessage,
  ProduceOptions,
} from '../../features/publish/model/publish.types.js';

/**
 * Configuration for `createKafka()`, extending KafkaJS `KafkaConfig`.
 *
 * @typeParam TEvents - Event map from `createEventRegistry()`.
 */
export interface CreateKafkaConfig<TEvents extends EventMap> extends KafkaConfig {
  /** Event registry defining allowed topics, payload types, and optional `parse` validators. */
  registry: EventRegistry<TEvents>;
  /** Optional KafkaJS `ProducerConfig` overrides merged over `defaultProducerConfig`. */
  producerConfig?: ProducerConfig;
}

/**
 * Typed Kafka client providing idempotent publishing, typed consumers, and unified shutdown.
 *
 * @typeParam TEvents - Event map from `createEventRegistry()`.
 */
export interface KafkaClient<TEvents extends EventMap> {
  /**
   * Publishes a single typed event (connects the shared producer lazily on first call).
   *
   * @param event - Registered event/topic name.
   * @param options - Payload, optional key, headers, partition, and compression.
   * @returns Broker `RecordMetadata[]`.
   * @throws `KafkaLibError` if `event` is not registered, or `SerializationError` if encoding fails.
   * @example
   * ```ts
   * await kafka.produce('order.created', {
   *   key: 'order-101',
   *   value: { orderId: 'order-101', amount: 499 },
   *   headers: { 'x-correlation-id': 'req-123' },
   * });
   * ```
   */
  produce<K extends keyof TEvents & string>(
    event: K,
    options: ProduceOptions<EventPayload<TEvents, K>>,
  ): Promise<RecordMetadata[]>;
  /**
   * Publishes a batch of typed events in a single broker request (short-circuits on empty arrays).
   *
   * @param event - Registered event/topic name.
   * @param messages - Array of batch messages.
   * @param compression - Optional KafkaJS `CompressionTypes` codec.
   * @returns Broker `RecordMetadata[]` (or `[]` when `messages` is empty).
   * @throws `KafkaLibError` if `event` is not registered, or `SerializationError` if encoding fails.
   */
  produceBatch<K extends keyof TEvents & string>(
    event: K,
    messages: BatchMessage<EventPayload<TEvents, K>>[],
    compression?: CompressionTypes,
  ): Promise<RecordMetadata[]>;
  /**
   * Creates a typed consumer tracked by this client for unified `disconnect()`.
   *
   * @param options - Consumer group ID, `fromBeginning`, `onError`, `onTombstone`, `retryPolicy`, `dlq`, and KafkaJS options.
   * @returns A `TypedConsumer` instance.
   * @example
   * ```ts
   * const consumer = kafka.createConsumer({ groupId: 'billing-worker', fromBeginning: true });
   * consumer.on('order.created', async (payload, ctx) => {
   *   console.log(payload, ctx.headers);
   * });
   * await consumer.start();
   * ```
   */
  createConsumer(options: CreateConsumerOptions): TypedConsumer<TEvents>;
  /** Disconnects the shared producer and all consumers created by this client. */
  disconnect(): Promise<void>;
}
