import {
  Kafka,
  type CompressionTypes,
  type KafkaConfig,
  type ProducerConfig,
  type RecordMetadata,
} from 'kafkajs';
import type { EventMap, EventPayload } from '../entities/event/event.types.js';
import type { EventRegistry } from '../entities/event/event-registry.js';
import {
  createSubscriber,
  type CreateConsumerOptions,
  type TypedConsumer,
} from '../features/consume/consume.js';
import {
  createPublisher,
  type BatchMessage,
  type ProduceOptions,
} from '../features/publish/publish.js';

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
   * @param options - Consumer group ID, `fromBeginning`, `onError`, `onTombstone`, and KafkaJS options.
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

/**
 * Creates a typed `@birwal/kafka` client wrapping `kafkajs`.
 *
 * @param config - `KafkaConfig` plus `registry` and optional `producerConfig`.
 * @returns A `KafkaClient` bound to `TEvents`.
 * @example
 * ```ts
 * import { createEventRegistry, createKafka } from '@birwal/kafka';
 *
 * const registry = createEventRegistry().register('order.created', {
 *   parse: (raw) => raw as { orderId: string; amount: number },
 * });
 *
 * const kafka = createKafka({
 *   clientId: 'orders-service',
 *   brokers: ['localhost:9092'],
 *   registry,
 * });
 * ```
 */
export function createKafka<TEvents extends EventMap>(
  config: CreateKafkaConfig<TEvents>,
): KafkaClient<TEvents> {
  const { registry, producerConfig, ...kafkaConfig } = config;
  const kafka = new Kafka(kafkaConfig);
  const publisher = createPublisher<TEvents>(
    (cfg) => kafka.producer(cfg),
    registry,
    producerConfig,
  );
  const consumers: TypedConsumer<TEvents>[] = [];

  return {
    produce: publisher.produce,
    produceBatch: publisher.produceBatch,

    createConsumer(options) {
      const {
        onError: _onError,
        onTombstone: _onTombstone,
        fromBeginning: _fromBeginning,
        ...consumerConfig
      } = options;
      const consumer = createSubscriber(
        kafka.consumer(consumerConfig),
        registry,
        options,
      );
      consumers.push(consumer);
      return consumer;
    },

    async disconnect() {
      await Promise.all([
        publisher.disconnect(),
        ...consumers.map((consumer) => consumer.stop()),
      ]);
    },
  };
}
