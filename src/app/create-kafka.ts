import { Kafka } from 'kafkajs';
import type { EventMap } from '../entities/event/model/event.types.js';
import { createSubscriber } from '../features/consume/consume.js';
import type { TypedConsumer } from '../features/consume/model/consume.types.js';
import { createPublisher } from '../features/publish/api/publish.js';
import { sanitizeConsumerConfig } from './lib/sanitize-consumer-options.js';
import type { CreateKafkaConfig, KafkaClient } from './model/kafka-client.types.js';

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
      const consumer = createSubscriber(
        kafka.consumer(sanitizeConsumerConfig(options)),
        registry,
        options,
        publisher.sendRaw,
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
