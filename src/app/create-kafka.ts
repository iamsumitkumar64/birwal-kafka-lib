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

export interface CreateKafkaConfig<TEvents extends EventMap> extends KafkaConfig {
  registry: EventRegistry<TEvents>;
  producerConfig?: ProducerConfig;
}

export interface KafkaClient<TEvents extends EventMap> {
  produce<K extends keyof TEvents & string>(
    event: K,
    options: ProduceOptions<EventPayload<TEvents, K>>,
  ): Promise<RecordMetadata[]>;
  produceBatch<K extends keyof TEvents & string>(
    event: K,
    messages: BatchMessage<EventPayload<TEvents, K>>[],
    compression?: CompressionTypes,
  ): Promise<RecordMetadata[]>;
  createConsumer(options: CreateConsumerOptions): TypedConsumer<TEvents>;
  disconnect(): Promise<void>;
}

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
    produce: (event, options) => publisher.produce(event, options),
    produceBatch: (event, messages, compression) =>
      publisher.produceBatch(event, messages, compression),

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
        ...consumers.map((c) => c.stop()),
      ]);
    },
  };
}
