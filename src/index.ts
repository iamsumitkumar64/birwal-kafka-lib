export { createKafka } from './app/create-kafka.js';
export type {
  CreateKafkaConfig,
  KafkaClient,
} from './app/model/kafka-client.types.js';
export {
  createEventRegistry,
  type EventRegistry,
} from './entities/event/model/event-registry.js';
export type {
  EventContext,
  EventDefinition,
  EventMap,
  EventPayload,
} from './entities/event/model/event.types.js';
export { defaultProducerConfig } from './features/publish/config/producer.config.js';
export type {
  BatchMessage,
  ProduceOptions,
} from './features/publish/model/publish.types.js';
export type {
  CreateConsumerOptions,
  DlqOptions,
  MessageHandler,
  RetryPolicy,
  TypedConsumer,
} from './features/consume/model/consume.types.js';
export { KafkaLibError, SerializationError } from './shared/errors/kafka-errors.js';
export type { MessageHeaders } from './shared/headers/kafka-headers.js';
