export {
  createKafka,
  type CreateKafkaConfig,
  type KafkaClient,
} from './app/create-kafka.js';
export {
  createEventRegistry,
  type EventRegistry,
} from './entities/event/event-registry.js';
export type {
  EventContext,
  EventDefinition,
  EventMap,
  EventPayload,
} from './entities/event/event.types.js';
export {
  defaultProducerConfig,
  type BatchMessage,
  type ProduceOptions,
} from './features/publish/publish.js';
export type {
  CreateConsumerOptions,
  MessageHandler,
  TypedConsumer,
} from './features/consume/consume.js';
export { KafkaLibError, SerializationError } from './shared/errors.js';
export type { MessageHeaders } from './shared/headers.js';
