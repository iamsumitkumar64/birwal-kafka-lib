import type {
  CompressionTypes,
  Producer,
  ProducerConfig,
  RecordMetadata,
} from 'kafkajs';
import type {
  EventMap,
  EventPayload,
} from '../../../entities/event/model/event.types.js';
import type { EventRegistry } from '../../../entities/event/model/event-registry.js';
import { KafkaLibError } from '../../../shared/errors/kafka-errors.js';
import { defaultProducerConfig } from '../config/producer.config.js';
import { prepareBatchMessages } from '../lib/prepare-batch-messages.js';
import { createProducerConnection } from '../model/producer-connection.js';
import type {
  BatchMessage,
  ProduceOptions,
  RawMessage,
} from '../model/publish.types.js';

export function createPublisher<TEvents extends EventMap>(
  createProducer: (config?: ProducerConfig) => Producer,
  registry: EventRegistry<TEvents>,
  producerConfig?: ProducerConfig,
) {
  const producer = createProducer({
    ...defaultProducerConfig,
    ...producerConfig,
  });
  const connection = createProducerConnection(producer);

  const produceBatch = async <K extends keyof TEvents & string>(
    event: K,
    messages: BatchMessage<EventPayload<TEvents, K>>[],
    compression?: CompressionTypes,
  ): Promise<RecordMetadata[]> => {
    if (!registry.has(event)) {
      throw new KafkaLibError(`Unknown event "${event}"`);
    }
    if (messages.length === 0) return [];
    const serializedMessages = prepareBatchMessages(messages);
    await connection.ensureConnected();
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

    async sendRaw(
      topic: string,
      message: RawMessage,
    ): Promise<RecordMetadata[]> {
      await connection.ensureConnected();
      return producer.send({
        topic,
        acks: -1,
        messages: [
          {
            key: message.key ?? null,
            value: message.value,
            headers: message.headers,
          },
        ],
      });
    },

    disconnect: connection.disconnect,
  };
}
