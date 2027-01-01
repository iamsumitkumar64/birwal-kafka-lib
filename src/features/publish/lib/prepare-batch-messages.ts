import type { Message } from 'kafkajs';
import { serializeJson } from '../../../shared/codec/json-codec.js';
import { toKafkaHeaders } from '../../../shared/headers/kafka-headers.js';
import type { BatchMessage } from '../model/publish.types.js';

export function prepareBatchMessages<TPayload>(
  messages: BatchMessage<TPayload>[],
): Message[] {
  return messages.map((m) => ({
    key: m.key ?? null,
    value: serializeJson(m.value),
    headers: toKafkaHeaders(m.headers),
    partition: m.partition,
  }));
}
