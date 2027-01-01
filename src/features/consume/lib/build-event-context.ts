import type { KafkaMessage } from 'kafkajs';
import type { EventContext } from '../../../entities/event/model/event.types.js';
import { normalizeHeaders } from '../../../shared/headers/kafka-headers.js';

export interface BuildEventContextParams {
  topic: string;
  partition: number;
  message: KafkaMessage;
  heartbeat: () => Promise<void>;
}

export function buildEventContext({
  topic,
  partition,
  message,
  heartbeat,
}: BuildEventContextParams): EventContext {
  return {
    topic,
    partition,
    offset: message.offset,
    timestamp: message.timestamp,
    key: message.key ? message.key.toString('utf8') : null,
    headers: normalizeHeaders(message.headers),
    heartbeat,
  };
}
