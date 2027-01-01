import type { KafkaMessage } from 'kafkajs';
import type {
  EventContext,
  EventMap,
} from '../../../entities/event/model/event.types.js';
import type { EventRegistry } from '../../../entities/event/model/event-registry.js';
import { deserializeJson } from '../../../shared/codec/json-codec.js';
import type {
  CreateConsumerOptions,
  MessageHandler,
} from '../model/consume.types.js';

export interface ProcessMessageParams<TEvents extends EventMap> {
  topic: string;
  message: KafkaMessage;
  ctx: EventContext;
  handlers: ReadonlyMap<string, MessageHandler<any, any>>;
  registry: EventRegistry<TEvents>;
  onTombstone?: CreateConsumerOptions['onTombstone'];
}

export async function processMessage<TEvents extends EventMap>({
  topic,
  message,
  ctx,
  handlers,
  registry,
  onTombstone,
}: ProcessMessageParams<TEvents>): Promise<void> {
  if (message.value === null) {
    await onTombstone?.(ctx);
    return;
  }
  const handler = handlers.get(topic);
  if (!handler) return;
  const payload = deserializeJson(message.value, registry.get(topic)?.parse);
  await handler(payload, ctx);
}
