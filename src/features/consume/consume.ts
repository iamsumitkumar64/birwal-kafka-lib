import type { Consumer, ConsumerConfig } from 'kafkajs';
import type {
  EventContext,
  EventMap,
  EventPayload,
} from '../../entities/event/event.types.js';
import type { EventRegistry } from '../../entities/event/event-registry.js';
import { decodePayload } from '../../shared/codec.js';
import { KafkaLibError } from '../../shared/errors.js';
import { normalizeHeaders } from '../../shared/headers.js';

export type MessageHandler<TPayload, K extends string = string> = (
  payload: TPayload,
  ctx: EventContext<K>,
) => Promise<void> | void;

export interface CreateConsumerOptions extends Omit<ConsumerConfig, 'groupId'> {
  groupId: string;
  onError?: (error: unknown, ctx: EventContext) => Promise<void> | void;
  onTombstone?: (ctx: EventContext) => Promise<void> | void;
  fromBeginning?: boolean;
}

export interface TypedConsumer<TEvents extends EventMap> {
  on<K extends keyof TEvents & string>(
    event: K,
    handler: MessageHandler<EventPayload<TEvents, K>, K>,
  ): TypedConsumer<TEvents>;
  start(): Promise<void>;
  stop(): Promise<void>;
}

export function createSubscriber<TEvents extends EventMap>(
  consumer: Consumer,
  registry: EventRegistry<TEvents>,
  options: CreateConsumerOptions,
): TypedConsumer<TEvents> {
  const handlers = new Map<string, MessageHandler<any, any>>();
  let started = false;

  const commitNext = (topic: string, partition: number, offset: string) =>
    consumer.commitOffsets([
      { topic, partition, offset: (BigInt(offset) + 1n).toString() },
    ]);

  const api: TypedConsumer<TEvents> = {
    on(event, handler) {
      if (started) {
        throw new KafkaLibError(
          `Cannot register "${event}" after consumer.start()`,
        );
      }
      if (!registry.has(event)) {
        throw new KafkaLibError(`Unknown event "${event}"`);
      }
      handlers.set(event, handler);
      return api;
    },

    async start() {
      if (started) return;
      if (handlers.size === 0) {
        throw new KafkaLibError('Register at least one event before start()');
      }
      started = true;
      await consumer.connect();

      const fromBeginning = options.fromBeginning ?? false;
      for (const topic of handlers.keys()) {
        await consumer.subscribe({ topic, fromBeginning });
      }

      await consumer.run({
        autoCommit: false,
        eachMessage: async ({ topic, partition, message, heartbeat }) => {
          const ctx: EventContext = {
            topic,
            partition,
            offset: message.offset,
            timestamp: message.timestamp,
            key: message.key ? message.key.toString('utf8') : null,
            headers: normalizeHeaders(message.headers),
            heartbeat,
          };

          try {
            if (message.value === null) {
              await options.onTombstone?.(ctx);
              await commitNext(topic, partition, message.offset);
              return;
            }
            const handler = handlers.get(topic);
            if (!handler) return;
            const def = registry.get(topic);
            const decoded = decodePayload(message.value, def?.parse);
            await handler(decoded, ctx);
            await commitNext(topic, partition, message.offset);
          } catch (err) {
            await options.onError?.(err, ctx);
            throw err;
          }
        },
      });
    },

    async stop() {
      if (!started) return;
      started = false;
      await consumer.disconnect();
    },
  };

  return api;
}
