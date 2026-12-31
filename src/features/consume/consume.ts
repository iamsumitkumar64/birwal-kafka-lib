import type { Consumer, ConsumerConfig } from 'kafkajs';
import type {
  EventContext,
  EventMap,
  EventPayload,
} from '../../entities/event/event.types.js';
import type { EventRegistry } from '../../entities/event/event-registry.js';
import { deserializeJson } from '../../shared/codec.js';
import { KafkaLibError } from '../../shared/errors.js';
import { normalizeHeaders } from '../../shared/headers.js';

/**
 * Handler invoked for each decoded Kafka message of event `K`.
 *
 * @typeParam TPayload - Decoded (and optionally validated) payload type.
 * @typeParam K - Event/topic name literal.
 * @param payload - Decoded event payload.
 * @param ctx - Message metadata and `heartbeat()` helper.
 */
export type MessageHandler<TPayload, K extends string = string> = (
  payload: TPayload,
  ctx: EventContext<K>,
) => Promise<void> | void;

/**
 * Configuration for `kafka.createConsumer()`, extending KafkaJS `ConsumerConfig`.
 */
export interface CreateConsumerOptions extends Omit<ConsumerConfig, 'groupId'> {
  /** Consumer group identifier. */
  groupId: string;
  /** Optional hook invoked when JSON decoding, validation, or the handler throws (before rethrowing). */
  onError?: (error: unknown, ctx: EventContext) => Promise<void> | void;
  /** Optional hook invoked for tombstone records (`message.value === null`) before committing `offset + 1`. */
  onTombstone?: (ctx: EventContext) => Promise<void> | void;
  /** Whether to read from the earliest offset when no committed offset exists (default: `false`). */
  fromBeginning?: boolean;
}

/**
 * Typed Kafka consumer that commits `offset + 1` only after handlers resolve.
 *
 * @typeParam TEvents - Registered event map.
 */
export interface TypedConsumer<TEvents extends EventMap> {
  /**
   * Registers a typed handler for a registered event before calling `start()`.
   *
   * @param event - Registered event/topic name.
   * @param handler - Async or sync message handler.
   * @returns `this` consumer for chaining.
   * @throws `KafkaLibError` if called after `start()` or for an unregistered event.
   */
  on<K extends keyof TEvents & string>(
    event: K,
    handler: MessageHandler<EventPayload<TEvents, K>, K>,
  ): TypedConsumer<TEvents>;
  /** Connects, subscribes to all registered events, and starts consuming with `autoCommit: false`. */
  start(): Promise<void>;
  /** Stops and disconnects the consumer. */
  stop(): Promise<void>;
}

export function createSubscriber<TEvents extends EventMap>(
  consumer: Consumer,
  registry: EventRegistry<TEvents>,
  options: CreateConsumerOptions,
): TypedConsumer<TEvents> {
  const handlers = new Map<string, MessageHandler<any, any>>();
  let started = false;
  let startPromise: Promise<void> | null = null;

  const commitNextOffset = (topic: string, partition: number, offset: string) =>
    consumer.commitOffsets([
      { topic, partition, offset: (BigInt(offset) + 1n).toString() },
    ]);

  const startConsumer = async () => {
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
          } else {
            const handler = handlers.get(topic);
            if (!handler) return;
            const payload = deserializeJson(
              message.value,
              registry.get(topic)?.parse,
            );
            await handler(payload, ctx);
          }
          await commitNextOffset(topic, partition, message.offset);
        } catch (err) {
          await options.onError?.(err, ctx);
          throw err;
        }
      },
    });

    started = true;
  };

  const api: TypedConsumer<TEvents> = {
    on(event, handler) {
      if (started || startPromise) {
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
      if (startPromise) {
        await startPromise;
        return;
      }
      if (handlers.size === 0) {
        throw new KafkaLibError('Register at least one event before start()');
      }

      startPromise = startConsumer();
      try {
        await startPromise;
      } finally {
        startPromise = null;
      }
    },

    async stop() {
      if (startPromise) await startPromise.catch(() => {});
      if (!started) return;
      started = false;
      await consumer.disconnect();
    },
  };

  return api;
}
