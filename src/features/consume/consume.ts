import type { Consumer } from 'kafkajs';
import type { EventMap } from '../../entities/event/model/event.types.js';
import type { EventRegistry } from '../../entities/event/model/event-registry.js';
import { KafkaLibError } from '../../shared/errors/kafka-errors.js';
import { sendToDlq } from './api/dlq-handler.js';
import { processMessage } from './api/message-processor.js';
import { commitNextOffset } from './api/offset-committer.js';
import { buildEventContext } from './lib/build-event-context.js';
import type {
  CreateConsumerOptions,
  RawPublisher,
  TypedConsumer,
} from './model/consume.types.js';
import { executeWithRetry } from './model/retry-runner.js';
import { createSubscriptionState } from './model/subscription-state.js';

export function createSubscriber<TEvents extends EventMap>(
  consumer: Consumer,
  registry: EventRegistry<TEvents>,
  options: CreateConsumerOptions,
  publishRaw?: RawPublisher,
): TypedConsumer<TEvents> {
  if (options.dlq && !publishRaw) {
    throw new KafkaLibError('DLQ requires a raw publisher');
  }

  const state = createSubscriptionState(consumer);

  const startConsumer = async () => {
    await consumer.connect();

    const fromBeginning = options.fromBeginning ?? false;
    for (const topic of state.handlers.keys()) {
      await consumer.subscribe({ topic, fromBeginning });
    }

    await consumer.run({
      autoCommit: false,
      eachMessage: async ({ topic, partition, message, heartbeat }) => {
        const ctx = buildEventContext({ topic, partition, message, heartbeat });

        try {
          await executeWithRetry(
            () =>
              processMessage({
                topic,
                message,
                ctx,
                handlers: state.handlers,
                registry,
                onTombstone: options.onTombstone,
              }),
            heartbeat,
            options.retryPolicy,
          );
          await commitNextOffset(consumer, topic, partition, message.offset);
        } catch (err) {
          if (options.dlq && publishRaw) {
            await sendToDlq({
              err,
              topic,
              partition,
              message,
              ctx,
              dlq: options.dlq,
              publishRaw,
            });
            await commitNextOffset(consumer, topic, partition, message.offset);
            return;
          }
          await options.onError?.(err, ctx);
          throw err;
        }
      },
    });
  };

  const api: TypedConsumer<TEvents> = {
    on(event, handler) {
      state.assertCanRegister(event);
      if (!registry.has(event)) {
        throw new KafkaLibError(`Unknown event "${event}"`);
      }
      state.handlers.set(event, handler);
      return api;
    },

    start: () => state.start(startConsumer),
    stop: state.stop,
  };

  return api;
}
