import type { Consumer } from 'kafkajs';
import { KafkaLibError } from '../../../shared/errors/kafka-errors.js';
import type { MessageHandler } from './consume.types.js';

export function createSubscriptionState(consumer: Consumer) {
  const handlers = new Map<string, MessageHandler<any, any>>();
  let started = false;
  let startPromise: Promise<void> | null = null;

  return {
    handlers,

    assertCanRegister(event: string): void {
      if (started || startPromise) {
        throw new KafkaLibError(
          `Cannot register "${event}" after consumer.start()`,
        );
      }
    },

    async start(startFn: () => Promise<void>): Promise<void> {
      if (started) return;
      if (startPromise) {
        await startPromise;
        return;
      }
      if (handlers.size === 0) {
        throw new KafkaLibError('Register at least one event before start()');
      }

      startPromise = startFn().then(() => {
        started = true;
      });
      try {
        await startPromise;
      } finally {
        startPromise = null;
      }
    },

    async stop(): Promise<void> {
      if (startPromise) await startPromise.catch(() => {});
      if (!started) return;
      started = false;
      await consumer.disconnect();
    },
  };
}
