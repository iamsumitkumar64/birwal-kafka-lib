import { SerializationError } from '../../../shared/errors/kafka-errors.js';
import type { RetryPolicy } from './consume.types.js';

const sleepWithHeartbeat = async (
  ms: number,
  heartbeat: () => Promise<void>,
): Promise<void> => {
  await heartbeat();
  if (ms <= 0) return;
  await new Promise<void>((resolve) => setTimeout(resolve, ms));
};

export async function executeWithRetry(
  runAttempt: () => Promise<void>,
  heartbeat: () => Promise<void>,
  retryPolicy?: RetryPolicy,
): Promise<void> {
  const maxRetries = Math.max(0, Math.floor(retryPolicy?.maxRetries ?? 0));
  const baseDelay = Math.max(0, retryPolicy?.delayMs ?? 0);
  const backoffFactor = Math.max(1, retryPolicy?.backoffFactor ?? 1);
  const retryOnSerialization = retryPolicy?.retryOnSerializationError ?? false;

  for (let attempt = 0; ; attempt += 1) {
    try {
      await runAttempt();
      return;
    } catch (err) {
      const isNonRetryable =
        err instanceof SerializationError && !retryOnSerialization;
      if (isNonRetryable || attempt >= maxRetries) {
        throw err;
      }
      const delayMs = baseDelay * backoffFactor ** attempt;
      await sleepWithHeartbeat(delayMs, heartbeat);
    }
  }
}
