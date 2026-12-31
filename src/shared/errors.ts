/**
 * Base error class thrown by `@birwal/kafka` for configuration, registry, and lifecycle failures.
 *
 * @example
 * ```ts
 * try {
 *   registry.register('order.created', {});
 * } catch (err) {
 *   if (err instanceof KafkaLibError) {
 *     console.error(err.message, err.cause);
 *   }
 * }
 * ```
 */
export class KafkaLibError extends Error {
  /** Underlying error that triggered this failure, if any. */
  override readonly cause?: unknown;
  constructor(message: string, cause?: unknown) {
    super(message);
    this.name = new.target.name;
    if (cause !== undefined) this.cause = cause;
  }
}

/**
 * Thrown when encoding a payload to JSON fails, incoming bytes are invalid JSON,
 * or an event's `parse` validator throws.
 *
 * @example
 * ```ts
 * onError: (err, ctx) => {
 *   if (err instanceof SerializationError) {
 *     console.error('Poison pill at', ctx.topic, ctx.offset);
 *   }
 * }
 * ```
 */
export class SerializationError extends KafkaLibError {}
