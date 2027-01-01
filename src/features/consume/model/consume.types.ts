import type { ConsumerConfig, IHeaders } from 'kafkajs';
import type {
  EventContext,
  EventMap,
  EventPayload,
} from '../../../entities/event/model/event.types.js';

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
 * Bounded retry policy for consumer message processing.
 */
export interface RetryPolicy {
  /** Maximum number of retry attempts after the initial failure (default: `0`). */
  maxRetries: number;
  /** Initial delay in milliseconds before the first retry (default: `0`). */
  delayMs?: number;
  /** Exponential backoff multiplier applied on each subsequent retry (default: `1`). */
  backoffFactor?: number;
  /** Whether to retry `SerializationError` failures (default: `false`). */
  retryOnSerializationError?: boolean;
}

/**
 * Dead-letter queue (DLQ) configuration for failed consumer messages.
 */
export interface DlqOptions {
  /** Target DLQ topic name or resolver function (default: `` `${originalTopic}.dlq` ``). */
  topic?: string | ((originalTopic: string) => string);
  /** Optional hook invoked after publishing to the DLQ and before committing `offset + 1`. */
  onDeadLetter?: (
    error: unknown,
    ctx: EventContext,
    dlqTopic: string,
  ) => Promise<void> | void;
}

/**
 * Configuration for `kafka.createConsumer()`, extending KafkaJS `ConsumerConfig`.
 */
export interface CreateConsumerOptions extends Omit<ConsumerConfig, 'groupId'> {
  /** Consumer group identifier. */
  groupId: string;
  /** Optional hook invoked when processing fails and is not handled by `dlq` (before rethrowing). */
  onError?: (error: unknown, ctx: EventContext) => Promise<void> | void;
  /** Optional hook invoked for tombstone records (`message.value === null`) before committing `offset + 1`. */
  onTombstone?: (ctx: EventContext) => Promise<void> | void;
  /** Whether to read from the earliest offset when no committed offset exists (default: `false`). */
  fromBeginning?: boolean;
  /** Optional bounded retry policy applied before routing to `dlq` or rethrowing. */
  retryPolicy?: RetryPolicy;
  /** Optional dead-letter queue configuration for poison-pill or exhausted messages. */
  dlq?: DlqOptions;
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

export type RawPublisher = (
  topic: string,
  message: {
    key?: Buffer | null;
    value: Buffer | null;
    headers?: IHeaders;
  },
) => Promise<unknown>;
