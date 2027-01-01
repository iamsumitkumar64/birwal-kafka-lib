import type { MessageHeaders } from '../../../shared/headers/kafka-headers.js';

/**
 * Definition for a single Kafka event/topic registered in an `EventRegistry`.
 *
 * @typeParam TPayload - Strongly-typed payload shape for producers and consumers.
 */
export interface EventDefinition<TPayload = unknown> {
  /**
   * Optional runtime validator/parser (e.g., Zod `.parse` or custom guard) invoked on incoming JSON payloads.
   *
   * @param raw - Parsed JSON value from the Kafka message.
   * @returns Validated `TPayload`.
   */
  parse?: (raw: unknown) => TPayload;
}

/**
 * Mapping of event/topic names to their `EventDefinition` contracts.
 */
export type EventMap = Record<string, EventDefinition<any>>;

/**
 * Extracts the payload type `TPayload` for event `K` from an `EventMap`.
 */
export type EventPayload<
  TEvents extends EventMap,
  K extends keyof TEvents,
> = TEvents[K] extends EventDefinition<infer TPayload> ? TPayload : never;

/**
 * Metadata and control utilities passed to message, tombstone, and error handlers.
 *
 * @typeParam K - Event/topic name literal.
 */
export interface EventContext<K extends string = string> {
  /** Kafka topic / registered event name. */
  topic: K;
  /** Partition index the message was read from. */
  partition: number;
  /** Stringified Kafka offset of the message. */
  offset: string;
  /** Broker timestamp (ms since epoch as a string). */
  timestamp: string;
  /** UTF-8 decoded message key, or `null` when no key was set. */
  key: string | null;
  /** Normalized UTF-8 headers. */
  headers: MessageHeaders;
  /** Sends a consumer-group heartbeat to prevent session timeouts during long-running handlers. */
  heartbeat: () => Promise<void>;
}
