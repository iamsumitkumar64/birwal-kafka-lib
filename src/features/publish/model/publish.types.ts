import type { CompressionTypes, IHeaders } from 'kafkajs';

/**
 * Single message entry passed to `kafka.produceBatch()`.
 *
 * @typeParam TPayload - Event payload type inferred from the `EventRegistry`.
 */
export interface BatchMessage<TPayload> {
  /** Partition key (`string | Buffer | null`) for deterministic partition ordering. */
  key?: string | Buffer | null;
  /** Event payload (JSON-serialized, or `Buffer` for pre-encoded JSON bytes). */
  value: TPayload;
  /** Optional message headers (`undefined` entries are omitted). */
  headers?: Record<string, string | Buffer | undefined>;
  /** Optional explicit partition index. */
  partition?: number;
}

/**
 * Options for publishing a single typed Kafka event via `kafka.produce()`.
 *
 * @typeParam TPayload - Event payload type inferred from the `EventRegistry`.
 */
export interface ProduceOptions<TPayload> extends BatchMessage<TPayload> {
  /** Optional KafkaJS `CompressionTypes` codec. */
  compression?: CompressionTypes;
}

export interface RawMessage {
  key?: Buffer | null;
  value: Buffer | null;
  headers?: IHeaders;
}
