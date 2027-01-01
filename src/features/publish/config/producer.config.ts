import type { ProducerConfig } from 'kafkajs';

/**
 * Default KafkaJS producer configuration applied by `createKafka` (`idempotent: true`, `maxInFlightRequests: 5`).
 */
export const defaultProducerConfig: Readonly<ProducerConfig> = {
  idempotent: true,
  maxInFlightRequests: 5,
};
