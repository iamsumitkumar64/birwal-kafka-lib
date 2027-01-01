import type { ConsumerConfig } from 'kafkajs';
import type { CreateConsumerOptions } from '../../features/consume/model/consume.types.js';

export function sanitizeConsumerConfig(
  options: CreateConsumerOptions,
): ConsumerConfig {
  const {
    onError: _onError,
    onTombstone: _onTombstone,
    fromBeginning: _fromBeginning,
    retryPolicy: _retryPolicy,
    dlq: _dlq,
    ...consumerConfig
  } = options;
  return consumerConfig;
}
