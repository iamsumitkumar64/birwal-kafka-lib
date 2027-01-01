import type { IHeaders, KafkaMessage } from 'kafkajs';

export function buildDlqHeaders(
  err: unknown,
  topic: string,
  partition: number,
  message: KafkaMessage,
): IHeaders {
  return {
    ...message.headers,
    'x-dlq-original-topic': topic,
    'x-dlq-original-partition': String(partition),
    'x-dlq-original-offset': message.offset,
    'x-dlq-error-name': err instanceof Error ? err.name : 'Error',
    'x-dlq-error-message': err instanceof Error ? err.message : String(err),
    'x-dlq-failed-at': new Date().toISOString(),
  };
}
