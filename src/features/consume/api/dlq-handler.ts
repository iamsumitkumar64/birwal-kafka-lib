import type { KafkaMessage } from 'kafkajs';
import type { EventContext } from '../../../entities/event/model/event.types.js';
import { buildDlqHeaders } from '../lib/dlq-headers.js';
import type { DlqOptions, RawPublisher } from '../model/consume.types.js';

export interface SendToDlqParams {
  err: unknown;
  topic: string;
  partition: number;
  message: KafkaMessage;
  ctx: EventContext;
  dlq: DlqOptions;
  publishRaw: RawPublisher;
}

export async function sendToDlq({
  err,
  topic,
  partition,
  message,
  ctx,
  dlq,
  publishRaw,
}: SendToDlqParams): Promise<void> {
  const dlqTopic =
    typeof dlq.topic === 'function'
      ? dlq.topic(topic)
      : (dlq.topic ?? `${topic}.dlq`);

  await publishRaw(dlqTopic, {
    key: message.key,
    value: message.value,
    headers: buildDlqHeaders(err, topic, partition, message),
  });
  await dlq.onDeadLetter?.(err, ctx, dlqTopic);
}
