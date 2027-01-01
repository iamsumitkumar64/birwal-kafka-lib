import type { Consumer } from 'kafkajs';

export function commitNextOffset(
  consumer: Consumer,
  topic: string,
  partition: number,
  offset: string,
): Promise<void> {
  return consumer.commitOffsets([
    { topic, partition, offset: (BigInt(offset) + 1n).toString() },
  ]);
}
