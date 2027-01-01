import type { Producer } from 'kafkajs';

export function createProducerConnection(producer: Producer) {
  let connected = false;
  let connectPromise: Promise<void> | null = null;
  let connectionId = 0;

  return {
    async ensureConnected(): Promise<void> {
      if (connected) return;
      const currentId = connectionId;
      connectPromise ??= producer
        .connect()
        .then(() => {
          if (connectionId === currentId) {
            connected = true;
          }
        })
        .catch((err: unknown) => {
          if (connectionId === currentId) {
            connectPromise = null;
          }
          throw err;
        });
      await connectPromise;
    },

    async disconnect(): Promise<void> {
      if (!connected && !connectPromise) return;
      connectionId += 1;
      connected = false;
      connectPromise = null;
      await producer.disconnect();
    },
  };
}
