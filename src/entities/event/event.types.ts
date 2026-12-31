import type { MessageHeaders } from '../../shared/headers.js';

export interface EventDefinition<TPayload = unknown> {
  parse?: (raw: unknown) => TPayload;
}

export type EventMap = Record<string, EventDefinition<any>>;

export type EventPayload<
  TEvents extends EventMap,
  K extends keyof TEvents,
> = TEvents[K] extends EventDefinition<infer TPayload> ? TPayload : never;

export interface EventContext<K extends string = string> {
  topic: K;
  partition: number;
  offset: string;
  timestamp: string;
  key: string | null;
  headers: MessageHeaders;
  heartbeat: () => Promise<void>;
}
