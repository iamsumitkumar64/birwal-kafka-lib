import { KafkaLibError } from '../../shared/errors.js';
import type { EventDefinition, EventMap } from './event.types.js';

export interface EventRegistry<TEvents extends EventMap = Record<never, never>> {
  register<K extends string, TPayload>(
    name: K,
    definition: EventDefinition<TPayload>,
  ): EventRegistry<TEvents & Record<K, EventDefinition<TPayload>>>;
  registerMany<TNew extends EventMap>(
    events: TNew,
  ): EventRegistry<TEvents & TNew>;
  get(name: string): EventDefinition | undefined;
  has(name: string): boolean;
  list(): (keyof TEvents & string)[];
}

export function createEventRegistry(): EventRegistry {
  const map = new Map<string, EventDefinition>();

  const registry: EventRegistry<EventMap> = {
    register(name, definition) {
      if (map.has(name)) {
        throw new KafkaLibError(`Event "${name}" is already registered`);
      }
      map.set(name, definition);
      return registry as EventRegistry<any>;
    },

    registerMany(events) {
      for (const [name, definition] of Object.entries(events)) {
        registry.register(name, definition);
      }
      return registry as EventRegistry<any>;
    },

    get: (name) => map.get(name),
    has: (name) => map.has(name),
    list: () => [...map.keys()],
  };

  return registry as EventRegistry;
}
