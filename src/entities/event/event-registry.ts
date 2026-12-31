import { KafkaLibError } from '../../shared/errors.js';
import type { EventDefinition, EventMap } from './event.types.js';

/**
 * Type-safe registry holding event/topic contracts and optional runtime validators.
 *
 * @typeParam TEvents - Accumulated map of registered events.
 */
export interface EventRegistry<TEvents extends EventMap = Record<never, never>> {
  /**
   * Registers a single event and returns the narrowed registry type.
   *
   * @param name - Topic / event name (must be unique).
   * @param definition - Event contract with optional `parse` validator.
   * @throws `KafkaLibError` if `name` is already registered.
   * @example
   * ```ts
   * const registry = createEventRegistry().register('order.created', {
   *   parse: (raw) => raw as { orderId: string; amount: number },
   * });
   * ```
   */
  register<K extends string, TPayload>(
    name: K,
    definition: EventDefinition<TPayload>,
  ): EventRegistry<TEvents & Record<K, EventDefinition<TPayload>>>;
  /**
   * Atomically registers multiple events from a map (e.g., per DDD bounded context).
   *
   * @param events - Map of event names to definitions.
   * @throws `KafkaLibError` if any event name is already registered (no partial mutation).
   * @example
   * ```ts
   * const registry = createEventRegistry().registerMany({
   *   'order.created': { parse: (raw) => raw as { orderId: string } },
   *   'email.send': { parse: (raw) => raw as { to: string } },
   * });
   * ```
   */
  registerMany<TNew extends EventMap>(
    events: TNew,
  ): EventRegistry<TEvents & TNew>;
  /** Returns the `EventDefinition` for `name`, or `undefined` if not registered. */
  get(name: string): EventDefinition | undefined;
  /** Returns `true` if `name` is registered. */
  has(name: string): boolean;
  /** Lists all registered event names. */
  list(): (keyof TEvents & string)[];
}

/**
 * Creates a new empty `EventRegistry` for defining typed Kafka events.
 *
 * @returns An empty `EventRegistry` ready for `.register()` / `.registerMany()` chaining.
 * @example
 * ```ts
 * import { createEventRegistry } from '@birwal/kafka';
 *
 * const registry = createEventRegistry().register('order.created', {
 *   parse: (raw) => raw as { orderId: string; amount: number },
 * });
 * ```
 */
export function createEventRegistry(): EventRegistry {
  const definitions = new Map<string, EventDefinition>();

  const registry: EventRegistry<EventMap> = {
    register: (name, definition) => registry.registerMany({ [name]: definition }),

    registerMany(events) {
      const entries = Object.entries(events);
      for (const [name] of entries) {
        if (definitions.has(name)) {
          throw new KafkaLibError(`Event "${name}" is already registered`);
        }
      }
      for (const [name, definition] of entries) {
        definitions.set(name, definition);
      }
      return registry as EventRegistry<any>;
    },

    get: (name) => definitions.get(name),
    has: (name) => definitions.has(name),
    list: () => [...definitions.keys()],
  };

  return registry as EventRegistry;
}
