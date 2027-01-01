import { KafkaLibError } from '../../../shared/errors/kafka-errors.js';

export function assertUniqueEventNames(
  names: string[],
  existing: ReadonlyMap<string, unknown>,
): void {
  for (const name of names) {
    if (existing.has(name)) {
      throw new KafkaLibError(`Event "${name}" is already registered`);
    }
  }
}
