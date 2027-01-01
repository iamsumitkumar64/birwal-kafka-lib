import { SerializationError } from '../errors/kafka-errors.js';

export const serializeJson = (value: unknown): string | Buffer => {
  if (Buffer.isBuffer(value)) return value;
  let encoded: string | undefined;
  try {
    encoded = JSON.stringify(value);
  } catch (err) {
    throw new SerializationError('Failed to serialize payload to JSON', err);
  }
  if (encoded === undefined) {
    throw new SerializationError(
      'Failed to serialize payload to JSON: value produced undefined',
    );
  }
  return encoded;
};

export const deserializeJson = <T>(
  raw: Buffer,
  parse?: (input: unknown) => T,
): T => {
  let json: unknown;
  try {
    json = JSON.parse(raw.toString('utf8'));
  } catch (err) {
    throw new SerializationError('Failed to parse payload as JSON', err);
  }
  if (!parse) return json as T;
  try {
    return parse(json);
  } catch (err) {
    throw new SerializationError('Payload failed schema validation', err);
  }
};
