import { SerializationError } from './errors.js';

export const encodePayload = (value: unknown): string | Buffer => {
  if (Buffer.isBuffer(value) || typeof value === 'string') return value;
  try {
    return JSON.stringify(value);
  } catch (err) {
    throw new SerializationError('Failed to serialize payload to JSON', err);
  }
};

export const decodePayload = <T>(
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
