import type { IHeaders } from 'kafkajs';

/**
 * Normalized Kafka message headers with `Buffer` and array values converted to UTF-8 strings.
 */
export type MessageHeaders = Record<string, string>;

const normalizeHeaderValue = (raw: IHeaders[string]): string | undefined => {
  if (raw === undefined) return undefined;
  if (typeof raw === 'string') return raw;
  if (Buffer.isBuffer(raw)) return raw.toString('utf8');
  const value = Array.isArray(raw) ? raw[raw.length - 1] : raw;
  if (value === undefined) return undefined;
  return Buffer.isBuffer(value) ? value.toString('utf8') : String(value);
};

export const normalizeHeaders = (headers: IHeaders | undefined): MessageHeaders => {
  const out: MessageHeaders = {};
  if (!headers) return out;
  for (const [key, raw] of Object.entries(headers)) {
    const val = normalizeHeaderValue(raw);
    if (val !== undefined) out[key] = val;
  }
  return out;
};

export const toKafkaHeaders = (
  headers: Record<string, string | Buffer | undefined> | undefined,
): IHeaders | undefined => {
  if (!headers) return undefined;
  const out: IHeaders = {};
  for (const [k, v] of Object.entries(headers)) {
    if (v !== undefined) out[k] = v;
  }
  return out;
};
