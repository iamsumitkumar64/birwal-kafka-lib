import type { IHeaders } from 'kafkajs';

export type MessageHeaders = Record<string, string>;

const getHeaderString = (
  headers: IHeaders | undefined,
  key: string,
): string | undefined => {
  const raw = headers?.[key];
  if (raw === undefined) return undefined;
  if (typeof raw === 'string') return raw;
  if (Buffer.isBuffer(raw)) return raw.toString('utf8');
  if (Array.isArray(raw)) {
    const last = raw[raw.length - 1];
    return last === undefined
      ? undefined
      : Buffer.isBuffer(last)
        ? last.toString('utf8')
        : String(last);
  }
  return String(raw);
};

export const normalizeHeaders = (headers: IHeaders | undefined): MessageHeaders => {
  const out: MessageHeaders = {};
  if (!headers) return out;
  for (const key of Object.keys(headers)) {
    const val = getHeaderString(headers, key);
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
