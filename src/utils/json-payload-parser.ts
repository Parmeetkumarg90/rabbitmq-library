import { jsonrepair } from 'jsonrepair';

/**
 * Safely parses an AMQP message buffer into a JSON object,
 * falling back to jsonrepair for malformed JSON and {} if unrecoverable.
 */
export function parseMessagePayload(
  content: Buffer,
): Record<string, unknown> {
  const raw = content.toString();
  try {
    return JSON.parse(raw) as Record<string, unknown>;
  } catch {
    try {
      const repaired = jsonrepair(raw || '{}');
      return JSON.parse(repaired) as Record<string, unknown>;
    } catch {
      return {};
    }
  }
}
