/**
 * Queue-name handling shared by the trigger node.
 */

/** Split a comma-separated queue list, trimming, dropping blanks and duplicates. */
export function parseQueueNames(value: unknown): string[] {
  if (typeof value !== "string") return [];

  const seen = new Set<string>();
  const queues: string[] = [];
  for (const part of value.split(",")) {
    const name = part.trim();
    if (name === "" || seen.has(name)) continue;
    seen.add(name);
    queues.push(name);
  }
  return queues;
}
