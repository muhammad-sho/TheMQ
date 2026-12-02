/**
 * Dependency gate for the trigger node.
 *
 * Before a message is processed, wait until every listed queue no longer
 * contains a message with the same id. A missing or acknowledged message
 * releases the gate; a waiting or leased one keeps it closed.
 */

export type WaitOutcome = "clear" | "cancelled" | "timeout";

export interface WaitForQueuesOptions {
  messageId: string;
  queues: string[];
  /** Resolve true while the queue still holds a message with this id. */
  isPresent: (queue: string, messageId: string) => Promise<boolean>;
  /** Optional cancellation (trigger deactivation or connection close). */
  isCancelled?: () => boolean;
  /** 0 or omitted waits indefinitely. */
  timeoutMs?: number;
  pollIntervalMs?: number;
  maxPollIntervalMs?: number;
  sleep?: (ms: number) => Promise<void>;
}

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

const defaultSleep = (ms: number): Promise<void> =>
  new Promise((resolve) => setTimeout(resolve, ms));

/**
 * Poll until no listed queue contains the message.
 *
 * Polling backs off from `pollIntervalMs` to `maxPollIntervalMs` so a long
 * dependency does not hammer the API. Errors from `isPresent` propagate to
 * the caller.
 */
export async function waitForQueues(options: WaitForQueuesOptions): Promise<WaitOutcome> {
  const { messageId, queues, isPresent, isCancelled } = options;
  if (queues.length === 0) return "clear";

  const sleep = options.sleep ?? defaultSleep;
  const timeoutMs = options.timeoutMs ?? 0;
  const maxInterval = options.maxPollIntervalMs ?? 5000;
  const startedAt = Date.now();
  let interval = options.pollIntervalMs ?? 500;

  for (;;) {
    if (isCancelled?.()) return "cancelled";

    const present = await Promise.all(queues.map((queue) => isPresent(queue, messageId)));
    if (present.every((value) => !value)) return "clear";

    if (timeoutMs > 0 && Date.now() - startedAt >= timeoutMs) return "timeout";

    await sleep(interval);
    interval = Math.min(interval * 2, maxInterval);
  }
}
