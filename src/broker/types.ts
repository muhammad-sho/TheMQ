/**
 * TheMQ public broker types.
 *
 * These are TheMQ's own stable contracts. Redis internals (key layout,
 * Lua scripts) must never leak into the public API — translation happens
 * in the broker service layer.
 */

/** Arbitrary JSON message body supplied by the producing application. */
type JsonPrimitive = string | number | boolean | null;
export type Json = JsonPrimitive | Json[] | { [key: string]: Json };

/** Where a message currently sits from a consumer's point of view. */
export type MessageState = "ready" | "delayed" | "unacked";

export interface BrokerMessage {
  id: string;
  queue: string;
  /** Application payload. */
  data: Json;
  state: MessageState;
  /** Consumer currently holding the message (`null` unless unacked). */
  consumerId: string | null;
  /** How many times the message has been delivered to a consumer. */
  deliveryCount: number;
  /** Epoch ms when the message becomes (or became) available. */
  availableAt: number;
  /** Epoch ms when an unacked lease expires (`0` = no deadline). */
  visibleAt: number;
  createdAt: number;
  updatedAt: number;
  /** n8n execution id processing this lease, when the consumer saved it. */
  executionId?: string | null;
}

export interface ConsumedMessage {
  id: string;
  queue: string;
  data: Json;
  deliveryCount: number;
  /** True when this message was delivered before (retry/redelivery). */
  redelivered: boolean;
  /**
   * True when a `waitForQueues` dependency outlived the configured
   * timeout and the message was released anyway. Callers that require a
   * strict gate should treat this as a failure signal.
   */
  dependencyTimedOut: boolean;
  /**
   * Epoch ms when the lease expires if the message is not acked
   * (`0` = held without a deadline until settled or disconnected,
   * RabbitMQ manual-ack style).
   */
  visibleAt: number;
}

export interface ConsumeResult {
  consumerId: string;
  messages: ConsumedMessage[];
}

export interface ConsumerInfo {
  id: string;
  prefetch: number;
  /** Messages currently leased to this consumer. */
  unacked: number;
}

export interface QueueStats {
  queue: string;
  /** Messages waiting for delivery. */
  ready: number;
  /** Messages hidden until their TTL/availableAt passes. */
  delayed: number;
  /** Messages leased to consumers awaiting ack. */
  unacked: number;
  consumers: ConsumerInfo[];
  /** True when more than 1000 consumers exist and the list is truncated. */
  consumersTruncated?: boolean | undefined;
  published: number;
  delivered: number;
  acked: number;
  requeued: number;
  deleted: number;
  /** Messages updated in place via upsert publishing. */
  updated: number;
  /** Messages moved to the dead-letter queue after exhausting retries. */
  deadLettered: number;
  createdAt: number;
}

export interface QueueSummary {
  queue: string;
  ready: number;
  delayed: number;
  unacked: number;
  consumers: number;
}

/** Stable TheMQ error codes (public API contract). */
export type TheMQErrorCode =
  | "VALIDATION_ERROR"
  | "UNAUTHENTICATED"
  | "NOT_FOUND"
  | "CONFLICT"
  | "SERVICE_UNAVAILABLE"
  | "INTERNAL_ERROR";

/**
 * Public broker limits. Enforced per call by API validation and clamped
 * again in the service layer, so the numbers live here — not copy-pasted
 * across schemas, config, and the broker.
 */
export const LEASE_TIMEOUT_MIN_MS = 100;
export const LEASE_TIMEOUT_MAX_MS = 43_200_000;
export const PREFETCH_MAX = 1000;
export const CONSUME_COUNT_MAX = 1000;
export const TTL_MAX_MS = 2_592_000_000;
/** Max dependency queues a consumer may wait on per delivery. */
export const WAIT_FOR_QUEUES_MAX = 20;

/** Optional dynamic match inside a dependency queue's message `data`. */
interface WaitForQueuesMatch {
  /** JSON key inside `Q.data`; top-level key or JSON path. Not message id. */
  key: string;
  /** Value to match (any JSON). Mutually exclusive with `valueFrom`. */
  value?: unknown;
  /**
   * Derive the value dynamically from the source message, e.g. `id`
   * or `data.<key>` (JSON path). Mutually exclusive with `value`.
   */
  valueFrom?: string | undefined;
}

/**
 * One `waitForQueues` entry: a plain queue name (hold while Q has the
 * same message id) or an object with an optional `match` on Q data.
 */
export type WaitForQueuesEntry = string | { queue: string; match?: WaitForQueuesMatch | undefined };

/** Queue name referenced by a `waitForQueues` entry. */
export function waitForQueuesEntryQueue(entry: WaitForQueuesEntry): string {
  return typeof entry === "string" ? entry : entry.queue;
}
/** Bounds for the optional dependency-wait timeout (0 = wait forever). */
export const WAIT_FOR_QUEUES_TIMEOUT_MIN_MS = 100;
export const WAIT_FOR_QUEUES_TIMEOUT_MAX_MS = 86_400_000;
