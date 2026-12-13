import type { Redis } from "ioredis";
import { ApiError, classifyBackendError } from "../api/errors.js";
import { generateConsumerId } from "./ids.js";
import { escapeGlob, messageKey, pendingKey, queueKeys, type QueueKeys } from "./keys.js";
import {
  ACK_SCRIPT,
  CANCEL_CONSUMER_SCRIPT,
  CLEAR_LEASE_DEADLINE_SCRIPT,
  CONSUME_SCRIPT,
  DECLARE_SCRIPT,
  DELETE_MESSAGE_SCRIPT,
  DELETE_QUEUE_SCRIPT,
  PUBLISH_SCRIPT,
  RECOVER_ORPHANS_SCRIPT,
  REQUEUE_SCRIPT,
  SET_EXECUTION_SCRIPT,
  SET_TTL_SCRIPT,
  STATS_SCRIPT,
  SWEEP_SCRIPT,
} from "./lua.js";
import type {
  BrokerMessage,
  ConsumeResult,
  ConsumedMessage,
  ConsumerInfo,
  Json,
  MessageState,
  QueueStats,
  QueueSummary,
} from "./types.js";
import {
  LEASE_TIMEOUT_MAX_MS,
  LEASE_TIMEOUT_MIN_MS,
  PREFETCH_MAX,
  WAIT_FOR_QUEUES_MAX,
  WAIT_FOR_QUEUES_TIMEOUT_MAX_MS,
  WAIT_FOR_QUEUES_TIMEOUT_MIN_MS,
  waitForQueuesEntryQueue,
  type WaitForQueuesEntry,
} from "./types.js";

export interface BrokerOptions {
  prefix: string;
  defaultVisibilityTimeoutMs: number;
  defaultPrefetch: number;
  maxConsumeCount: number;
  maxMessageBytes: number;
  /** Max waiting + unacked messages per queue (0 = unlimited). */
  maxQueueLength: number;
  /** Delivery attempts before dead-lettering (0 = retry forever). */
  maxDeliveryAttempts: number;
  /** Destination queue for exhausted messages (required when capping). */
  deadLetterQueue?: string | undefined;
  /** Default dependency-wait timeout in ms (0 = wait forever). */
  defaultWaitForQueuesTimeoutMs: number;
}

export interface PublishOptions {
  /** Message id (the upsert key). Always explicit — never generated. */
  id: string;
  /** Delay before the message becomes available (ms from now). */
  ttlMs?: number | undefined;
  /**
   * Update a waiting (ready/delayed) message in place with new data and
   * TTL. Without this, waiting duplicates conflict. Leased messages are
   * governed by `ifProcessing`, not by upsert.
   */
  upsert?: boolean | undefined;
  /**
   * What to do only when the existing message is currently leased:
   * `'error'` (default) rejects with 409, `'skip'` leaves it untouched,
   * `'requeue'` settles the lease and queues the new data/delay at a
   * fresh delivery count, `'cancel_requeue'` does the same while
   * preserving the delivery count (the caller stops the holder; at the
   * delivery cap the new data dead-letters instead, like `requeue`).
   */
  ifProcessing?: PublishIfProcessing | undefined;
}

/** Publish policy for an existing message that is currently leased. */
type PublishIfProcessing = "error" | "skip" | "requeue" | "cancel_requeue";

export interface PublishedMessage {
  id: string;
  queue: string;
  state: MessageState;
  availableAt: number;
  createdAt: number;
  /** True when an existing message was updated instead of created. */
  upserted: boolean;
  /** True when a leased message was left untouched (ifProcessing: skip). */
  skipped: boolean;
  /** Deliveries so far (0 for new/upserted/requeue, preserved for cancel_requeue, current when skipped). */
  deliveryCount: number;
  /** Which leased-message policy was applied, when one was. */
  ifProcessingApplied?: "requeue" | "cancel_requeue" | undefined;
  /** Consumer that held the lease settled by requeue/cancel_requeue. */
  holderConsumerId?: string | undefined;
  /** Execution id saved for that lease, when one was saved. */
  holderExecutionId?: string | null | undefined;
  /**
   * True when cancel_requeue preserved a delivery count already at the
   * configured cap: the new data dead-lettered instead of requeueing
   * (the holder is still reported for cancellation).
   */
  deadLettered?: boolean | undefined;
  /** Dead-letter queue name and message id, present on a DLQ move. */
  deadLetterQueue?: string | undefined;
  deadLetteredId?: string | undefined;
}

export interface ConsumeOptions {
  consumerId?: string | undefined;
  count?: number | undefined;
  visibilityTimeoutMs?: number | undefined;
  /** Max leased messages per consumer (-1/undefined keeps the stored value). */
  prefetch?: number | undefined;
  /**
   * Hold deliveries without a visibility deadline (RabbitMQ manual-ack
   * semantics): the message stays leased until it is acked, requeued, or
   * its consumer disconnects. Used by persistent (WebSocket) consumers;
   * connectionless REST reads keep a finite lease so abandoned work still
   * returns to the queue.
   */
  noExpiry?: boolean | undefined;
  /**
   * Hold messages while any dependency queue still satisfies the entry.
   * A plain name holds while `Q` has the same message id; `{queue,match?}`
   * can match a JSON value inside `Q.data`. Missing/acked/deleted copies
   * release; ready, delayed, and leased pending copies keep it (never
   * leased while waiting). Checked atomically at delivery time, per
   * message: later ungated messages deliver while a gated one waits.
   */
  waitForQueues?: WaitForQueuesEntry[] | undefined;
  /**
   * Release a gated message after this many ms even if a dependency
   * still holds it (0/undefined uses the server default; 0 = forever).
   */
  waitForQueuesTimeoutMs?: number | undefined;
}

export interface RequeueOptions {
  /** Replacement payload for the next delivery. */
  data?: Json | undefined;
  /** Delay before the message becomes available again (ms from now). */
  ttlMs?: number | undefined;
  /** Expected lease owner; mismatch rejects as a stale lease. */
  consumerId?: string | undefined;
  /** Expected delivery count; mismatch rejects as a stale lease. */
  deliveryCount?: number | undefined;
}

export interface AckOptions {
  /** Expected lease owner; mismatch rejects as a stale lease. */
  consumerId?: string | undefined;
  /** Expected delivery count; mismatch rejects as a stale lease. */
  deliveryCount?: number | undefined;
}

export interface RequeuedMessage {
  id: string;
  queue: string;
  /** False when the retry cap sent the message to the dead-letter queue. */
  requeued: boolean;
  /** True when the message moved to the dead-letter queue. */
  deadLettered: boolean;
  /** Dead-letter queue name and message id, present on a DLQ move. */
  deadLetterQueue?: string | undefined;
  deadLetteredId?: string | undefined;
  state: MessageState;
  availableAt: number;
  deliveries: number;
  /** Consumer that held the lease when it was settled (internal). */
  holder: string | null;
}

type ScriptCaller = (...args: Array<string | number>) => Promise<unknown>;

/** Bounds for monitoring reads so fleet size never drives reply size. */
const MAX_LIST_QUEUES = 1000;
const MAX_LIST_CONSUMERS = 1000;
/** SCAN batch size for queue deletion and consumer cancellation. */
const SCAN_COUNT = 500;
/** SCAN rounds per delete-queue attempt before returning PARTIAL. */
const DELETE_MAX_ITERS = 200;
/** Delete-queue pass budget; each pass carries SCAN cursors forward. */
const DELETE_MAX_ATTEMPTS = 100_000;
/** Cancel-consumer page bound so a giant consumer set cannot loop forever. */
const CANCEL_MAX_PAGES = 100;
/** Orphan-recovery page bound; effectively unbounded, cursor-driven. */
const RECOVER_MAX_PAGES = 1_000_000;

/** Fired when a queue may have messages available (drives push consumers). */
export type BrokerChangeHandler = (queue: string) => void;

/** Listener for queue deletion so persistent consumers can close cleanly. */
export type BrokerDeleteHandler = (queue: string) => void;

function isMessageState(value: unknown): value is MessageState {
  return value === "ready" || value === "delayed" || value === "unacked";
}

function asArray(reply: unknown, script: string): unknown[] {
  if (!Array.isArray(reply)) {
    throw ApiError.internal(`Unexpected reply from ${script}.`);
  }
  return reply;
}

function asString(value: unknown, script: string): string {
  if (typeof value === "string") return value;
  if (typeof value === "number") return String(value);
  throw ApiError.internal(`Unexpected reply from ${script}.`);
}

function asNumber(value: unknown, script: string): number {
  const num = typeof value === "number" ? value : Number(value);
  if (!Number.isFinite(num)) {
    throw ApiError.internal(`Unexpected reply from ${script}.`);
  }
  return num;
}

/** Parse a numeric hash field; missing is 0, corrupt data is an internal error. */
function numberField(record: Record<string, string>, field: string, script: string): number {
  const raw = record[field];
  if (raw === undefined || raw === "") return 0;
  const value = Number(raw);
  if (!Number.isFinite(value)) {
    throw ApiError.internal(`Corrupt ${field} in backend (${script}).`);
  }
  return value;
}

/** Unwrap ioredis pipeline [err, value] tuples into values. */
function pipelineValues(results: unknown, operation: string): unknown[] {
  if (!Array.isArray(results)) {
    throw ApiError.internal(`No reply from ${operation}.`);
  }
  return results.map((entry) => {
    if (!Array.isArray(entry) || entry.length < 2) {
      throw ApiError.internal(`Unexpected reply from ${operation}.`);
    }
    const [err, value] = entry as [unknown, unknown];
    if (err !== null && err !== undefined) {
      throw classifyBackendError(err, operation);
    }
    return value;
  });
}

/** Parse a flat [field, value, ...] array into a record. */
function flatToRecord(value: unknown, script: string): Record<string, string> {
  const items = asArray(value, script);
  const record: Record<string, string> = {};
  for (let i = 0; i + 1 < items.length; i += 2) {
    record[asString(items[i], script)] = asString(items[i + 1], script);
  }
  return record;
}

/** Leased messages can only be settled, never overwritten or deleted. */
function unackedConflict(queue: string, id: string): ApiError {
  return new ApiError("CONFLICT", `Message '${id}' is unacked; ack or requeue it first.`, {
    resource: { type: "message", id, queue },
  });
}

/** Serialize a payload and enforce the configured message-size limit. */
function encodePayload(data: Json, maxMessageBytes: number): string {
  const dataJson = JSON.stringify(data);
  if (Buffer.byteLength(dataJson, "utf8") > maxMessageBytes) {
    throw ApiError.validation(`Message payload exceeds the ${String(maxMessageBytes)} byte limit.`);
  }
  return dataJson;
}

/** Decode a stored payload; corrupt Redis data is an internal error. */
function decodePayload(raw: string | undefined): Json {
  try {
    return JSON.parse(raw ?? "null") as Json;
  } catch {
    throw ApiError.internal("Stored message payload is corrupt.");
  }
}

/**
 * Parse an ack/requeue reply: OK returns the full parts array, missing and
 * conflicting leases throw the same errors as the individual callers.
 */
function settleReply(
  reply: unknown,
  script: string,
  queue: string,
  id: string,
  verb: string,
): unknown[] {
  const parts = asArray(reply, script);
  const status = asString(parts[0], script);
  if (status === "OK") return parts;
  if (status === "NOT_FOUND") throw ApiError.notFound("message", id, queue);
  if (status === "STALE") {
    throw new ApiError(
      "CONFLICT",
      `Message '${id}' lease changed; it is no longer held by the expected consumer delivery.`,
      {
        resource: { type: "message", id, queue },
      },
    );
  }
  const state = asString(parts[1] ?? "", script);
  throw new ApiError(
    "CONFLICT",
    `Cannot ${verb} message '${id}' while it is ${state === "" ? "unavailable" : state}.`,
    { resource: { type: "message", id, queue } },
  );
}

/** Parse a delete/TTL reply: waiting states share the same two failures. */
function waitingReply(reply: unknown, script: string, queue: string, id: string): unknown[] {
  const parts = asArray(reply, script);
  const status = asString(parts[0], script);
  if (status === "NOT_FOUND") throw ApiError.notFound("message", id, queue);
  if (status === "CONFLICT") throw unackedConflict(queue, id);
  return parts;
}

function parseMessageHash(record: Record<string, string>, queue: string): BrokerMessage {
  const stateRaw = record["state"];
  if (!isMessageState(stateRaw)) {
    throw ApiError.internal("Unexpected message state in backend.");
  }
  const data = decodePayload(record["data"]);
  const consumer = record["consumer"] ?? "";
  return {
    id: record["id"] ?? "",
    queue,
    data,
    state: stateRaw,
    consumerId: consumer === "" ? null : consumer,
    deliveryCount: numberField(record, "deliveries", "message"),
    availableAt: numberField(record, "availableAt", "message"),
    visibleAt: numberField(record, "visibleAt", "message"),
    createdAt: numberField(record, "createdAt", "message"),
    updatedAt: numberField(record, "updatedAt", "message"),
    executionId:
      record["executionId"] === undefined || record["executionId"] === ""
        ? null
        : record["executionId"],
  };
}

/** Mirror of the Lua destination-id derivation (including long-id hashing). */
function deadLetterDestId(queue: string, id: string): string {
  const destId = `${queue}:${id}`;
  const bytes = Buffer.from(destId, "utf8");
  if (bytes.length <= 500) return destId;
  let h1 = 5381;
  let h2 = 2166136261;
  for (const byte of bytes) {
    h1 = (h1 * 33 + byte) % 4294967296;
    h2 = (h2 * 16777619 + byte) % 4294967296;
  }
  const hex8 = (value: number): string => Math.floor(value).toString(16).padStart(8, "0");
  // Trim to 483 bytes on a code-point boundary, mirroring the Lua side.
  let prefix = "";
  let used = 0;
  for (const ch of destId) {
    const len = Buffer.byteLength(ch, "utf8");
    if (used + len > 483) break;
    prefix += ch;
    used += len;
  }
  return `${prefix}:${hex8(h1)}${hex8(h2)}`;
}

/** Keys for the optional dead-letter queue (empty strings disable it). */
function deadLetterKeys(prefix: string, queue: string | undefined): QueueKeys | undefined {
  return queue === undefined ? undefined : queueKeys(prefix, queue);
}

/**
 * Redis-backed competing-consumer broker. Every multi-step mutation runs
 * inside Lua, so any number of consumers can share a queue safely.
 */
export class BrokerService {
  private readonly scripts = new Map<string, ScriptCaller>();
  private readonly changeHandlers = new Set<BrokerChangeHandler>();
  private readonly deleteHandlers = new Set<BrokerDeleteHandler>();

  constructor(
    private readonly redis: Redis,
    private readonly options: BrokerOptions,
  ) {
    this.register("themqDeclare", DECLARE_SCRIPT, 2);
    this.register("themqDeleteQueue", DELETE_QUEUE_SCRIPT, 6);
    this.register("themqPublish", PUBLISH_SCRIPT, 9);
    this.register("themqConsume", CONSUME_SCRIPT, 10);
    this.register("themqAck", ACK_SCRIPT, 3);
    this.register("themqRequeue", REQUEUE_SCRIPT, 8);
    this.register("themqDeleteMessage", DELETE_MESSAGE_SCRIPT, 4);
    this.register("themqSetExecutionId", SET_EXECUTION_SCRIPT, 1);
    this.register("themqClearLeaseDeadline", CLEAR_LEASE_DEADLINE_SCRIPT, 2);
    this.register("themqSetTtl", SET_TTL_SCRIPT, 3);
    this.register("themqCancelConsumer", CANCEL_CONSUMER_SCRIPT, 8);
    this.register("themqRecoverOrphans", RECOVER_ORPHANS_SCRIPT, 8);
    this.register("themqSweep", SWEEP_SCRIPT, 7);
    this.register("themqStats", STATS_SCRIPT, 6);
  }

  private register(name: string, lua: string, numberOfKeys: number): void {
    this.redis.defineCommand(name, { lua, numberOfKeys });
    const caller: ScriptCaller = (...args) => {
      const fn = (this.redis as unknown as Record<string, ScriptCaller | undefined>)[name];
      if (!fn) throw ApiError.internal(`Script ${name} is not registered.`);
      // ioredis custom commands need `this` bound to the client.
      return fn.apply(this.redis, args);
    };
    this.scripts.set(name, caller);
  }

  private call(name: string, args: Array<string | number>): Promise<unknown> {
    const caller = this.scripts.get(name);
    if (!caller) throw ApiError.internal(`Script ${name} is not registered.`);
    return caller(...args);
  }

  /** Subscribe to availability changes. Returns an unsubscribe function. */
  onChange(handler: BrokerChangeHandler): () => void {
    this.changeHandlers.add(handler);
    return () => {
      this.changeHandlers.delete(handler);
    };
  }

  /** Subscribe to queue deletions. Returns an unsubscribe function. */
  onDeleteQueue(handler: BrokerDeleteHandler): () => void {
    this.deleteHandlers.add(handler);
    return () => {
      this.deleteHandlers.delete(handler);
    };
  }

  private notifyEach(handlers: Set<(queue: string) => void>, queue: string): void {
    for (const handler of handlers) {
      try {
        handler(queue);
      } catch {
        // ignore — listeners must never break broker mutations
      }
    }
  }

  private notifyChanged(queue: string): void {
    this.notifyEach(this.changeHandlers, queue);
  }

  private notifyDeleted(queue: string): void {
    this.notifyEach(this.deleteHandlers, queue);
  }

  /** Idempotent queue declaration. */
  async declareQueue(queue: string): Promise<{ queue: string; created: boolean }> {
    const keys = queueKeys(this.options.prefix, queue);
    try {
      const created = await this.call("themqDeclare", [
        keys.registry,
        keys.meta,
        queue,
        Date.now(),
      ]);
      return { queue, created: asNumber(created, "declare") === 1 };
    } catch (err) {
      throw classifyBackendError(err, "declare queue");
    }
  }

  /** Page a Redis set without ever loading it whole. */
  private async scanSet(key: string, limit: number): Promise<string[]> {
    const out: string[] = [];
    let cursor = "0";
    do {
      const [next, batch] = await this.redis.sscan(key, cursor, "COUNT", SCAN_COUNT);
      cursor = next;
      for (const value of batch) {
        out.push(value);
        if (out.length >= limit) return out;
      }
    } while (cursor !== "0");
    return out;
  }

  /** One SSCAN page of a set; the caller resumes with `nextCursor`. */
  private async scanSetPage(
    key: string,
    cursor: string,
    limit: number,
  ): Promise<{ values: string[]; nextCursor: string }> {
    const values: string[] = [];
    let next = cursor;
    do {
      const [batchCursor, batch] = await this.redis.sscan(key, next, "COUNT", SCAN_COUNT);
      next = batchCursor;
      values.push(...batch);
    } while (next !== "0" && values.length < limit);
    return { values, nextCursor: next };
  }

  /** All members of a set, paged (startup/recovery use only). */
  private async scanSetAll(key: string): Promise<string[]> {
    const out: string[] = [];
    let cursor = "0";
    do {
      const page = await this.scanSetPage(key, cursor, SCAN_COUNT);
      out.push(...page.values);
      cursor = page.nextCursor;
    } while (cursor !== "0");
    return out;
  }

  async listQueues(): Promise<{ queues: QueueSummary[]; truncated: boolean }> {
    // Bounded SCAN pipeline: monitoring must not grow with fleet size.
    try {
      const names = await this.scanSet(
        queueKeys(this.options.prefix, "").registry,
        MAX_LIST_QUEUES + 1,
      );
      const truncated = names.length > MAX_LIST_QUEUES;
      const sorted = [...names].sort();
      if (sorted.length === 0) return { queues: [], truncated: false };
      const shown = sorted.slice(0, MAX_LIST_QUEUES);
      const pipeline = this.redis.pipeline();
      for (const name of shown) {
        const keys = queueKeys(this.options.prefix, name);
        pipeline.llen(keys.ready);
        pipeline.zcard(keys.delayed);
        pipeline.zcard(keys.unacked);
        pipeline.hlen(keys.consumers);
      }
      const values = pipelineValues(await pipeline.exec(), "list queues");
      const summaries: QueueSummary[] = shown.map((name, index) => {
        const base = index * 4;
        const num = (offset: number): number => {
          const value = values[base + offset];
          if (typeof value !== "number") {
            throw ApiError.internal("Unexpected reply from list queues.");
          }
          return value;
        };
        return {
          queue: name,
          ready: num(0),
          delayed: num(1),
          unacked: num(2),
          consumers: num(3),
        };
      });
      return { queues: summaries, truncated };
    } catch (err) {
      throw classifyBackendError(err, "list queues");
    }
  }

  async getQueue(queue: string): Promise<QueueStats> {
    const keys = queueKeys(this.options.prefix, queue);
    let reply: unknown;
    try {
      reply = await this.call("themqStats", [
        keys.registry,
        keys.meta,
        keys.ready,
        keys.delayed,
        keys.unacked,
        keys.consumers,
        queue,
      ]);
    } catch (err) {
      throw classifyBackendError(err, "inspect queue");
    }
    const parts = asArray(reply, "stats");
    if (asString(parts[0], "stats") === "NOT_FOUND") {
      throw ApiError.notFound("queue", queue);
    }
    const ready = asNumber(parts[1], "stats");
    const delayed = asNumber(parts[2], "stats");
    const unacked = asNumber(parts[3], "stats");
    const consumerCount = asNumber(parts[4], "stats");
    const meta = flatToRecord(parts[5], "stats");
    const ids: string[] = [];
    const prefetches = new Map<string, number>();
    // Page the consumer hash instead of loading it whole.
    if (consumerCount > 0) {
      try {
        let cursor = "0";
        do {
          const [next, flat] = await this.redis.hscan(keys.consumers, cursor, "COUNT", SCAN_COUNT);
          cursor = next;
          for (let i = 0; i + 1 < flat.length && ids.length < MAX_LIST_CONSUMERS; i += 2) {
            const id = asString(flat[i], "stats");
            const prefetch = asNumber(flat[i + 1], "stats");
            ids.push(id);
            prefetches.set(id, prefetch);
          }
        } while (cursor !== "0" && ids.length < MAX_LIST_CONSUMERS);
      } catch (err) {
        throw classifyBackendError(err, "inspect queue");
      }
    }
    let consumers: ConsumerInfo[] = ids.map((id) => ({
      id,
      prefetch: prefetches.get(id) ?? this.options.defaultPrefetch,
      unacked: 0,
    }));
    try {
      if (ids.length > 0) {
        const pipeline = this.redis.pipeline();
        for (const id of ids) pipeline.scard(pendingKey(keys, id));
        const values = pipelineValues(await pipeline.exec(), "inspect queue");
        consumers = ids.map((id, index) => {
          const value = values[index];
          if (typeof value !== "number") {
            throw ApiError.internal("Unexpected reply from inspect queue.");
          }
          return {
            id,
            prefetch: prefetches.get(id) ?? this.options.defaultPrefetch,
            unacked: value,
          };
        });
      }
    } catch (err) {
      throw classifyBackendError(err, "inspect queue");
    }
    consumers.sort((a, b) => (a.id < b.id ? -1 : a.id > b.id ? 1 : 0));
    return {
      queue,
      ready,
      delayed,
      unacked,
      consumers,
      consumersTruncated: consumerCount > ids.length,
      published: numberField(meta, "published", "stats"),
      delivered: numberField(meta, "delivered", "stats"),
      acked: numberField(meta, "acked", "stats"),
      requeued: numberField(meta, "requeued", "stats"),
      deleted: numberField(meta, "deleted", "stats"),
      updated: numberField(meta, "updated", "stats"),
      deadLettered: numberField(meta, "deadLettered", "stats"),
      createdAt: numberField(meta, "createdAt", "stats"),
    };
  }

  /** Delete a queue and every message in it, atomically. */
  async deleteQueue(queue: string): Promise<void> {
    const keys = queueKeys(this.options.prefix, queue);
    const match = `${escapeGlob(keys.messagePrefix)}*`;
    const pendingMatch = `${escapeGlob(keys.pendingPrefix)}*`;
    let msgCursor = "0";
    let pendCursor = "0";
    let phase = 0;
    for (let attempt = 0; attempt < DELETE_MAX_ATTEMPTS; attempt += 1) {
      let reply: unknown;
      try {
        reply = await this.call("themqDeleteQueue", [
          keys.registry,
          keys.meta,
          keys.ready,
          keys.delayed,
          keys.unacked,
          keys.consumers,
          queue,
          match,
          pendingMatch,
          SCAN_COUNT,
          DELETE_MAX_ITERS,
          msgCursor,
          pendCursor,
          phase,
        ]);
      } catch (err) {
        throw classifyBackendError(err, "delete queue");
      }
      const parts = asArray(reply, "deleteQueue");
      const status = asString(parts[0], "deleteQueue");
      if (status === "NOT_FOUND") throw ApiError.notFound("queue", queue);
      if (status === "OK") {
        this.notifyDeleted(queue);
        return;
      }
      // PARTIAL carries SCAN cursors forward so huge keyspaces advance
      // instead of rescanning from bucket zero on every attempt.
      msgCursor = asString(parts[1] ?? "0", "deleteQueue");
      pendCursor = asString(parts[2] ?? "0", "deleteQueue");
      phase = asNumber(parts[3] ?? 0, "deleteQueue");
    }
    throw ApiError.internal("Failed to delete queue: too many messages.");
  }

  async publish(queue: string, data: Json, opts: PublishOptions): Promise<PublishedMessage> {
    const dataJson = encodePayload(data, this.options.maxMessageBytes);
    const keys = queueKeys(this.options.prefix, queue);
    const ttlMs = opts.ttlMs ?? 0;
    const now = Date.now();
    const availableAt = now + ttlMs;
    const id = opts.id;
    const dlq = deadLetterKeys(this.options.prefix, this.options.deadLetterQueue);
    let reply: unknown;
    try {
      reply = await this.call("themqPublish", [
        keys.registry,
        keys.meta,
        keys.ready,
        keys.delayed,
        messageKey(keys, id),
        keys.unacked,
        dlq?.registry ?? "",
        dlq?.meta ?? "",
        dlq?.ready ?? "",
        queue,
        id,
        dataJson,
        availableAt,
        now,
        opts.upsert === true ? 1 : 0,
        opts.ifProcessing ?? "error",
        this.options.maxQueueLength,
        keys.pendingPrefix,
        this.options.maxDeliveryAttempts,
        this.options.deadLetterQueue ?? "",
        dlq?.messagePrefix ?? "",
      ]);
    } catch (err) {
      throw classifyBackendError(err, "publish message");
    }
    const parts = asArray(reply, "publish");
    const status = asString(parts[0], "publish");
    if (status === "FULL") {
      throw ApiError.serviceUnavailable(
        `Queue '${queue}' is full (MAX_QUEUE_LENGTH=${String(this.options.maxQueueLength)}).`,
        undefined,
      );
    }
    if (status === "SKIPPED") {
      // Untouched by definition: no counters moved, no lease changed, so
      // no change notification either.
      const skippedState = asString(parts[1], "publish");
      if (!isMessageState(skippedState)) {
        throw ApiError.internal("Unexpected reply from publish.");
      }
      return {
        id,
        queue,
        state: skippedState,
        availableAt: asNumber(parts[2], "publish"),
        createdAt: asNumber(parts[3], "publish"),
        upserted: false,
        skipped: true,
        deliveryCount: asNumber(parts[4], "publish"),
      };
    }
    if (status === "DLQ") {
      // cancel_requeue at the delivery cap: the replacement payload
      // dead-lettered (ready in the DLQ, like a capped requeue) and the
      // holder is still reported so the caller can cancel its workflow.
      const applied = asString(parts[2] ?? "", "publish");
      if (applied !== "cancel_requeue") {
        throw ApiError.internal("Unexpected reply from publish.");
      }
      const holderExecutionId = asString(parts[4] ?? "", "publish");
      this.notifyChanged(queue);
      if (this.options.deadLetterQueue !== undefined) {
        this.notifyChanged(this.options.deadLetterQueue);
      }
      return {
        id,
        queue,
        // The DLQ copy is ready, mirroring the requeue operation's DLQ reply.
        state: "ready" as MessageState,
        availableAt: asNumber(parts[6] ?? now, "publish"),
        createdAt: asNumber(parts[5], "publish"),
        upserted: true,
        skipped: false,
        deliveryCount: asNumber(parts[1], "publish"),
        ifProcessingApplied: "cancel_requeue" as const,
        holderConsumerId: asString(parts[3] ?? "", "publish"),
        holderExecutionId: holderExecutionId === "" ? null : holderExecutionId,
        deadLettered: true,
        ...(this.options.deadLetterQueue !== undefined
          ? {
              deadLetterQueue: this.options.deadLetterQueue,
              deadLetteredId: deadLetterDestId(queue, id),
            }
          : {}),
      };
    }
    if (status === "CONFLICT") {
      throw new ApiError("CONFLICT", `Message '${id}' already exists.`, {
        resource: { type: "message", id, queue },
      });
    }
    if (status === "LEASED") {
      throw unackedConflict(queue, id);
    }
    const state = asString(parts[1], "publish");
    if (!isMessageState(state)) throw ApiError.internal("Unexpected reply from publish.");
    const upserted = asNumber(parts[2], "publish") === 1;
    const createdAt = asNumber(parts[3], "publish");
    const deliveryCount = asNumber(parts[4] ?? 0, "publish");
    const appliedRaw = parts[5] === undefined ? "" : asString(parts[5], "publish");
    const ifProcessingApplied =
      appliedRaw === "requeue" || appliedRaw === "cancel_requeue" ? appliedRaw : undefined;
    const holderConsumerId = parts[6] === undefined ? "" : asString(parts[6], "publish");
    const holderExecutionId = parts[7] === undefined ? "" : asString(parts[7], "publish");
    this.notifyChanged(queue);
    return {
      id,
      queue,
      state,
      availableAt,
      createdAt,
      upserted,
      skipped: false,
      deliveryCount,
      ...(ifProcessingApplied !== undefined
        ? {
            ifProcessingApplied,
            holderConsumerId,
            holderExecutionId: holderExecutionId === "" ? null : holderExecutionId,
          }
        : {}),
    };
  }

  async getMessage(queue: string, id: string): Promise<BrokerMessage> {
    const keys = queueKeys(this.options.prefix, queue);
    try {
      const record = await this.redis.hgetall(messageKey(keys, id));
      if (Object.keys(record).length === 0) {
        throw ApiError.notFound("message", id, queue);
      }
      return parseMessageHash(record, queue);
    } catch (err) {
      throw classifyBackendError(err, "inspect message");
    }
  }

  async consume(queue: string, opts: ConsumeOptions = {}): Promise<ConsumeResult> {
    const keys = queueKeys(this.options.prefix, queue);
    const consumerId = opts.consumerId ?? generateConsumerId();
    const countValue = opts.count ?? 1;
    const count = Math.min(
      Math.max(Number.isFinite(countValue) ? Math.trunc(countValue) : 1, 1),
      this.options.maxConsumeCount,
    );
    // Deadline-free holds skip the lease clamp entirely (-1); finite
    // leases clamp exactly as before.
    const noExpiry = opts.noExpiry === true;
    const visibilityMs = noExpiry
      ? -1
      : Math.min(
          Math.max(
            opts.visibilityTimeoutMs ?? this.options.defaultVisibilityTimeoutMs,
            LEASE_TIMEOUT_MIN_MS,
          ),
          LEASE_TIMEOUT_MAX_MS,
        );
    const prefetch =
      // Never let an invalid prefetch wedge the stored per-consumer cap
      // at zero (-1 keeps the stored value).
      opts.prefetch === undefined || !Number.isFinite(opts.prefetch) || opts.prefetch < 1
        ? -1
        : Math.min(Math.trunc(opts.prefetch), PREFETCH_MAX);
    // A consumer can never depend on its own queue (that would block
    // every delivery forever). Self-queue entries are rejected at the
    // API; the broker also filters them defensively.
    const seenDependencies = new Set<string>();
    const dependencies = (opts.waitForQueues ?? [])
      .filter((entry) => waitForQueuesEntryQueue(entry) !== queue)
      .filter((entry) => {
        const key = JSON.stringify(entry);
        if (seenDependencies.has(key)) return false;
        seenDependencies.add(key);
        return true;
      })
      .slice(0, WAIT_FOR_QUEUES_MAX);
    const dependencyKeysList = dependencies.map((entry) =>
      queueKeys(this.options.prefix, waitForQueuesEntryQueue(entry)),
    );
    const dependencyPrefixes = dependencyKeysList.map((depKeys) => depKeys.messagePrefix);
    // Flatten one dependency per 8 slots:
    // prefix, hasMatch, matchKey, matchValueJson, valueFrom, ready, delayed, unacked.
    const depArgs: string[] = [];
    for (let i = 0; i < dependencies.length; i += 1) {
      const entry = dependencies[i] as WaitForQueuesEntry;
      const match = typeof entry === "string" ? undefined : entry.match;
      const hasMatch = match !== undefined;
      const depKeys = dependencyKeysList[i];
      depArgs.push(dependencyPrefixes[i] ?? "");
      depArgs.push(hasMatch ? "1" : "0");
      depArgs.push(match?.key ?? "");
      // Literal `value` (any JSON) or '' when valueFrom is used. null -> "null".
      const hasValue = match !== undefined && match.value !== undefined;
      depArgs.push(hasMatch && hasValue ? JSON.stringify(match?.value ?? null) : "null");
      depArgs.push(match?.valueFrom ?? "");
      depArgs.push(depKeys?.ready ?? "");
      depArgs.push(depKeys?.delayed ?? "");
      depArgs.push(depKeys?.unacked ?? "");
    }
    const waitTimeoutMs = (() => {
      const raw = opts.waitForQueuesTimeoutMs ?? this.options.defaultWaitForQueuesTimeoutMs;
      if (!Number.isFinite(raw) || raw <= 0) return 0;
      return Math.min(
        Math.max(Math.trunc(raw), WAIT_FOR_QUEUES_TIMEOUT_MIN_MS),
        WAIT_FOR_QUEUES_TIMEOUT_MAX_MS,
      );
    })();
    const dlq = deadLetterKeys(this.options.prefix, this.options.deadLetterQueue);
    const now = Date.now();
    let reply: unknown;
    try {
      reply = await this.call("themqConsume", [
        keys.registry,
        keys.meta,
        keys.ready,
        keys.delayed,
        keys.unacked,
        keys.consumers,
        pendingKey(keys, consumerId),
        dlq?.registry ?? "",
        dlq?.meta ?? "",
        dlq?.ready ?? "",
        queue,
        consumerId,
        count,
        prefetch,
        visibilityMs,
        now,
        SCAN_COUNT,
        keys.messagePrefix,
        keys.pendingPrefix,
        this.options.defaultPrefetch,
        dependencyPrefixes.length,
        waitTimeoutMs,
        this.options.maxDeliveryAttempts,
        this.options.deadLetterQueue ?? "",
        dlq?.messagePrefix ?? "",
        ...depArgs,
      ]);
    } catch (err) {
      throw classifyBackendError(err, "consume messages");
    }
    const parts = asArray(reply, "consume");
    if (asString(parts[0], "consume") === "NOT_FOUND") {
      throw ApiError.notFound("queue", queue);
    }
    const delivered = asNumber(parts[1], "consume");
    const messages = [];
    for (let i = 0; i < delivered; i += 1) {
      const base = 3 + i * 4;
      const id = asString(parts[base], "consume");
      const data = decodePayload(asString(parts[base + 1], "consume"));
      const deliveries = asNumber(parts[base + 2], "consume");
      messages.push({
        id,
        queue,
        data,
        deliveryCount: deliveries,
        redelivered: deliveries > 1,
        dependencyTimedOut: asNumber(parts[base + 3], "consume") === 1,
        // Deadline-free holds report no deadline (0), exactly like the
        // stored hash the script wrote.
        visibleAt: noExpiry ? 0 : now + visibilityMs,
      });
    }
    const promoted = asNumber(parts[parts.length - 3], "consume");
    const reclaimed = asNumber(parts[parts.length - 2], "consume");
    const dead = asNumber(parts[parts.length - 1], "consume");
    if (promoted > 0 || reclaimed > 0 || dead > 0) {
      this.notifyChanged(queue);
      if (dead > 0 && this.options.deadLetterQueue !== undefined) {
        this.notifyChanged(this.options.deadLetterQueue);
      }
    }
    return { consumerId, messages };
  }

  async ack(
    queue: string,
    id: string,
    opts: AckOptions = {},
  ): Promise<{ deliveries: number; holder: string | null }> {
    const keys = queueKeys(this.options.prefix, queue);
    let reply: unknown;
    try {
      reply = await this.call("themqAck", [
        keys.meta,
        keys.unacked,
        messageKey(keys, id),
        id,
        keys.pendingPrefix,
        opts.consumerId ?? "",
        opts.deliveryCount ?? 0,
      ]);
    } catch (err) {
      throw classifyBackendError(err, "acknowledge message");
    }
    const parts = settleReply(reply, "ack", queue, id, "ack");
    const deliveries = asNumber(parts[1], "ack");
    const holder = asString(parts[2] ?? "", "ack");
    // The message left the queue: wake waiting consumers and any
    // consumers gated on this queue for the same id.
    this.notifyChanged(queue);
    return { deliveries, holder: holder === "" ? null : holder };
  }

  async requeue(queue: string, id: string, opts: RequeueOptions = {}): Promise<RequeuedMessage> {
    const keys = queueKeys(this.options.prefix, queue);
    const now = Date.now();
    const dataJson =
      opts.data === undefined ? "" : encodePayload(opts.data, this.options.maxMessageBytes);
    const availableAt = now + (opts.ttlMs ?? 0);
    const dlq = deadLetterKeys(this.options.prefix, this.options.deadLetterQueue);
    let reply: unknown;
    try {
      reply = await this.call("themqRequeue", [
        keys.meta,
        keys.ready,
        keys.delayed,
        keys.unacked,
        messageKey(keys, id),
        dlq?.registry ?? "",
        dlq?.meta ?? "",
        dlq?.ready ?? "",
        id,
        now,
        keys.pendingPrefix,
        dataJson,
        availableAt,
        queue,
        this.options.maxDeliveryAttempts,
        this.options.deadLetterQueue ?? "",
        dlq?.messagePrefix ?? "",
        opts.consumerId ?? "",
        opts.deliveryCount ?? 0,
        opts.ttlMs !== undefined ? 1 : 0,
      ]);
    } catch (err) {
      throw classifyBackendError(err, "requeue message");
    }
    const settled = this.settledRequeue(reply, queue, id);
    this.notifyChanged(queue);
    if (settled.deadLettered && this.options.deadLetterQueue !== undefined) {
      this.notifyChanged(this.options.deadLetterQueue);
    }
    return settled;
  }

  private settledRequeue(reply: unknown, queue: string, id: string): RequeuedMessage {
    const parts = asArray(reply, "requeue");
    if (asString(parts[0], "requeue") === "DLQ") {
      return {
        id,
        queue,
        requeued: false,
        deadLettered: true,
        // The copy is ready in the dead-letter queue.
        state: "ready",
        availableAt: Date.now(),
        deliveries: asNumber(parts[1], "requeue"),
        holder: asString(parts[2] ?? "", "requeue") || null,
        ...(this.options.deadLetterQueue !== undefined
          ? {
              deadLetterQueue: this.options.deadLetterQueue,
              deadLetteredId: deadLetterDestId(queue, id),
            }
          : {}),
      };
    }
    const settled = settleReply(reply, "requeue", queue, id, "requeue");
    const state = asString(settled[2], "requeue");
    if (!isMessageState(state) || (state !== "ready" && state !== "delayed")) {
      throw ApiError.internal("Unexpected reply from requeue.");
    }
    return {
      id,
      queue,
      requeued: true,
      deadLettered: false,
      state,
      availableAt: asNumber(settled[3], "requeue"),
      deliveries: asNumber(settled[1], "requeue"),
      holder: asString(settled[4] ?? "", "requeue") || null,
    };
  }

  /** Record the n8n execution id processing a held message. */
  async setExecutionId(
    queue: string,
    id: string,
    executionId: string,
    consumerId = "",
  ): Promise<void> {
    const keys = queueKeys(this.options.prefix, queue);
    let reply: unknown;
    try {
      reply = await this.call("themqSetExecutionId", [
        messageKey(keys, id),
        executionId,
        consumerId,
      ]);
    } catch (err) {
      throw classifyBackendError(err, "record execution id");
    }
    const parts = asArray(reply, "setExecutionId");
    if (asString(parts[0], "setExecutionId") === "NOT_FOUND") {
      throw ApiError.notFound("message", id, queue);
    }
    if (asString(parts[0], "setExecutionId") !== "OK") {
      throw new ApiError("CONFLICT", `Message '${id}' is not unacked.`, {
        resource: { type: "message", id, queue },
      });
    }
  }

  async deleteMessage(queue: string, id: string): Promise<{ state: MessageState }> {
    const keys = queueKeys(this.options.prefix, queue);
    let reply: unknown;
    try {
      reply = await this.call("themqDeleteMessage", [
        keys.meta,
        keys.ready,
        keys.delayed,
        messageKey(keys, id),
        id,
      ]);
    } catch (err) {
      throw classifyBackendError(err, "delete message");
    }
    const parts = waitingReply(reply, "deleteMessage", queue, id);
    const state = asString(parts[1], "deleteMessage");
    if (!isMessageState(state)) throw ApiError.internal("Unexpected reply from deleteMessage.");
    // A deleted copy releases consumers gated on this queue.
    this.notifyChanged(queue);
    return { state };
  }

  async setMessageTtl(
    queue: string,
    id: string,
    ttlMs: number,
  ): Promise<{ state: MessageState; availableAt: number }> {
    const keys = queueKeys(this.options.prefix, queue);
    const now = Date.now();
    const availableAt = now + ttlMs;
    let reply: unknown;
    try {
      reply = await this.call("themqSetTtl", [
        keys.ready,
        keys.delayed,
        messageKey(keys, id),
        id,
        availableAt,
        now,
      ]);
    } catch (err) {
      throw classifyBackendError(err, "change message TTL");
    }
    const parts = waitingReply(reply, "setTtl", queue, id);
    const state = asString(parts[1], "setTtl");
    if (!isMessageState(state)) throw ApiError.internal("Unexpected reply from setTtl.");
    this.notifyChanged(queue);
    return { state, availableAt };
  }

  async cancelConsumer(queue: string, consumerId: string): Promise<{ requeued: number }> {
    const keys = queueKeys(this.options.prefix, queue);
    const now = Date.now();
    let cursor = "0";
    let requeued = 0;
    let dead = 0;
    const dlq = deadLetterKeys(this.options.prefix, this.options.deadLetterQueue);
    // Page the pending set instead of loading it whole.
    for (let page = 0; page < CANCEL_MAX_PAGES; page += 1) {
      let reply: unknown;
      try {
        reply = await this.call("themqCancelConsumer", [
          keys.meta,
          keys.ready,
          keys.unacked,
          keys.consumers,
          pendingKey(keys, consumerId),
          dlq?.registry ?? "",
          dlq?.meta ?? "",
          dlq?.ready ?? "",
          consumerId,
          now,
          keys.messagePrefix,
          cursor,
          SCAN_COUNT,
          this.options.maxDeliveryAttempts,
          this.options.deadLetterQueue ?? "",
          dlq?.messagePrefix ?? "",
          queue,
        ]);
      } catch (err) {
        throw classifyBackendError(err, "cancel consumer");
      }
      const parts = asArray(reply, "cancelConsumer");
      requeued += asNumber(parts[1], "cancelConsumer");
      cursor = asString(parts[2], "cancelConsumer");
      dead += asNumber(parts[3] ?? 0, "cancelConsumer");
      if (cursor === "0") break;
    }
    // Past the page bound, leftovers stay leased: finite-lease ones
    // still redeliver on visibility timeout, deadline-free ones are
    // recovered on restart or the next cancel — never silently dropped.
    if (requeued + dead > 0) this.notifyChanged(queue);
    if (dead > 0 && this.options.deadLetterQueue !== undefined) {
      this.notifyChanged(this.options.deadLetterQueue);
    }
    return { requeued };
  }

  /**
   * Boot recovery: requeue every leased message of a queue and drop its
   * stale consumer state. Only safe when no consumer can be live (server
   * start) — afterwards the queue is as if every holder disconnected at
   * once, RabbitMQ-restart style.
   */
  async requeueOrphanedLeases(queue: string): Promise<{ requeued: number }> {
    const keys = queueKeys(this.options.prefix, queue);
    const now = Date.now();
    let cursor = "0";
    let requeued = 0;
    let dead = 0;
    const dlq = deadLetterKeys(this.options.prefix, this.options.deadLetterQueue);
    for (let page = 0; page < RECOVER_MAX_PAGES; page += 1) {
      let reply: unknown;
      try {
        reply = await this.call("themqRecoverOrphans", [
          keys.registry,
          keys.meta,
          keys.ready,
          keys.unacked,
          keys.consumers,
          dlq?.registry ?? "",
          dlq?.meta ?? "",
          dlq?.ready ?? "",
          queue,
          now,
          keys.messagePrefix,
          keys.pendingPrefix,
          cursor,
          SCAN_COUNT,
          this.options.maxDeliveryAttempts,
          this.options.deadLetterQueue ?? "",
          dlq?.messagePrefix ?? "",
        ]);
      } catch (err) {
        throw classifyBackendError(err, "recover orphaned leases");
      }
      const parts = asArray(reply, "recoverOrphans");
      if (asString(parts[0], "recoverOrphans") === "NOT_FOUND") {
        throw ApiError.notFound("queue", queue);
      }
      requeued += asNumber(parts[1], "recoverOrphans");
      cursor = asString(parts[2], "recoverOrphans");
      dead += asNumber(parts[3] ?? 0, "recoverOrphans");
      if (cursor === "0") break;
    }
    if (requeued + dead > 0) this.notifyChanged(queue);
    if (dead > 0 && this.options.deadLetterQueue !== undefined) {
      this.notifyChanged(this.options.deadLetterQueue);
    }
    return { requeued };
  }

  /** Promote due + reclaim expired leases for one queue. */
  async sweep(
    queue: string,
  ): Promise<{ promoted: number; reclaimed: number; deadLettered: number }> {
    const keys = queueKeys(this.options.prefix, queue);
    const dlq = deadLetterKeys(this.options.prefix, this.options.deadLetterQueue);
    try {
      const reply = await this.call("themqSweep", [
        keys.meta,
        keys.ready,
        keys.delayed,
        keys.unacked,
        dlq?.registry ?? "",
        dlq?.meta ?? "",
        dlq?.ready ?? "",
        Date.now(),
        SCAN_COUNT,
        keys.pendingPrefix,
        keys.messagePrefix,
        this.options.maxDeliveryAttempts,
        this.options.deadLetterQueue ?? "",
        dlq?.messagePrefix ?? "",
        queue,
      ]);
      const parts = asArray(reply, "sweep");
      const promoted = asNumber(parts[1], "sweep");
      const reclaimed = asNumber(parts[2], "sweep");
      const deadLettered = asNumber(parts[3], "sweep");
      if (promoted + reclaimed + deadLettered > 0) this.notifyChanged(queue);
      if (deadLettered > 0 && this.options.deadLetterQueue !== undefined) {
        this.notifyChanged(this.options.deadLetterQueue);
      }
      return { promoted, reclaimed, deadLettered };
    } catch (err) {
      throw classifyBackendError(err, "sweep queue");
    }
  }

  async knownQueues(): Promise<string[]> {
    try {
      return await this.scanSetAll(queueKeys(this.options.prefix, "").registry);
    } catch (err) {
      throw classifyBackendError(err, "list queues");
    }
  }

  /** One page of declared queues for rotating background sweeps. */
  async knownQueuesPage(
    cursor: string,
    limit = SCAN_COUNT,
  ): Promise<{ queues: string[]; nextCursor: string }> {
    try {
      const page = await this.scanSetPage(
        queueKeys(this.options.prefix, "").registry,
        cursor,
        limit,
      );
      return { queues: page.values, nextCursor: page.nextCursor };
    } catch (err) {
      throw classifyBackendError(err, "list queues");
    }
  }

  /** Convert a finite lease to a deadline-free hold for its incarnation. */
  async clearLeaseDeadline(
    queue: string,
    id: string,
    consumerId: string,
    deliveryCount: number,
  ): Promise<boolean> {
    const keys = queueKeys(this.options.prefix, queue);
    let reply: unknown;
    try {
      reply = await this.call("themqClearLeaseDeadline", [
        keys.unacked,
        messageKey(keys, id),
        id,
        consumerId,
        deliveryCount,
      ]);
    } catch (err) {
      throw classifyBackendError(err, "clear lease deadline");
    }
    const parts = asArray(reply, "clearLeaseDeadline");
    return asString(parts[0], "clearLeaseDeadline") === "OK";
  }

  /**
   * Messages already leased to a consumer (reconnect resend), bounded by
   * `limit` hash reads. Expired finite leases are excluded: the consume
   * path reclaims and redelivers them once instead of duplicating here.
   * Individually corrupt records are skipped, not fatal to the batch.
   */
  async listPendingMessages(
    queue: string,
    consumerId: string,
    limit = 1000,
  ): Promise<{ messages: ConsumedMessage[]; totalPending: number }> {
    const keys = queueKeys(this.options.prefix, queue);
    try {
      const ids = await this.scanSetAll(pendingKey(keys, consumerId));
      const uniqueIds = [...new Set(ids)].sort();
      if (uniqueIds.length === 0) return { messages: [], totalPending: 0 };
      const now = Date.now();
      const pipeline = this.redis.pipeline();
      for (const id of uniqueIds) pipeline.hgetall(messageKey(keys, id));
      const records = pipelineValues(await pipeline.exec(), "list pending messages");
      const all: ConsumedMessage[] = [];
      for (const value of records) {
        const record = value as Record<string, string>;
        if (Object.keys(record).length === 0) continue;
        let parsed: BrokerMessage;
        try {
          parsed = parseMessageHash(record, queue);
        } catch {
          continue;
        }
        if (parsed.state !== "unacked" || parsed.consumerId !== consumerId) continue;
        if (parsed.visibleAt > 0 && parsed.visibleAt <= now) continue;
        all.push({
          id: parsed.id,
          queue,
          data: parsed.data,
          deliveryCount: parsed.deliveryCount,
          redelivered: parsed.deliveryCount > 1,
          dependencyTimedOut: false,
          visibleAt: parsed.visibleAt,
        });
      }
      all.sort((a, b) => (a.id < b.id ? -1 : a.id > b.id ? 1 : 0));
      return {
        messages: all.slice(0, Math.max(0, limit)),
        totalPending: all.length,
      };
    } catch (err) {
      throw classifyBackendError(err, "list pending messages");
    }
  }
}
