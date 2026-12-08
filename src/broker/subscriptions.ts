import { generateConsumerId } from "./ids.js";
import { ApiError } from "../api/errors.js";
import type { BrokerService } from "./broker.js";
import type { ConsumedMessage } from "./types.js";
import { waitForQueuesEntryQueue, type WaitForQueuesEntry } from "./types.js";
import type { Logger } from "../infrastructure/logging/logger.js";

/** A message pushed to a persistent consumer, with routing metadata. */
export interface OutgoingMessage extends ConsumedMessage {
  queue: string;
  consumerId: string;
}

export interface SubscriberOptions {
  queue: string;
  /** Omitted consumerId is generated, exactly like the HTTP consume path. */
  consumerId?: string | undefined;
  /** Max messages leased to this consumer at once (server-enforced). */
  prefetch: number;
  /**
   * Dependencies checked inside the atomic consume script. Plain names
   * hold while `Q` has the same id; `{queue,match?}` matches `Q.data`.
   */
  waitForQueues?: WaitForQueuesEntry[] | undefined;
  /** Release a gated message after this many ms (0 = wait forever). */
  waitForQueuesTimeoutMs?: number | undefined;
  /** Called once per delivered message; throwing marks the subscriber broken. */
  send: (message: OutgoingMessage) => void;
  /** Whether this consumer can stop the workflow processing a message. */
  cancelExecution?: boolean | undefined;
  /** Ask the consumer to cancel the workflow holding `messageId`. */
  notifyCancel?:
    ((messageId: string, deliveryCount: number, exceptExecutionId?: string) => void) | undefined;
  /** Close the transport holding this registration. */
  close?: (() => void) | undefined;
}

export interface SubscriberHandle {
  queue: string;
  consumerId: string;
  /**
   * Registration token. Two connections may share a consumerId
   * (reconnect); only the current token may unregister or top up, so a
   * stale socket can never drop its replacement.
   */
  token: number;
}

type RemoveResult = "removed" | "absent" | "replaced";

interface Subscriber extends SubscriberHandle {
  prefetch: number;
  waitForQueues: WaitForQueuesEntry[];
  waitForQueuesTimeoutMs?: number | undefined;
  send: (message: OutgoingMessage) => void;
  cancelExecution: boolean;
  notifyCancel?:
    ((messageId: string, deliveryCount: number, exceptExecutionId?: string) => void) | undefined;
  close?: (() => void) | undefined;
}

let nextToken = 1;

/**
 * Push delivery for persistent consumers. Flow control stays server-side:
 * every fill is one atomic `consume` capped by per-consumer prefetch, so
 * concurrent fills race safely inside Lua with no local lease state.
 */
export class SubscriptionManager {
  private readonly subscribers = new Map<string, Map<string, Subscriber>>();
  /** Dependency queue -> subscribers gated on it (for targeted wake-ups). */
  private readonly dependents = new Map<string, Set<Subscriber>>();
  /** Cancellation already completed for removed registration tokens. */
  private readonly cancelledTokens = new Set<number>();
  private unsubscribeChange: (() => void) | undefined;
  private unsubscribeDelete: (() => void) | undefined;

  constructor(
    private readonly broker: BrokerService,
    private readonly logger?: Logger,
  ) {}

  /** Start reacting to broker availability changes. */
  attach(): void {
    if (this.unsubscribeChange) return;
    this.unsubscribeChange = this.broker.onChange((queue) => {
      void this.fillQueue(queue).catch((err: unknown) => {
        this.logger?.warn({ err, queue, event: "fill-failed" }, "Subscription fill failed");
      });
      // A message in this queue may have been the gate for consumers
      // listening on other queues; try them too.
      void this.fillDependents(queue);
    });
    this.unsubscribeDelete = this.broker.onDeleteQueue((queue) => {
      // A deleted queue can no longer hold a dependency message.
      void this.fillDependents(queue);
    });
  }

  detach(): void {
    this.unsubscribeChange?.();
    this.unsubscribeChange = undefined;
    this.unsubscribeDelete?.();
    this.unsubscribeDelete = undefined;
  }

  /**
   * Register a consumer and immediately deliver what is available.
   * Re-registering an id replaces the sender (reconnect); the old socket
   * stops receiving and cannot remove the replacement (token check).
   */
  async add(options: SubscriberOptions): Promise<SubscriberHandle> {
    const consumerId =
      options.consumerId !== undefined && options.consumerId !== ""
        ? options.consumerId
        : generateConsumerId();
    const subscriber: Subscriber = {
      queue: options.queue,
      consumerId,
      token: nextToken++,
      prefetch: options.prefetch,
      waitForQueues: options.waitForQueues ?? [],
      waitForQueuesTimeoutMs: options.waitForQueuesTimeoutMs,
      send: options.send,
      cancelExecution: options.cancelExecution === true,
      ...(options.notifyCancel !== undefined ? { notifyCancel: options.notifyCancel } : {}),
      ...(options.close !== undefined ? { close: options.close } : {}),
    };
    let byConsumer = this.subscribers.get(options.queue);
    if (!byConsumer) {
      byConsumer = new Map();
      this.subscribers.set(options.queue, byConsumer);
    }
    const previous = byConsumer.get(consumerId);
    if (previous !== undefined) this.unindexDependencies(previous);
    byConsumer.set(consumerId, subscriber);
    // Index before the first fill: a dependency that clears while the
    // initial consume is in flight must still wake this subscriber.
    this.indexDependencies(subscriber);
    this.warnOnDependencyCycle(subscriber);
    try {
      await this.fillSubscriber(subscriber);
    } catch (err) {
      // Only a stale failed fill may clean up; never erase a live
      // replacement registered with the same consumer id.
      const replacement = byConsumer.get(consumerId);
      const hasReplacement = replacement !== undefined && replacement.token !== subscriber.token;
      if (!hasReplacement) {
        if (replacement?.token === subscriber.token) this.remove(subscriber);
        // `fillSubscriber` may already have unregistered on send failure.
        // Best-effort cancellation covers phantom leases; a live replacement
        // remains untouched.
        await this.broker.cancelConsumer(options.queue, consumerId).catch((cancelErr: unknown) => {
          this.logger?.warn(
            { err: cancelErr, queue: options.queue, consumer: consumerId, event: "cancel-failed" },
            "Cancel on failed subscription fill failed",
          );
        });
      }
      throw err;
    }
    return { queue: options.queue, consumerId, token: subscriber.token };
  }

  /** Unregister without touching leases (the route cancels the consumer). */
  remove(handle: SubscriberHandle): RemoveResult {
    const byConsumer = this.subscribers.get(handle.queue);
    const current = byConsumer?.get(handle.consumerId);
    // Identity check: a stale socket from a replaced connection shares the
    // consumerId but holds an old token, so it can never drop the live one.
    if (byConsumer === undefined || current === undefined) return "absent";
    if (current.token !== handle.token) return "replaced";
    this.unindexDependencies(current);
    byConsumer.delete(handle.consumerId);
    if (byConsumer.size === 0) this.subscribers.delete(handle.queue);
    return "removed";
  }

  /** Unregister one consumer, cancel its leases, and optionally close its transport. */
  async cancelConsumer(
    queue: string,
    consumerId: string,
    closeTransport = true,
    expectedToken?: number,
  ): Promise<{ requeued: number }> {
    const current = this.subscribers.get(queue)?.get(consumerId);
    // A stale socket must not cancel work leased to a reconnected consumer.
    if (expectedToken !== undefined && current?.token !== expectedToken) return { requeued: 0 };
    if (current !== undefined) {
      this.remove({
        queue,
        consumerId,
        token: current.token,
      });
    }
    const result = await this.broker.cancelConsumer(queue, consumerId);
    if (current !== undefined) this.cancelledTokens.add(current.token);
    if (closeTransport) {
      try {
        current?.close?.();
      } catch {
        // Closing an already-closed transport is harmless.
      }
    }
    return result;
  }

  /** Whether `handle` belonged to an already-completed cancellation. */
  takeCancelled(handle: SubscriberHandle): boolean {
    if (!this.cancelledTokens.has(handle.token)) return false;
    this.cancelledTokens.delete(handle.token);
    return true;
  }

  /** Deliver newly available messages to one consumer (ack top-up). */
  async fillConsumer(handle: SubscriberHandle): Promise<void> {
    const subscriber = this.subscribers.get(handle.queue)?.get(handle.consumerId);
    if (!subscriber || subscriber.token !== handle.token) return;
    await this.fillSubscriber(subscriber);
  }

  /**
   * Report whether a connected consumer can cancel its workflow. The
   * capability is declared in the hello frame; an absent/unknown
   * consumer is simply not cancellable.
   */
  describeHolder(
    queue: string,
    consumerId: string | null,
    executionId?: string | null,
  ): { connected: boolean; cancelExecution: boolean; executionId: string | null } {
    if (consumerId === null) {
      return { connected: false, cancelExecution: false, executionId: null };
    }
    const subscriber = this.subscribers.get(queue)?.get(consumerId);
    if (subscriber === undefined) {
      return { connected: false, cancelExecution: false, executionId: executionId ?? null };
    }
    return {
      connected: true,
      cancelExecution: subscriber.cancelExecution,
      executionId: executionId ?? null,
    };
  }

  /**
   * Ask one connected consumer to cancel the workflow holding a message.
   * Returns false when the consumer is gone or cannot handle control
   * frames. The request is best-effort: a cancelled execution reports
   * back through the n8n API, not this socket.
   */
  notifyCancel(
    queue: string,
    consumerId: string | null,
    messageId: string,
    deliveryCount: number,
    exceptExecutionId?: string,
  ): boolean {
    if (consumerId === null) return false;
    const subscriber = this.subscribers.get(queue)?.get(consumerId);
    if (
      subscriber === undefined ||
      subscriber.cancelExecution !== true ||
      subscriber.notifyCancel === undefined
    ) {
      return false;
    }
    try {
      subscriber.notifyCancel(messageId, deliveryCount, exceptExecutionId);
      return true;
    } catch (err) {
      this.logger?.warn(
        { err, queue, consumer: consumerId, message: messageId, event: "cancel-notify-failed" },
        "Could not notify the message holder to cancel its workflow",
      );
      return false;
    }
  }

  /** Cancel every consumer (requeues their pending messages) and reset. */
  async shutdown(): Promise<void> {
    this.detach();
    const handles: SubscriberHandle[] = [];
    for (const byConsumer of this.subscribers.values()) {
      for (const subscriber of byConsumer.values()) {
        handles.push({
          queue: subscriber.queue,
          consumerId: subscriber.consumerId,
          token: subscriber.token,
        });
      }
    }
    this.subscribers.clear();
    this.dependents.clear();
    for (const handle of handles) {
      try {
        await this.broker.cancelConsumer(handle.queue, handle.consumerId);
      } catch {
        // best effort during shutdown
      }
    }
  }

  private async fillQueue(queue: string): Promise<void> {
    const byConsumer = this.subscribers.get(queue);
    if (!byConsumer) return;
    for (const subscriber of byConsumer.values()) {
      try {
        await this.fillSubscriber(subscriber);
      } catch (err) {
        this.logger?.warn(
          { err, queue, consumer: subscriber.consumerId, event: "fill-failed" },
          "Subscription fill failed",
        );
      }
    }
  }

  private async fillDependents(queue: string): Promise<void> {
    const waiting = this.dependents.get(queue);
    if (waiting === undefined) return;
    // Snapshot: a fill may remove or re-register subscribers.
    for (const subscriber of [...waiting]) {
      try {
        await this.fillSubscriber(subscriber);
      } catch (err) {
        this.logger?.warn(
          {
            err,
            queue: subscriber.queue,
            consumer: subscriber.consumerId,
            dependency: queue,
            event: "fill-failed",
          },
          "Dependency fill failed",
        );
      }
    }
  }

  private indexDependencies(subscriber: Subscriber): void {
    for (const entry of subscriber.waitForQueues) {
      const queue = waitForQueuesEntryQueue(entry);
      let waiting = this.dependents.get(queue);
      if (waiting === undefined) {
        waiting = new Set();
        this.dependents.set(queue, waiting);
      }
      waiting.add(subscriber);
    }
  }

  private unindexDependencies(subscriber: Subscriber): void {
    for (const entry of subscriber.waitForQueues) {
      const queue = waitForQueuesEntryQueue(entry);
      const waiting = this.dependents.get(queue);
      if (waiting === undefined) continue;
      waiting.delete(subscriber);
      if (waiting.size === 0) this.dependents.delete(queue);
    }
  }

  /**
   * Warn (never reject) when a new subscriber closes a dependency cycle.
   * A cycle cannot make progress on its own; the optional per-consumer
   * timeout is the escape hatch, so activation stays usable.
   */
  private warnOnDependencyCycle(subscriber: Subscriber): void {
    if (subscriber.waitForQueues.length === 0) return;
    const edges = new Map<string, Set<string>>();
    for (const byConsumer of this.subscribers.values()) {
      for (const current of byConsumer.values()) {
        let deps = edges.get(current.queue);
        if (deps === undefined) {
          deps = new Set();
          edges.set(current.queue, deps);
        }
        for (const dep of current.waitForQueues) deps.add(waitForQueuesEntryQueue(dep));
      }
    }
    const seen = new Set<string>();
    const stack = subscriber.waitForQueues.map(waitForQueuesEntryQueue);
    let cycle = false;
    while (stack.length > 0 && !cycle) {
      const queue = stack.pop() as string;
      if (queue === subscriber.queue) {
        cycle = true;
        break;
      }
      if (seen.has(queue)) continue;
      seen.add(queue);
      for (const next of edges.get(queue) ?? []) stack.push(next);
    }
    if (cycle) {
      this.logger?.warn(
        {
          event: "dependency-cycle",
          queue: subscriber.queue,
          consumer: subscriber.consumerId,
          waitForQueues: subscriber.waitForQueues.map(waitForQueuesEntryQueue),
        },
        "Dependency cycle detected; gated messages will wait forever unless a timeout is configured",
      );
    }
  }

  private async fillSubscriber(subscriber: Subscriber): Promise<void> {
    // One atomic consume per pass, capped by prefetch. Loop while a full
    // batch arrives: the HTTP count cap may sit below the prefetch.
    let deliveredTotal = 0;
    for (;;) {
      let result: { messages: ConsumedMessage[] };
      try {
        // Persistent deliveries never expire: held until acked,
        // requeued, or disconnected (RabbitMQ manual-ack semantics).
        const count = Math.max(1, subscriber.prefetch - deliveredTotal);
        result = await this.broker.consume(subscriber.queue, {
          consumerId: subscriber.consumerId,
          count,
          prefetch: subscriber.prefetch,
          noExpiry: true,
          ...(subscriber.waitForQueues.length > 0
            ? { waitForQueues: subscriber.waitForQueues }
            : {}),
          ...(subscriber.waitForQueuesTimeoutMs !== undefined
            ? { waitForQueuesTimeoutMs: subscriber.waitForQueuesTimeoutMs }
            : {}),
        });
      } catch (err) {
        if (err instanceof ApiError && err.code === "NOT_FOUND") {
          // Queue vanished mid-subscription; the route closes the socket.
          this.remove(subscriber);
        }
        throw err;
      }
      if (result.messages.length === 0) return;
      for (const message of result.messages) {
        try {
          subscriber.send({
            ...message,
            queue: subscriber.queue,
            consumerId: subscriber.consumerId,
          });
        } catch (err) {
          // Broken socket: its close handler cancels the consumer, so
          // leases requeue on disconnect.
          this.logger?.warn(
            { err, queue: subscriber.queue, consumer: subscriber.consumerId },
            "Subscriber send failed; dropping subscription",
          );
          this.remove(subscriber);
          throw err;
        }
      }
      deliveredTotal += result.messages.length;
      if (deliveredTotal >= subscriber.prefetch) return;
    }
  }
}
