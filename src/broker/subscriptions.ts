import { generateConsumerId } from "./ids.js";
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
  send: (message: OutgoingMessage) => void | Promise<void>;
  /** Route-internal: register only; the caller fills after sending ready. */
  deferInitialFill?: boolean | undefined;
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
  send: (message: OutgoingMessage) => void | Promise<void>;
  cancelExecution: boolean;
  notifyCancel?:
    ((messageId: string, deliveryCount: number, exceptExecutionId?: string) => void) | undefined;
  close?: (() => void) | undefined;
  /** Inherited pending incarnations (`id:deliveryCount`) already framed. */
  sentPending?: Set<string> | undefined;
  /** Every inherited pending lease has been framed to this registration. */
  pendingResendComplete?: boolean | undefined;
}

let nextToken = 1;

/** How often gated subscribers with a timeout are re-attempted. */
const GATE_REFILL_INTERVAL_MS = 1000;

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
  /** Serializes fills per queue+consumer so incarnations cannot race. */
  private readonly fillChains = new Map<string, Promise<void>>();
  private unsubscribeChange: (() => void) | undefined;
  private unsubscribeDelete: (() => void) | undefined;
  private gatedTimer: ReturnType<typeof setInterval> | undefined;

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
    // Dependency timeouts are only evaluated during a consume attempt;
    // periodically re-attempt gated heads so they can release on time
    // even when no dependency traffic arrives.
    this.gatedTimer = setInterval(() => {
      void this.refillGated().catch((err: unknown) => {
        this.logger?.warn({ err, event: "gated-refill-failed" }, "Gated refill failed");
      });
    }, GATE_REFILL_INTERVAL_MS);
    this.gatedTimer.unref?.();
  }

  detach(): void {
    this.unsubscribeChange?.();
    this.unsubscribeChange = undefined;
    this.unsubscribeDelete?.();
    this.unsubscribeDelete = undefined;
    if (this.gatedTimer) {
      clearInterval(this.gatedTimer);
      this.gatedTimer = undefined;
    }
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
      if (options.deferInitialFill !== true) await this.fillSubscriber(subscriber);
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
    try {
      const result = await this.broker.cancelConsumer(queue, consumerId);
      if (current !== undefined) this.cancelledTokens.add(current.token);
      return result;
    } finally {
      if (closeTransport) {
        try {
          current?.close?.();
        } catch {
          // Closing an already-closed transport is harmless.
        }
      }
    }
  }

  /** Whether `handle` belonged to an already-completed cancellation. */
  takeCancelled(handle: SubscriberHandle): boolean {
    if (!this.cancelledTokens.has(handle.token)) return false;
    this.cancelledTokens.delete(handle.token);
    return true;
  }

  /** Deliver newly available messages to one consumer (ack top-up). */
  async fillConsumer(handle: SubscriberHandle, fatal = true): Promise<void> {
    const subscriber = this.subscribers.get(handle.queue)?.get(handle.consumerId);
    if (!subscriber || subscriber.token !== handle.token) return;
    try {
      await this.fillSubscriber(subscriber);
    } catch (err) {
      if (fatal) await this.failSubscriber(subscriber);
      throw err;
    }
  }

  private isCurrent(subscriber: Subscriber): boolean {
    return this.subscribers.get(subscriber.queue)?.get(subscriber.consumerId) === subscriber;
  }

  /**
   * A fill failed after the broker may have leased messages. The delivery
   * state is uncertain, so cancel this registration's leases and close its
   * transport instead of leaving phantom leases on a live subscriber.
   */
  private async failSubscriber(subscriber: Subscriber): Promise<void> {
    if (!this.isCurrent(subscriber)) return;
    try {
      await this.cancelConsumer(subscriber.queue, subscriber.consumerId, true, subscriber.token);
    } catch (err) {
      this.logger?.warn(
        { err, queue: subscriber.queue, consumer: subscriber.consumerId, event: "fill-failed" },
        "Subscription fill cleanup failed",
      );
    }
  }

  private async refillGated(): Promise<void> {
    const gated: Subscriber[] = [];
    for (const byConsumer of this.subscribers.values()) {
      for (const subscriber of byConsumer.values()) {
        if (subscriber.waitForQueues.length > 0 && (subscriber.waitForQueuesTimeoutMs ?? 0) > 0) {
          gated.push(subscriber);
        }
      }
    }
    for (const subscriber of gated) {
      if (!this.isCurrent(subscriber)) continue;
      try {
        await this.fillSubscriber(subscriber);
      } catch (err) {
        this.logger?.warn(
          { err, queue: subscriber.queue, consumer: subscriber.consumerId, event: "fill-failed" },
          "Subscription fill failed",
        );
        await this.failSubscriber(subscriber);
      }
    }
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
        await this.failSubscriber(subscriber);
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
        await this.failSubscriber(subscriber);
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

  /** Serialize fills per queue+consumer so incarnations cannot race. */
  private async fillSubscriber(subscriber: Subscriber): Promise<void> {
    const key = `${subscriber.queue}\0${subscriber.consumerId}`;
    const previous = this.fillChains.get(key) ?? Promise.resolve();
    const task = previous
      .catch(() => undefined)
      .then(async () => this.fillSubscriberLocked(subscriber));
    this.fillChains.set(key, task);
    try {
      await task;
    } finally {
      if (this.fillChains.get(key) === task) this.fillChains.delete(key);
    }
  }

  private async fillSubscriberLocked(subscriber: Subscriber): Promise<void> {
    if (!this.isCurrent(subscriber)) return;
    let deliveredTotal = 0;
    // Reconnect resend: leases made under this consumerId by a previous
    // socket were never framed to this registration. Send the unsent
    // incarnations up to capacity; leftovers wait for later fills after
    // acks free slots (tracked per id:deliveryCount, pruned to fetched).
    if (subscriber.pendingResendComplete !== true) {
      subscriber.sentPending ??= new Set<string>();
      const sent = subscriber.sentPending;
      const { messages: pending, totalPending } = await this.broker.listPendingMessages(
        subscriber.queue,
        subscriber.consumerId,
        Math.max(1, subscriber.prefetch),
      );
      const pendingKeys = new Set(pending.map((m) => `${m.id}:${m.deliveryCount}`));
      for (const key of [...sent]) {
        if (!pendingKeys.has(key)) sent.delete(key);
      }
      let framed = pending.filter((m) => sent.has(`${m.id}:${m.deliveryCount}`)).length;
      for (const message of pending) {
        if (!this.isCurrent(subscriber)) return;
        const incarnationKey = `${message.id}:${message.deliveryCount}`;
        if (sent.has(incarnationKey)) continue;
        if (framed >= subscriber.prefetch) break;
        if (message.visibleAt > 0) {
          const cleared = await this.broker.clearLeaseDeadline(
            subscriber.queue,
            message.id,
            subscriber.consumerId,
            message.deliveryCount,
          );
          if (!cleared) continue;
        }
        await subscriber.send({
          ...message,
          visibleAt: 0,
          queue: subscriber.queue,
          consumerId: subscriber.consumerId,
        });
        sent.add(incarnationKey);
        framed += 1;
      }
      deliveredTotal = Math.max(totalPending, framed);
      subscriber.pendingResendComplete = totalPending === pending.length && framed >= totalPending;
      if (deliveredTotal >= subscriber.prefetch) return;
    }
    // One atomic consume per pass, capped by prefetch. Loop while a full
    // batch arrives: the HTTP count cap may sit below the prefetch.
    for (;;) {
      if (!this.isCurrent(subscriber)) return;
      // Persistent deliveries never expire: held until acked, requeued,
      // or disconnected (RabbitMQ manual-ack semantics). Callers fail
      // the subscriber (remove + cancel + close) on any throw here.
      const count = Math.max(1, subscriber.prefetch - deliveredTotal);
      const result = await this.broker.consume(subscriber.queue, {
        consumerId: subscriber.consumerId,
        count,
        prefetch: subscriber.prefetch,
        noExpiry: true,
        ...(subscriber.waitForQueues.length > 0 ? { waitForQueues: subscriber.waitForQueues } : {}),
        ...(subscriber.waitForQueuesTimeoutMs !== undefined
          ? { waitForQueuesTimeoutMs: subscriber.waitForQueuesTimeoutMs }
          : {}),
      });
      if (result.messages.length === 0) return;
      if (!this.isCurrent(subscriber)) {
        // Replaced mid-consume: hand the just-leased batch back instead
        // of leaking it under the shared consumerId. Fencing pins the
        // exact incarnations this fill leased.
        for (const message of result.messages) {
          await this.broker
            .requeue(subscriber.queue, message.id, {
              consumerId: subscriber.consumerId,
              deliveryCount: message.deliveryCount,
            })
            .catch((err: unknown) => {
              this.logger?.warn(
                {
                  err,
                  queue: subscriber.queue,
                  consumer: subscriber.consumerId,
                  message: message.id,
                },
                "Requeue of replaced fill batch failed",
              );
            });
        }
        return;
      }
      for (const message of result.messages) {
        try {
          await subscriber.send({
            ...message,
            queue: subscriber.queue,
            consumerId: subscriber.consumerId,
          });
        } catch (err) {
          // Broken socket: callers cancel the consumer so leases requeue.
          this.logger?.warn(
            { err, queue: subscriber.queue, consumer: subscriber.consumerId },
            "Subscriber send failed; dropping subscription",
          );
          throw err;
        }
      }
      deliveredTotal += result.messages.length;
      if (deliveredTotal >= subscriber.prefetch) return;
    }
  }
}
