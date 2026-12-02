import { randomUUID } from "node:crypto";
import type { Redis } from "ioredis";
import type { Logger } from "../logging/logger.js";

/** Lock lifetime (renewed well before it expires). */
const LOCK_TTL_MS = 30_000;
const RENEW_INTERVAL_MS = 10_000;

/**
 * Single-instance guard.
 *
 * TheMQ keeps consumer registrations, push notifications and dependency
 * wake-ups in process memory; the startup orphan-lease recovery also
 * assumes no other consumer can be live. Running two instances against
 * one Redis prefix would therefore corrupt delivery and steal leases.
 * This Redis-backed lease makes that deployment fail closed instead of
 * degrading silently.
 *
 * A crashed instance leaves the key behind for at most LOCK_TTL_MS; the
 * replacement then acquires it and recovers orphans.
 */
export class InstanceLock {
  private readonly token = randomUUID();
  private timer: ReturnType<typeof setInterval> | undefined;
  private released = false;

  constructor(
    private readonly redis: Redis,
    private readonly key: string,
    private readonly logger: Logger,
    private readonly onLost: () => void,
  ) {}

  async acquire(): Promise<void> {
    const created = await this.redis.set(this.key, this.token, "PX", LOCK_TTL_MS, "NX");
    if (created !== "OK") {
      throw new Error(
        `Another TheMQ instance is already using Redis prefix '${this.key}'. ` +
          "TheMQ is single-instance per Redis prefix; stop the other instance or use a distinct REDIS_KEY_PREFIX.",
      );
    }
    this.timer = setInterval(() => {
      void this.renew();
    }, RENEW_INTERVAL_MS);
    this.timer.unref?.();
  }

  private async renew(): Promise<void> {
    if (this.released) return;
    try {
      // Extend only while we still own the lock. Losing it means another
      // instance took over: continuing would split-brain the broker.
      const extended = await this.redis.eval(
        "if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('PEXPIRE', KEYS[1], ARGV[2]) else return 0 end",
        1,
        this.key,
        this.token,
        LOCK_TTL_MS,
      );
      if (Number(extended) === 0) {
        this.logger.error(
          { event: "instance-lock-lost", key: this.key },
          "Lost the single-instance lock; shutting down to avoid split-brain",
        );
        this.stopTimer();
        this.onLost();
      }
    } catch (err) {
      // Transient Redis outage: keep serving (requests fail with 503) and
      // retry renewal on the next tick. The lock may expire meanwhile.
      this.logger.warn({ err, event: "instance-lock-renew" }, "Instance lock renewal failed");
    }
  }

  async release(): Promise<void> {
    this.stopTimer();
    if (this.released) return;
    this.released = true;
    try {
      await this.redis.eval(
        "if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) else return 0 end",
        1,
        this.key,
        this.token,
      );
    } catch {
      // Best effort: the TTL releases it shortly after a crash or outage.
    }
  }

  private stopTimer(): void {
    if (this.timer) {
      clearInterval(this.timer);
      this.timer = undefined;
    }
  }
}
