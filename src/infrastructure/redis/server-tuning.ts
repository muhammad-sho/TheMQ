import type { Logger } from "../logging/logger.js";

/**
 * Minimal Redis surface the tuning needs (the real ioredis client
 * satisfies this structurally).
 */
export interface TuningClient {
  config(...args: string[]): Promise<unknown>;
}

export interface ServerTuning {
  /** Redis maxmemory cap in MB. */
  maxmemoryMb: number;
}

/**
 * Opt-in self-tuning for a dedicated, stock Redis server (no flags or
 * config files). Never runs unless `REDIS_TUNING=true`:
 *
 * - `appendonly yes` + `appendfsync everysec` — AOF is the persistence
 *   policy; worst-case loss is ~1s.
 * - `save ""` — disable RDB snapshots so persistence has one owner
 *   (no competing background saves / double disk writes).
 * - `maxmemory <n>mb` + `noeviction` — over-limit writes fail cleanly
 *   instead of inviting the OOM-killer.
 *
 * Runtime CONFIG SET does not survive a Redis restart, so this runs on
 * every boot (idempotent). Best-effort: restricted servers fail here and
 * startup continues with a warning.
 */
export async function applyRedisServerTuning(
  client: TuningClient,
  tuning: ServerTuning,
  logger?: Logger,
): Promise<void> {
  const settings: Array<[string, string]> = [
    ["appendonly", "yes"],
    ["appendfsync", "everysec"],
    ["save", ""],
    ["maxmemory", `${tuning.maxmemoryMb}mb`],
    ["maxmemory-policy", "noeviction"],
  ];
  for (const [key, value] of settings) {
    await client.config("SET", key, value);
  }
  logger?.info(
    {
      event: "redis-tuning",
      appendonly: true,
      appendfsync: "everysec",
      save: "",
      maxmemory: `${tuning.maxmemoryMb}mb`,
      maxmemoryPolicy: "noeviction",
    },
    "Redis server tuning applied",
  );
}
