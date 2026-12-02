import type { AppInstance } from "../api/server.js";
import { buildApp, type ApiServices } from "../api/server.js";
import type { BrokerService } from "../broker/broker.js";
import { createBroker } from "../broker/factory.js";
import { QueueSweeper } from "../broker/sweeper.js";
import { SubscriptionManager } from "../broker/subscriptions.js";
import { resolveApiAuth } from "../config/api-token.js";
import type { AppConfig } from "../config/schema.js";
import { HealthService } from "../health/health-service.js";
import { createLogger, type Logger } from "../infrastructure/logging/logger.js";
import { RedisConnectionManager } from "../infrastructure/redis/connection-manager.js";
import { applyRedisServerTuning } from "../infrastructure/redis/server-tuning.js";
import { InstanceLock } from "../infrastructure/redis/instance-lock.js";

export interface BuiltSystem {
  config: AppConfig;
  logger: Logger;
  connections: RedisConnectionManager;
  broker: BrokerService;
  sweeper: QueueSweeper;
  subscriptions: SubscriptionManager;
  healthService: HealthService;
  fastifyApp: AppInstance;
  /** Ordered shutdown: HTTP -> sweeper -> subscriptions -> Redis. */
  close: () => Promise<void>;
}

/** Compose the full system: HTTP API (broker) + background sweeper. */
export async function buildSystem(input: AppConfig): Promise<BuiltSystem> {
  if (input.authDisabled && process.env["NODE_ENV"] === "production") {
    throw new Error("AUTH_DISABLED cannot be enabled when NODE_ENV=production.");
  }
  const logger = createLogger({
    level: input.logLevel,
    pretty: input.logPretty,
  });
  const connections = new RedisConnectionManager(input.redisUrl, logger);
  const shared = connections.getShared();
  // One process per Redis prefix; orphan recovery and push delivery
  // depend on it. Fails closed when a second instance starts.
  const lock = new InstanceLock(shared, `${input.redisKeyPrefix}:instance-lock`, logger, () =>
    process.exit(1),
  );
  let config = input;
  try {
    await connections.waitUntilReady();
    await lock.acquire();
    // Zero-config deployments omit API_TOKEN; resolve a secure per-deployment
    // token (env override > Redis-persisted > generate once) before wiring auth.
    config = await resolveApiAuth(config, shared, logger);
    if (config.authDisabled) {
      logger.warn(
        { event: "auth-disabled" },
        "Authentication is disabled: every reachable client has full broker access",
      );
    }
    // Opt-in self-tuning of a dedicated Redis server. Never fatal:
    // external servers may forbid CONFIG, and the broker runs fine on
    // their defaults.
    if (config.redisTuning) {
      try {
        await applyRedisServerTuning(shared, { maxmemoryMb: config.redisMaxmemoryMb }, logger);
      } catch (err) {
        logger.warn(
          { err, event: "redis-tuning" },
          "Redis server tuning failed; continuing with server defaults",
        );
      }
    }
  } catch (err) {
    // ioredis otherwise keeps retry timers alive after a failed startup.
    await lock.release();
    connections.disconnectAll();
    throw err;
  }

  const broker = createBroker(shared, config);
  const sweeper = new QueueSweeper(broker, config.sweeperIntervalMs, logger);
  const subscriptions = new SubscriptionManager(broker, logger);
  subscriptions.attach();
  const healthService = new HealthService(logger);
  healthService.addCheck({
    name: "redis",
    check: () => shared.ping().then(() => undefined),
  });

  const services: ApiServices = { config, logger, broker, healthService, subscriptions };
  let fastifyApp: AppInstance;
  try {
    fastifyApp = await buildApp(services);
  } catch (err) {
    // buildApp registers routes/plugins; on failure detach listeners and
    // release Redis before propagating so startup never leaks.
    subscriptions.detach();
    await lock.release();
    connections.disconnectAll();
    throw err;
  }

  async function close(): Promise<void> {
    // 1. Stop accepting new HTTP requests.
    try {
      await fastifyApp.close();
    } catch (err) {
      logger.warn({ err }, "Error closing HTTP server");
    }
    // 2. Stop the background sweeper.
    try {
      sweeper.stop();
    } catch (err) {
      logger.warn({ err }, "Error stopping queue sweeper");
    }
    // 3. Cancel persistent consumers (their pending messages requeue).
    try {
      await subscriptions.shutdown();
    } catch (err) {
      logger.warn({ err }, "Error shutting down subscriptions");
    }
    // 4. Release the single-instance lock so a replacement can start and
    // recover any leases left behind.
    await lock.release();
    // 5. Release Redis connections.
    await connections.closeAll();
  }

  return {
    config,
    logger,
    connections,
    broker,
    sweeper,
    subscriptions,
    healthService,
    fastifyApp,
    close,
  };
}
