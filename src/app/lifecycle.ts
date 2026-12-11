import type { AppConfig } from "../config/schema.js";
import { ApiError } from "../api/errors.js";
import type { BrokerService } from "../broker/broker.js";
import type { Logger } from "../infrastructure/logging/logger.js";
import { buildSystem, type BuiltSystem } from "./build-app.js";

/**
 * Requeue every lease orphaned by the previous run. Only safe at startup:
 * no consumer can be live yet, so each leased message is treated as if
 * its holder disconnected at once (RabbitMQ-restart style). Returns the
 * total requeued. Exported for tests; production calls it from `run`.
 */
export async function recoverOrphanedLeases(
  broker: BrokerService,
  logger: Logger,
): Promise<number> {
  let recovered = 0;
  let cursor = "0";
  do {
    const page = await broker.knownQueuesPage(cursor);
    cursor = page.nextCursor;
    for (const queue of page.queues) {
      try {
        const { requeued } = await broker.requeueOrphanedLeases(queue);
        recovered += requeued;
      } catch (err) {
        // A queue can disappear while recovery pages through its members.
        if (err instanceof ApiError && err.code === "NOT_FOUND") continue;
        throw err;
      }
    }
  } while (cursor !== "0");
  if (recovered > 0) {
    logger.info({ event: "orphans-recovered", requeued: recovered }, "Recovered orphaned leases");
  }
  return recovered;
}

/**
 * Start the broker and wait for SIGTERM/SIGINT.
 *
 * Shutdown order: stop HTTP -> stop the background sweeper ->
 * cancel persistent consumers (pending messages requeue) ->
 * release Redis connections -> exit. Deadline-free leases cannot expire
 * on their own, so startup requeues any orphaned leases left by the
 * previous run (RabbitMQ-restart style) before serving traffic.
 */
export async function run(config: AppConfig): Promise<void> {
  const system: BuiltSystem = await buildSystem(config);
  const { broker, logger } = system;

  const shutdownRequested = new Promise<string>((resolve) => {
    for (const signal of ["SIGTERM", "SIGINT"] as const) {
      process.once(signal, () => resolve(signal));
    }
  });

  try {
    // No consumer can be live yet: recover orphans before serving.
    await recoverOrphanedLeases(broker, logger);
    await system.fastifyApp.listen({ host: config.apiHost, port: config.apiPort });
    logger.info(
      { event: "api-listening", host: config.apiHost, port: config.apiPort },
      "TheMQ API listening",
    );
    system.sweeper.start();
    logger.info({ event: "started" }, "TheMQ started");

    const signal = await shutdownRequested;
    logger.info({ event: "shutdown-signal", signal }, "Shutdown requested");
  } finally {
    // Always release sockets, consumers, and Redis — even when listen
    // fails — so nothing holds the process (or leases) hostage.
    await system.close();
  }
  logger.info({ event: "shutdown-complete" }, "TheMQ shut down cleanly");
}
