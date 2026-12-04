import { loadConfig } from "./config/env.js";
import { run } from "./app/lifecycle.js";
import { createLogger } from "./infrastructure/logging/logger.js";

const logger = createLogger();

async function main(): Promise<void> {
  const config = loadConfig();
  await run(config);
}

process.on("unhandledRejection", (reason) => {
  // A half-alive broker is worse than a restart: exit so the supervisor
  // (Docker restart policy) brings up a clean process.
  logger.error({ err: reason }, "Unhandled rejection");
  process.exit(1);
});

process.on("uncaughtException", (err) => {
  // Node would exit anyway; log first so the cause reaches the operator.
  logger.error({ err }, "Uncaught exception");
  process.exit(1);
});

main().catch((err: unknown) => {
  logger.error({ err }, "TheMQ failed to start");
  process.exitCode = 1;
});
