import type { AppInstance, ApiServices } from "../server.js";
import { CAPABILITIES, SERVER_VERSION } from "../../version.js";

export function registerCapabilityRoutes(app: AppInstance, services: ApiServices): void {
  const { config } = services;

  app.get("/capabilities", () => {
    return {
      service: "themq",
      version: SERVER_VERSION,
      capabilities: { ...CAPABILITIES },
      limits: {
        maxMessageBytes: config.maxMessageBytes,
        defaultPrefetch: config.defaultPrefetch,
        maxConsumeCount: config.maxConsumeCount,
        maxQueueLength: config.maxQueueLength,
        maxDeliveryAttempts: config.maxDeliveryAttempts,
        deadLetterQueue: config.deadLetterQueue ?? null,
      },
    };
  });
}
