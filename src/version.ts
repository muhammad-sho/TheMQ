/**
 * Server version advertised by `/capabilities` and the liveness probe.
 * Keep in sync with package.json when releasing.
 */
export const SERVER_VERSION = "3.9.0";

/** Machine-readable feature set, so clients never have to sniff errors. */
export const CAPABILITIES = {
  /** Broker-enforced cross-queue dependency gate. */
  waitForQueues: true,
  /** Optional `match` on Q.data inside a waitForQueues entry. */
  waitForQueuesMatch: true,
  /** `match.valueFrom` derives the match value from the source message. */
  waitForQueuesMatchValueFrom: true,
  /** Optional timeout that releases a stuck dependency gate. */
  waitForQueuesTimeout: true,
  /** Delivery-count cap with a dead-letter queue. */
  deadLetterQueue: true,
  /** Publish upsert for waiting messages and `ifProcessing` for leased ones. */
  upsert: true,
  /** Publish `ifProcessing`: error/skip/requeue/cancel_requeue for leased ids. */
  publishIfProcessing: true,
  /** Reset a waiting message's TTL. */
  messageTtl: true,
  /** Persistent push consumers over WebSocket. */
  websocketSubscribe: true,
  /** Settling a held message can ask its consumer to cancel the workflow. */
  holderCancellation: true,
  /** Ack/requeue accept consumerId/deliveryCount lease fencing. */
  leaseFencing: true,
} as const;
