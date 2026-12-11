export type PublishIfProcessing = "error" | "skip" | "requeue" | "cancel_requeue";

export interface PublishOptions {
  ttlMs?: number | undefined;
  /** Update a waiting (ready/delayed) message in place. */
  upsert?: boolean | undefined;
  /** Policy applied only when the existing message is leased (processing). */
  ifProcessing?: PublishIfProcessing | undefined;
  /** Execution that must never be asked to cancel itself (cancel_requeue only). */
  exceptExecutionId?: string | undefined;
}

/** Build the publish body; omitted options stay absent on the wire. */
export function buildPublishBody(
  id: string,
  data: unknown,
  options: PublishOptions = {},
): Record<string, unknown> {
  const body: Record<string, unknown> = { id, data };
  if (options.ttlMs !== undefined) body["ttlMs"] = options.ttlMs;
  if (options.upsert === true) body["upsert"] = true;
  if (options.ifProcessing !== undefined && options.ifProcessing !== "error") {
    body["ifProcessing"] = options.ifProcessing;
  }
  if (options.ifProcessing === "cancel_requeue" && options.exceptExecutionId) {
    body["exceptExecutionId"] = options.exceptExecutionId;
  }
  return body;
}

export interface LeaseFence {
  consumerId?: string | undefined;
  deliveryCount?: number | undefined;
}

/** Build a requeue body; replacement data is only sent when explicitly supplied. */
export function buildRequeueBody(
  data: unknown,
  hasData: boolean,
  ttlMs: number | undefined,
  fence?: LeaseFence,
): Record<string, unknown> {
  const body: Record<string, unknown> = {};
  if (hasData) body["data"] = data;
  if (ttlMs !== undefined) body["ttlMs"] = ttlMs;
  if (fence?.consumerId !== undefined && fence.consumerId !== "")
    body["consumerId"] = fence.consumerId;
  if (fence?.deliveryCount !== undefined && fence.deliveryCount > 0)
    body["deliveryCount"] = fence.deliveryCount;
  return body;
}

/**
 * Extract lease fencing fields from a trigger item, when the item belongs
 * to the target message. Items describing a different queue/message
 * yield no fence rather than fencing wrongly.
 */
export function leaseFenceFromItem(
  itemJson: Record<string, unknown>,
  queue?: string,
  messageId?: string,
): LeaseFence {
  if (
    messageId !== undefined &&
    itemJson["messageId"] !== undefined &&
    itemJson["messageId"] !== messageId
  ) {
    return {};
  }
  if (queue !== undefined && itemJson["queue"] !== undefined && itemJson["queue"] !== queue) {
    return {};
  }
  const consumerId =
    typeof itemJson["consumerId"] === "string" ? itemJson["consumerId"] : undefined;
  const deliveryCount =
    typeof itemJson["deliveryCount"] === "number" && itemJson["deliveryCount"] > 0
      ? Math.floor(itemJson["deliveryCount"])
      : undefined;
  return {
    ...(consumerId !== undefined && consumerId !== "" ? { consumerId } : {}),
    ...(deliveryCount !== undefined ? { deliveryCount } : {}),
  };
}
