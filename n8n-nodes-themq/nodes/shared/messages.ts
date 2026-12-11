export interface PublishOptions {
  ttlMs?: number | undefined;
  upsert?: boolean | undefined;
  onConflict?: "skip" | undefined;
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
  if (options.onConflict === "skip") body["onConflict"] = "skip";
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
