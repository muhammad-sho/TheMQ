import { describe, expect, it } from "vitest";
import { queueNameSchema } from "../../src/api/schemas/common.js";
import { messageKey, pendingKey, queueKeys } from "../../src/broker/keys.js";

describe("queue name key safety", () => {
  it("rejects ':' in queue names so keys cannot alias", () => {
    expect(queueNameSchema.safeParse("a").success).toBe(true);
    expect(queueNameSchema.safeParse("my queue").success).toBe(true);
    expect(queueNameSchema.safeParse("q*test[1]").success).toBe(true);
    expect(queueNameSchema.safeParse("a:b").success).toBe(false);
    expect(queueNameSchema.safeParse("a:msg").success).toBe(false);
    expect(queueNameSchema.safeParse(":meta").success).toBe(false);
  });

  it("produces disjoint key sets for distinct queue names", () => {
    const names = ["a", "a:msg", "a:meta", "a:ready", "a msg", "a*", "q*test[1]"];
    // 'a:msg' cannot occur via the API, but prove the layout property:
    // with no ':' inside a queue name, no key from one queue can equal a
    // key from another (message ids may contain ':' safely afterwards).
    const keys = names
      .filter((n) => !n.includes(":"))
      .map((n) => {
        const k = queueKeys("p", n);
        return [
          k.meta,
          k.ready,
          k.delayed,
          k.unacked,
          k.consumers,
          messageKey(k, "meta"),
          pendingKey(k, "c"),
        ];
      })
      .flat();
    expect(new Set(keys).size).toBe(keys.length);
  });
});
