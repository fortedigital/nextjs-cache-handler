import type { Redis } from "ioredis";
import { ioredisAdapter } from "./ioredisAdapter";

describe("ioredisAdapter set", () => {
  // Like ioredis, this client's `set` only works when called on the client.
  class FakeRedis {
    calls: unknown[][] = [];
    async set(...args: unknown[]) {
      this.calls.push(args);
      return "OK";
    }
  }

  it("passes options to ioredis with the client as `this`", async () => {
    const client = new FakeRedis();
    const adapter = ioredisAdapter(client as unknown as Redis);

    await expect(
      adapter.set("key", "value", { EXAT: 123, NX: true } as never),
    ).resolves.toBe("OK");
    expect(client.calls).toEqual([["key", "value", "EXAT", 123, "NX"]]);
  });
});
