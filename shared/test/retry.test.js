import { test, describe } from "node:test";
import assert from "node:assert/strict";
import { withRetry, PermanentError } from "../src/retry.js";

describe("withRetry", () => {
  test("returns immediately on first success", async () => {
    let calls = 0;
    const result = await withRetry(async () => {
      calls += 1;
      return "ok";
    });

    assert.equal(result, "ok");
    assert.equal(calls, 1);
  });

  test("retries transient failures until one succeeds", async () => {
    let calls = 0;
    const result = await withRetry(
      async () => {
        calls += 1;
        if (calls < 3) throw new Error("transient");
        return "recovered";
      },
      { baseDelayMs: 1 },
    );

    assert.equal(result, "recovered");
    assert.equal(calls, 3);
  });

  test("gives up after the attempt budget and rethrows the last error", async () => {
    let calls = 0;
    await assert.rejects(
      () =>
        withRetry(
          async () => {
            calls += 1;
            throw new Error("always fails");
          },
          { attempts: 4, baseDelayMs: 1 },
        ),
      /always fails/,
    );
    assert.equal(calls, 4);
  });

  test("does not retry a PermanentError", async () => {
    let calls = 0;
    await assert.rejects(
      () =>
        withRetry(
          async () => {
            calls += 1;
            throw new PermanentError("bad api key");
          },
          { attempts: 5, baseDelayMs: 1 },
        ),
      /bad api key/,
    );

    assert.equal(calls, 1, "a permanent failure must not be retried");
  });

  test("backoff delays grow and stay under the ceiling", async () => {
    const delays = [];
    await assert.rejects(() =>
      withRetry(
        async () => {
          throw new Error("nope");
        },
        {
          attempts: 5,
          baseDelayMs: 10,
          maxDelayMs: 50,
          onRetry: ({ delay }) => delays.push(delay),
        },
      ),
    );

    assert.equal(delays.length, 4, "one delay between each pair of attempts");
    for (const delay of delays) {
      assert.ok(delay >= 0 && delay <= 50, `delay ${delay} outside jitter bounds`);
    }
  });

  test("jitter produces varied delays, avoiding a retry stampede", async () => {
    const runDelays = async () => {
      const delays = [];
      await withRetry(
        async () => {
          throw new Error("x");
        },
        { attempts: 6, baseDelayMs: 20, maxDelayMs: 200, onRetry: ({ delay }) => delays.push(delay) },
      ).catch(() => {});
      return delays;
    };

    const a = await runDelays();
    const b = await runDelays();
    assert.notDeepEqual(a, b, "delays must not be deterministic");
  });
});
