import { test, describe } from "node:test";
import assert from "node:assert/strict";
import { validateEvent } from "@pubsub/shared";
import { PublishLoop } from "../src/publish-loop.js";
import { SyntheticNutritionSource } from "../src/nutrition-source.js";

const silentLogger = { info: () => {}, warn: () => {}, error: () => {}, debug: () => {} };

function fakeMetrics() {
  const failures = [];
  return {
    failures,
    messagesProduced: { inc: () => {} },
    messagesFailed: { inc: (labels) => failures.push(labels) },
    upstreamRequestDuration: { startTimer: () => () => {} },
  };
}

function fakeProducer() {
  const sent = [];
  return { sent, send: async (msg) => sent.push(msg) };
}

function buildLoop({ source, topics = ["chicken"], producer = fakeProducer() } = {}) {
  const metrics = fakeMetrics();
  const loop = new PublishLoop({
    source,
    producer,
    config: { name: "test-publisher", topics, intervalMs: 1000 },
    logger: silentLogger,
    metrics,
  });
  return { loop, producer, metrics };
}

/** Drives exactly one iteration without waiting on the real timer. */
async function runOnce(loop) {
  loop.start();
  await new Promise((resolve) => setTimeout(resolve, 30));
  await loop.stop();
}

describe("PublishLoop", () => {
  test("publishes a schema-valid event per topic", async () => {
    const { loop, producer } = buildLoop({
      source: new SyntheticNutritionSource(),
      topics: ["chicken", "beef"],
    });
    await runOnce(loop);

    assert.equal(producer.sent.length, 2);
    for (const message of producer.sent) {
      const event = JSON.parse(message.messages[0].value);
      const { valid, errors } = validateEvent(event);
      assert.equal(valid, true, `published invalid event: ${errors.join("; ")}`);
    }
  });

  test("keys each message by food so ordering is preserved per key", async () => {
    const { loop, producer } = buildLoop({ source: new SyntheticNutritionSource() });
    await runOnce(loop);

    assert.equal(producer.sent[0].messages[0].key, "chicken");
  });

  test("stamps the schema version in the headers for consumer routing", async () => {
    const { loop, producer } = buildLoop({ source: new SyntheticNutritionSource() });
    await runOnce(loop);

    assert.equal(producer.sent[0].messages[0].headers.schemaVersion, "1");
  });

  test("one failing topic does not stop the others", async () => {
    const flaky = {
      async fetch(food) {
        if (food === "chicken") throw new Error("upstream down");
        return new SyntheticNutritionSource().fetch(food);
      },
    };
    const { loop, producer } = buildLoop({ source: flaky, topics: ["chicken", "beef"] });
    await runOnce(loop);

    assert.equal(producer.sent.length, 1, "beef must still publish");
    assert.equal(JSON.parse(producer.sent[0].messages[0].value).payload.food, "beef");
  });

  test("refuses to publish data that violates the contract", async () => {
    const badSource = {
      async fetch() {
        return { food: "chicken", caloriesKcal: 200 }; // missing proteinG
      },
    };
    const { loop, producer, metrics } = buildLoop({ source: badSource });
    await runOnce(loop);

    assert.equal(producer.sent.length, 0, "invalid data must never reach the topic");
    assert.ok(metrics.failures.length > 0);
  });

  test("stop() halts publishing", async () => {
    const { loop, producer } = buildLoop({ source: new SyntheticNutritionSource() });
    await runOnce(loop);
    const countAfterStop = producer.sent.length;

    await new Promise((resolve) => setTimeout(resolve, 60));
    assert.equal(producer.sent.length, countAfterStop, "no publishing after stop");
  });
});

describe("SyntheticNutritionSource", () => {
  test("produces plausible readings for every known food", async () => {
    const source = new SyntheticNutritionSource();
    for (const food of ["chicken", "fish", "beef", "pork"]) {
      const payload = await source.fetch(food);
      assert.equal(payload.food, food);
      assert.ok(payload.proteinG > 0 && payload.proteinG < 100);
      assert.ok(payload.caloriesKcal > 0 && payload.caloriesKcal < 1000);
    }
  });

  test("varies between calls so the dashboard is not a flat line", async () => {
    const source = new SyntheticNutritionSource();
    const readings = await Promise.all([
      source.fetch("chicken"),
      source.fetch("chicken"),
      source.fetch("chicken"),
    ]);
    assert.ok(new Set(readings.map((r) => r.proteinG)).size > 1);
  });

  test("rejects an unknown food permanently rather than retrying forever", async () => {
    await assert.rejects(() => new SyntheticNutritionSource().fetch("tofu"), /PermanentError|baseline/);
  });
});
