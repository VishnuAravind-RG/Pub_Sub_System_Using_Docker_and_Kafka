import { test, describe } from "node:test";
import assert from "node:assert/strict";
import { buildEvent } from "@pubsub/shared";
import { SubscriptionManager } from "../src/subscription-manager.js";
import {
  createFakeKafka,
  createFakeMetrics,
  createFakeStore,
  createFakeDlqProducer,
  silentLogger,
  encodeMessage,
} from "./helpers.js";

function setup() {
  const { kafka, consumers, liveConsumers } = createFakeKafka();
  const metrics = createFakeMetrics();
  const store = createFakeStore();
  const dlqProducer = createFakeDlqProducer();
  const manager = new SubscriptionManager({
    kafka,
    groupPrefix: "subscriber-test",
    logger: silentLogger,
    metrics,
    store,
    dlqProducer,
  });
  return { manager, consumers, liveConsumers, metrics, store, dlqProducer };
}

const validEvent = () =>
  buildEvent({
    producer: "test",
    payload: { food: "chicken", caloriesKcal: 239, proteinG: 27.3 },
  });

describe("SubscriptionManager lifecycle", () => {
  test("subscribe opens exactly one connected consumer", async () => {
    const { manager, consumers } = setup();
    await manager.subscribe("chicken");

    assert.equal(consumers.length, 1);
    assert.equal(consumers[0].connected, true);
    assert.equal(consumers[0].subscribedTopic, "chicken");
    assert.deepEqual(manager.topics, ["chicken"]);
  });

  test("subscribing twice does not open a second consumer", async () => {
    const { manager, consumers } = setup();
    await manager.subscribe("chicken");
    await manager.subscribe("chicken");

    assert.equal(consumers.length, 1, "duplicate subscribe must be idempotent");
  });

  test("concurrent subscribes to the same topic share one consumer", async () => {
    const { manager, consumers } = setup();
    await Promise.all([
      manager.subscribe("beef"),
      manager.subscribe("beef"),
      manager.subscribe("beef"),
    ]);

    assert.equal(consumers.length, 1, "racing subscribes must not each open a consumer");
  });

  test("unsubscribe disconnects the consumer", async () => {
    const { manager, consumers } = setup();
    await manager.subscribe("fish");
    await manager.unsubscribe("fish");

    assert.equal(consumers[0].disconnected, true, "consumer must be disconnected, not abandoned");
    assert.deepEqual(manager.topics, []);
  });

  test("unsubscribing a topic that was never subscribed is a no-op", async () => {
    const { manager, consumers } = setup();
    const result = await manager.unsubscribe("pork");

    assert.equal(result, false);
    assert.equal(consumers.length, 0);
  });

  /**
   * Regression test for the original bug: unsubscribe removed the topic from a
   * list but never disconnected the consumer, so every toggle leaked one and a
   * re-subscribe added a duplicate to the same consumer group.
   */
  test("repeated subscribe/unsubscribe cycles leak no consumers", async () => {
    const { manager, liveConsumers } = setup();

    for (let i = 0; i < 10; i += 1) {
      await manager.subscribe("chicken");
      await manager.unsubscribe("chicken");
    }

    assert.equal(liveConsumers().length, 0, "no consumer may survive its unsubscribe");
    assert.deepEqual(manager.topics, []);
  });

  test("shutdown disconnects every open consumer", async () => {
    const { manager, liveConsumers } = setup();
    await manager.subscribe("chicken");
    await manager.subscribe("fish");
    await manager.subscribe("beef");
    assert.equal(liveConsumers().length, 3);

    await manager.shutdown();
    assert.equal(liveConsumers().length, 0);
  });

  test("activeSubscriptions gauge tracks the real count", async () => {
    const { manager, metrics } = setup();
    await manager.subscribe("chicken");
    await manager.subscribe("fish");
    assert.equal(metrics.activeSubscriptions.value, 2);

    await manager.unsubscribe("chicken");
    assert.equal(metrics.activeSubscriptions.value, 1);
  });

  test("a failed connect leaves nothing behind", async () => {
    const { kafka, consumers } = createFakeKafka();
    const brokenKafka = {
      consumer(opts) {
        const consumer = kafka.consumer(opts);
        consumer.connect = async () => {
          throw new Error("broker unavailable");
        };
        return consumer;
      },
    };
    const manager = new SubscriptionManager({
      kafka: brokenKafka,
      groupPrefix: "s",
      logger: silentLogger,
      metrics: createFakeMetrics(),
      store: createFakeStore(),
      dlqProducer: createFakeDlqProducer(),
    });

    await assert.rejects(() => manager.subscribe("chicken"), /broker unavailable/);
    assert.deepEqual(manager.topics, [], "failed subscribe must not stay registered");
    assert.equal(consumers[0].disconnected, true, "failed consumer must be cleaned up");
  });
});

describe("SubscriptionManager message handling", () => {
  test("a valid message reaches the store", async () => {
    const { manager, consumers, store } = setup();
    await manager.subscribe("chicken");

    const event = validEvent();
    await consumers[0].handler({ message: encodeMessage(event), partition: 0 });

    assert.equal(store.recorded.length, 1);
    assert.equal(store.recorded[0].event.eventId, event.eventId);
  });

  test("malformed JSON is dead-lettered, not thrown", async () => {
    const { manager, consumers, store, dlqProducer } = setup();
    await manager.subscribe("chicken");

    await consumers[0].handler({ message: encodeMessage("{not json"), partition: 0 });

    assert.equal(store.recorded.length, 0, "bad data must never reach the store");
    assert.equal(dlqProducer.sent.length, 1);
    assert.match(dlqProducer.sent[0].messages[0].value, /malformed_json/);
  });

  test("a schema violation is dead-lettered with the failing field", async () => {
    const { manager, consumers, store, dlqProducer } = setup();
    await manager.subscribe("chicken");

    // proteinG is required by the contract.
    const broken = validEvent();
    delete broken.payload.proteinG;
    await consumers[0].handler({ message: encodeMessage(broken), partition: 0 });

    assert.equal(store.recorded.length, 0);
    assert.equal(dlqProducer.sent.length, 1);
    const dlq = JSON.parse(dlqProducer.sent[0].messages[0].value);
    assert.equal(dlq.reason, "schema_violation");
    assert.ok(dlq.errors.some((e) => e.includes("proteinG")));
  });

  test("a dead-letter failure does not crash the consumer", async () => {
    const { kafka, consumers } = createFakeKafka();
    const manager = new SubscriptionManager({
      kafka,
      groupPrefix: "s",
      logger: silentLogger,
      metrics: createFakeMetrics(),
      store: createFakeStore(),
      dlqProducer: {
        send: async () => {
          throw new Error("DLQ unavailable");
        },
      },
    });
    await manager.subscribe("chicken");

    await assert.doesNotReject(() =>
      consumers[0].handler({ message: encodeMessage("garbage"), partition: 0 }),
    );
  });
});
