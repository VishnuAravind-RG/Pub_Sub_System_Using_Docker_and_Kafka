import { test, describe, before, after } from "node:test";
import assert from "node:assert/strict";
import { Kafka, logLevel } from "kafkajs";
import { buildEvent, validateEvent, DEAD_LETTER_TOPIC } from "@pubsub/shared";
import { SubscriptionManager } from "../../subscriber/src/subscription-manager.js";
import { NutritionStore } from "../../subscriber/src/store.js";
import { SyntheticNutritionSource } from "../../publisher/src/nutrition-source.js";

/**
 * Exercises the real Kafka protocol end to end — produce, consume, group
 * membership, dead-lettering. Unit tests use fakes and so cannot catch
 * serialisation, partitioning, or rebalance problems; these can.
 */
const BROKERS = (process.env.KAFKA_BROKERS ?? "localhost:19092").split(",");
const REPLICATION = Number.parseInt(process.env.REPLICATION_FACTOR ?? "1", 10);
const TOPIC = `it-chicken-${Date.now()}`;

const silentLogger = { info: () => {}, warn: () => {}, error: () => {}, debug: () => {} };

const noopMetrics = {
  messagesProduced: { inc: () => {} },
  messagesConsumed: { inc: () => {} },
  messagesFailed: { inc: () => {} },
  deadLettered: { inc: () => {} },
  activeSubscriptions: { set: () => {} },
  endToEndLatency: { observe: () => {} },
  upstreamRequestDuration: { startTimer: () => () => {} },
};

const kafka = new Kafka({ clientId: "integration-test", brokers: BROKERS, logLevel: logLevel.NOTHING });
let producer;
let admin;

const waitFor = async (predicate, { timeoutMs = 30_000, intervalMs = 250 } = {}) => {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) return true;
    await new Promise((r) => setTimeout(r, intervalMs));
  }
  return false;
};

/**
 * Starts a consumer and resolves only once it has actually joined its group.
 *
 * `consumer.run()` resolves as soon as the fetch loop is wired up, not once
 * the group rebalance has completed and partitions are assigned. A consumer
 * reading `fromBeginning: false` therefore misses anything produced in that
 * window — a race that makes tests flaky rather than a product defect.
 */
async function runAndAwaitAssignment(consumer, eachMessage) {
  const joined = new Promise((resolve) => {
    consumer.on(consumer.events.GROUP_JOIN, resolve);
  });
  await consumer.run({ eachMessage });
  await joined;
}

/**
 * Immediately after topic creation, metadata has not propagated to every
 * broker; a producer can transiently hit one that does not yet host the
 * partition. Kafka flags this retriable, so retry rather than fail.
 */
async function sendWithRetry(payload, attempts = 10) {
  let lastError;
  for (let i = 0; i < attempts; i += 1) {
    try {
      return await producer.send(payload);
    } catch (error) {
      if (!error.retriable) throw error;
      lastError = error;
      await new Promise((r) => setTimeout(r, 500));
    }
  }
  throw lastError;
}

before(async () => {
  admin = kafka.admin();
  await admin.connect();
  await admin.createTopics({
    waitForLeaders: true,
    topics: [
      { topic: TOPIC, numPartitions: 2, replicationFactor: REPLICATION },
      { topic: DEAD_LETTER_TOPIC, numPartitions: 1, replicationFactor: REPLICATION },
    ],
  });
  producer = kafka.producer();
  await producer.connect();
});

after(async () => {
  await admin?.deleteTopics({ topics: [TOPIC] }).catch(() => {});
  await producer?.disconnect().catch(() => {});
  await admin?.disconnect().catch(() => {});
});

function newManager(groupPrefix, store) {
  return new SubscriptionManager({
    kafka,
    groupPrefix,
    logger: silentLogger,
    metrics: noopMetrics,
    store,
    dlqProducer: producer,
  });
}

describe("pipeline against real Kafka", () => {
  test("a produced event is consumed and stored", async () => {
    const store = new NutritionStore();
    const manager = newManager(`it-basic-${Date.now()}`, store);
    await manager.subscribe(TOPIC);

    const event = buildEvent({
      producer: "integration",
      payload: { food: "chicken", caloriesKcal: 239, proteinG: 27.3 },
    });
    await sendWithRetry({
      topic: TOPIC,
      messages: [{ key: "chicken", value: JSON.stringify(event) }],
    });

    const arrived = await waitFor(() => store.snapshot()[TOPIC]?.eventId === event.eventId);
    await manager.shutdown();

    assert.ok(arrived, "event never reached the subscriber");
  });

  test("a schema-violating message is routed to the dead-letter topic", async () => {
    const store = new NutritionStore();
    const manager = newManager(`it-dlq-${Date.now()}`, store);
    await manager.subscribe(TOPIC);

    const marker = `bad-${Date.now()}`;
    await sendWithRetry({
      topic: TOPIC,
      messages: [{ value: JSON.stringify({ eventType: "nutrition.reading", marker }) }],
    });

    // Read the DLQ back and look for our rejected message.
    const dlqConsumer = kafka.consumer({ groupId: `it-dlq-reader-${Date.now()}` });
    await dlqConsumer.connect();
    await dlqConsumer.subscribe({ topic: DEAD_LETTER_TOPIC, fromBeginning: true });

    let found = false;
    await dlqConsumer.run({
      eachMessage: async ({ message }) => {
        const body = message.value.toString("utf-8");
        if (body.includes(marker)) found = true;
      },
    });

    const ok = await waitFor(() => found);
    await dlqConsumer.disconnect();
    await manager.shutdown();

    assert.ok(ok, "invalid message was not dead-lettered");
    assert.equal(Object.keys(store.snapshot()).length, 0, "invalid data must not be stored");
  });

  test("unsubscribe actually removes the consumer from its group", async () => {
    const groupPrefix = `it-leave-${Date.now()}`;
    const manager = newManager(groupPrefix, new NutritionStore());
    await manager.subscribe(TOPIC);

    const groupId = `${groupPrefix}_${TOPIC}`;
    const hasMembers = async () => {
      const described = await admin.describeGroups([groupId]);
      return (described.groups[0]?.members.length ?? 0) > 0;
    };

    assert.ok(await waitFor(hasMembers), "consumer never joined the group");

    await manager.unsubscribe(TOPIC);

    const left = await waitFor(async () => !(await hasMembers()), { timeoutMs: 20_000 });
    assert.ok(left, "consumer did not leave the group after unsubscribe (leak regression)");
  });

  test("two independent groups each receive every message (fan-out)", async () => {
    const storeA = new NutritionStore();
    const storeB = new NutritionStore();
    const managerA = newManager(`it-fan-a-${Date.now()}`, storeA);
    const managerB = newManager(`it-fan-b-${Date.now()}`, storeB);
    await managerA.subscribe(TOPIC);
    await managerB.subscribe(TOPIC);

    const event = buildEvent({
      producer: "integration",
      payload: { food: "chicken", caloriesKcal: 300, proteinG: 33.3 },
    });
    await sendWithRetry({ topic: TOPIC, messages: [{ value: JSON.stringify(event) }] });

    const both = await waitFor(
      () =>
        storeA.snapshot()[TOPIC]?.eventId === event.eventId &&
        storeB.snapshot()[TOPIC]?.eventId === event.eventId,
    );

    await managerA.shutdown();
    await managerB.shutdown();
    assert.ok(both, "pub/sub fan-out failed: both subscribers must get the message");
  });

  test("the publisher emits contract-valid events through a real producer", async () => {
    const store = new NutritionStore();
    const manager = newManager(`it-pub-${Date.now()}`, store);
    await manager.subscribe(TOPIC);

    // The synthetic source is keyed by food name while this test uses a
    // uniquely-suffixed topic, so the payload is built for "chicken" and
    // produced onto the test topic explicitly.
    await sendWithRetry({
      topic: TOPIC,
      messages: [
        {
          value: JSON.stringify(
            buildEvent({
              producer: "it-publisher",
              payload: await new SyntheticNutritionSource().fetch("chicken"),
            }),
          ),
        },
      ],
    });

    const arrived = await waitFor(() => Boolean(store.snapshot()[TOPIC]));
    assert.ok(arrived, "published event never reached the subscriber");

    // Snapshot BEFORE shutting down: shutdown unsubscribes, and unsubscribing
    // deliberately forgets that topic's data.
    const stored = store.snapshot()[TOPIC];
    await manager.shutdown();

    assert.equal(stored.food, "chicken");
    assert.ok(stored.aggregates.sampleCount >= 1);
  });

  test("messages with the same key land on the same partition, preserving order", async () => {
    const consumer = kafka.consumer({ groupId: `it-partition-${Date.now()}` });
    await consumer.connect();
    // Read from the beginning and filter on a run-unique key. Reading from the
    // latest offset would race the group rebalance: the assignment fixes the
    // start offset, and anything produced before that lands is missed.
    await consumer.subscribe({ topic: TOPIC, fromBeginning: true });

    const orderKey = `orderkey-${Date.now()}`;
    const seen = [];
    const order = [];
    await runAndAwaitAssignment(consumer, async ({ partition, message }) => {
      if (message.key?.toString() !== orderKey) return;
      seen.push(partition);
      order.push(JSON.parse(message.value.toString("utf-8")).payload.caloriesKcal);
    });

    for (let i = 0; i < 6; i += 1) {
      const event = buildEvent({
        producer: "it",
        payload: { food: "chicken", caloriesKcal: 200 + i, proteinG: 20 + i },
      });
      await sendWithRetry({
        topic: TOPIC,
        messages: [{ key: orderKey, value: JSON.stringify(event) }],
      });
    }

    const got = await waitFor(() => seen.length >= 6);
    await consumer.disconnect();

    assert.ok(got, "did not observe all keyed messages");
    assert.equal(new Set(seen).size, 1, "same key must map to exactly one partition");
    assert.deepEqual(
      order.slice(0, 6),
      [200, 201, 202, 203, 204, 205],
      "messages sharing a key must be delivered in production order",
    );
  });

  test("every event the publisher builds satisfies the shared contract", async () => {
    const source = new SyntheticNutritionSource();
    for (const food of ["chicken", "fish", "beef", "pork"]) {
      const event = buildEvent({ producer: "it", payload: await source.fetch(food) });
      const { valid, errors } = validateEvent(event);
      assert.equal(valid, true, `${food}: ${errors.join("; ")}`);
    }
  });
});
