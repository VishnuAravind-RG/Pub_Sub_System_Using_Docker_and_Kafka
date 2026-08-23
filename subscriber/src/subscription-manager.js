import { validateEvent, DEAD_LETTER_TOPIC } from "@pubsub/shared";

/**
 * Owns the lifecycle of one Kafka consumer per subscribed topic.
 *
 * The original implementation created a consumer on subscribe and simply
 * dropped the topic from an array on unsubscribe — the consumer stayed
 * connected and kept fetching forever. Every subscribe/unsubscribe cycle
 * leaked a consumer, and a re-subscribe added a second consumer to the same
 * group, so the group churned through a rebalance on every toggle.
 *
 * Here every subscription is tracked in a Map, unsubscribe actually
 * disconnects, and subscribe is idempotent (a second call returns the
 * in-flight promise instead of opening a duplicate consumer).
 */
export class SubscriptionManager {
  #kafka;
  #groupPrefix;
  #logger;
  #metrics;
  #store;
  #dlqProducer;
  #subscriptions = new Map();
  #closed = false;

  constructor({ kafka, groupPrefix, logger, metrics, store, dlqProducer }) {
    this.#kafka = kafka;
    this.#groupPrefix = groupPrefix;
    this.#logger = logger;
    this.#metrics = metrics;
    this.#store = store;
    this.#dlqProducer = dlqProducer;
  }

  get topics() {
    return [...this.#subscriptions.keys()];
  }

  isSubscribed(topic) {
    return this.#subscriptions.has(topic);
  }

  async subscribe(topic) {
    if (this.#closed) throw new Error("Manager is shutting down");

    // Idempotent: concurrent or repeated calls join the existing attempt
    // rather than spawning a second consumer in the same group.
    const existing = this.#subscriptions.get(topic);
    if (existing) return existing.ready;

    const consumer = this.#kafka.consumer({
      groupId: `${this.#groupPrefix}_${topic}`,
      // Leave the group promptly on disconnect instead of waiting for the
      // session to time out, so rebalances are fast.
      sessionTimeout: 10_000,
      rebalanceTimeout: 20_000,
    });

    const record = { consumer, ready: null };
    this.#subscriptions.set(topic, record);
    record.ready = this.#start(consumer, topic);

    try {
      await record.ready;
      this.#metrics.activeSubscriptions.set(this.#subscriptions.size);
      this.#logger.info({ topic }, "Subscribed");
    } catch (error) {
      // Failed to start — don't leave a half-open consumer behind.
      this.#subscriptions.delete(topic);
      await consumer.disconnect().catch(() => {});
      this.#metrics.activeSubscriptions.set(this.#subscriptions.size);
      throw error;
    }
    return record.ready;
  }

  async #start(consumer, topic) {
    await consumer.connect();
    await consumer.subscribe({ topic, fromBeginning: true });
    await consumer.run({
      eachMessage: async ({ message, partition }) => {
        await this.#handleMessage({ topic, partition, message });
      },
    });
  }

  async #handleMessage({ topic, partition, message }) {
    const raw = message.value?.toString("utf-8");
    let event;

    try {
      event = JSON.parse(raw);
    } catch {
      await this.#deadLetter({ topic, raw, reason: "malformed_json" });
      return;
    }

    // Contract enforcement at the consumer boundary. A producer bug or an
    // upstream schema change surfaces here as a dead-lettered message rather
    // than as corrupt state silently written into the store.
    const { valid, errors } = validateEvent(event);
    if (!valid) {
      this.#logger.warn({ topic, errors }, "Message violates schema contract");
      await this.#deadLetter({ topic, raw, reason: "schema_violation", errors });
      return;
    }

    const latencySeconds = (Date.now() - Date.parse(event.producedAt)) / 1000;
    if (Number.isFinite(latencySeconds) && latencySeconds >= 0) {
      this.#metrics.endToEndLatency.observe({ topic }, latencySeconds);
    }

    this.#store.record(topic, event);
    this.#metrics.messagesConsumed.inc({ topic });
    this.#logger.debug(
      { topic, partition, offset: message.offset, eventId: event.eventId },
      "Message handled",
    );
  }

  async #deadLetter({ topic, raw, reason, errors = [] }) {
    this.#metrics.messagesFailed.inc({ topic, reason });
    this.#metrics.deadLettered.inc({ topic, reason });

    if (!this.#dlqProducer) return;
    try {
      await this.#dlqProducer.send({
        topic: DEAD_LETTER_TOPIC,
        messages: [
          {
            key: topic,
            value: JSON.stringify({
              originalTopic: topic,
              reason,
              errors,
              rejectedAt: new Date().toISOString(),
              consumer: this.#groupPrefix,
              raw,
            }),
          },
        ],
      });
    } catch (error) {
      this.#logger.error({ err: error, topic }, "Failed to write to dead-letter topic");
    }
  }

  async unsubscribe(topic) {
    const record = this.#subscriptions.get(topic);
    if (!record) return false;

    // Remove from the map first so an interleaved subscribe() opens a fresh
    // consumer rather than handing back the one being torn down.
    this.#subscriptions.delete(topic);
    this.#store.forget(topic);

    try {
      await record.ready.catch(() => {});
      await record.consumer.disconnect();
    } catch (error) {
      this.#logger.error({ err: error, topic }, "Error disconnecting consumer");
    }

    this.#metrics.activeSubscriptions.set(this.#subscriptions.size);
    this.#logger.info({ topic }, "Unsubscribed and consumer disconnected");
    return true;
  }

  /** Disconnects every consumer — called on SIGTERM. */
  async shutdown() {
    this.#closed = true;
    const topics = this.topics;
    await Promise.allSettled(topics.map((topic) => this.unsubscribe(topic)));
    this.#logger.info({ count: topics.length }, "All consumers disconnected");
  }
}
