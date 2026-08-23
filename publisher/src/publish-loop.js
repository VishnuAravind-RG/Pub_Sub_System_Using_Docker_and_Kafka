import { buildEvent, validateEvent, withRetry, PermanentError } from "@pubsub/shared";

/**
 * Periodically pulls a reading for each assigned topic and produces it.
 *
 * Uses a self-rescheduling timer rather than setInterval: setInterval fires on
 * a fixed schedule regardless of whether the previous run finished, so a slow
 * upstream call causes runs to pile up on top of each other. Scheduling the
 * next run only after the current one settles keeps exactly one in flight.
 */
export class PublishLoop {
  #source;
  #producer;
  #config;
  #logger;
  #metrics;
  #timer = null;
  #stopped = false;

  constructor({ source, producer, config, logger, metrics }) {
    this.#source = source;
    this.#producer = producer;
    this.#config = config;
    this.#logger = logger;
    this.#metrics = metrics;
  }

  start() {
    this.#stopped = false;
    this.#scheduleNext(0);
  }

  #scheduleNext(delay) {
    if (this.#stopped) return;
    this.#timer = setTimeout(() => {
      this.#tick()
        .catch((error) => this.#logger.error({ err: error }, "Publish tick failed"))
        .finally(() => this.#scheduleNext(this.#config.intervalMs));
    }, delay);
  }

  async #tick() {
    // Topics are published concurrently, not in sequence. Sequentially, a topic
    // stuck in its retry budget delays every topic behind it (head-of-line
    // blocking) — with two topics and a failing upstream that is seconds of
    // avoidable lag on the healthy one. allSettled so one rejection cannot
    // cancel its siblings.
    await Promise.allSettled(
      this.#config.topics.map(async (topic) => {
        if (this.#stopped) return;
        try {
          await this.#publishOne(topic);
        } catch (error) {
          this.#metrics.messagesFailed.inc({
            topic,
            reason: error instanceof PermanentError ? "permanent" : "transient",
          });
          this.#logger.error({ err: error, topic }, "Failed to publish");
        }
      }),
    );
  }

  async #publishOne(topic) {
    const payload = await withRetry(() => this.#source.fetch(topic), {
      attempts: 4,
      baseDelayMs: 500,
      onRetry: ({ attempt, delay, error }) =>
        this.#logger.warn(
          { topic, attempt, delayMs: Math.round(delay), err: error.message },
          "Retrying upstream fetch",
        ),
    });

    const event = buildEvent({ producer: this.#config.name, payload });

    // Validate before producing. Catching a contract break here keeps the bad
    // message out of the log entirely, rather than making every downstream
    // consumer deal with it.
    const { valid, errors } = validateEvent(event);
    if (!valid) {
      throw new PermanentError(`Refusing to publish invalid event: ${errors.join("; ")}`);
    }

    await this.#producer.send({
      topic,
      messages: [
        {
          // Keying by food name guarantees all readings for one food land on
          // the same partition, so their relative order is preserved.
          key: payload.food,
          value: JSON.stringify(event),
          headers: { schemaVersion: String(event.schemaVersion), producer: this.#config.name },
        },
      ],
    });

    this.#metrics.messagesProduced.inc({ topic });
    this.#logger.info(
      { topic, eventId: event.eventId, proteinG: payload.proteinG },
      "Published reading",
    );
  }

  async stop() {
    this.#stopped = true;
    if (this.#timer) clearTimeout(this.#timer);
    this.#timer = null;
  }
}
