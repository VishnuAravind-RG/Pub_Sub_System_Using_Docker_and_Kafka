/** Minimal in-memory doubles so the manager can be tested without a broker. */

export function createFakeKafka() {
  const consumers = [];

  const kafka = {
    consumer({ groupId }) {
      const consumer = {
        groupId,
        connected: false,
        disconnected: false,
        subscribedTopic: null,
        handler: null,
        async connect() {
          this.connected = true;
        },
        async subscribe({ topic }) {
          this.subscribedTopic = topic;
        },
        async run({ eachMessage }) {
          this.handler = eachMessage;
        },
        async disconnect() {
          this.connected = false;
          this.disconnected = true;
        },
      };
      consumers.push(consumer);
      return consumer;
    },
  };

  return {
    kafka,
    consumers,
    /** Consumers created but never disconnected — i.e. leaked. */
    liveConsumers: () => consumers.filter((c) => !c.disconnected),
  };
}

export function createFakeMetrics() {
  const counters = {};
  const bump = (name) => (labels = {}) => {
    const key = `${name}:${JSON.stringify(labels)}`;
    counters[key] = (counters[key] ?? 0) + 1;
  };
  return {
    counters,
    gaugeValue: null,
    messagesConsumed: { inc: bump("consumed") },
    messagesFailed: { inc: bump("failed") },
    deadLettered: { inc: bump("dlq") },
    endToEndLatency: { observe: () => {} },
    activeSubscriptions: {
      set(value) {
        this.value = value;
      },
      value: 0,
    },
  };
}

export const silentLogger = {
  info: () => {},
  warn: () => {},
  error: () => {},
  debug: () => {},
  fatal: () => {},
};

export function createFakeStore() {
  const recorded = [];
  const forgotten = [];
  return {
    recorded,
    forgotten,
    record: (topic, event) => recorded.push({ topic, event }),
    forget: (topic) => forgotten.push(topic),
  };
}

export function createFakeDlqProducer() {
  const sent = [];
  return { sent, send: async (msg) => sent.push(msg) };
}

export function encodeMessage(value) {
  return { value: Buffer.from(typeof value === "string" ? value : JSON.stringify(value)), offset: "0" };
}
