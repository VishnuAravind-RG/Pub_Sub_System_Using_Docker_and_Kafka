import { Registry, Counter, Gauge, Histogram, collectDefaultMetrics } from "prom-client";

/**
 * Prometheus metrics. Counters only ever go up (totals), gauges move both ways
 * (current state), histograms bucket observations so you can ask for p95/p99
 * latency rather than a misleading average.
 */
export function createMetrics(service) {
  const registry = new Registry();
  registry.setDefaultLabels({ service });
  collectDefaultMetrics({ register: registry });

  const metrics = {
    registry,

    messagesProduced: new Counter({
      name: "pubsub_messages_produced_total",
      help: "Messages successfully written to Kafka",
      labelNames: ["topic"],
      registers: [registry],
    }),

    messagesConsumed: new Counter({
      name: "pubsub_messages_consumed_total",
      help: "Messages received and handled from Kafka",
      labelNames: ["topic"],
      registers: [registry],
    }),

    messagesFailed: new Counter({
      name: "pubsub_messages_failed_total",
      help: "Messages that could not be processed",
      labelNames: ["topic", "reason"],
      registers: [registry],
    }),

    deadLettered: new Counter({
      name: "pubsub_dead_lettered_total",
      help: "Messages diverted to the dead-letter topic",
      labelNames: ["topic", "reason"],
      registers: [registry],
    }),

    activeSubscriptions: new Gauge({
      name: "pubsub_active_subscriptions",
      help: "Topics this instance currently holds an open consumer for",
      registers: [registry],
    }),

    upstreamRequestDuration: new Histogram({
      name: "pubsub_upstream_request_duration_seconds",
      help: "Latency of calls to the upstream nutrition API",
      labelNames: ["outcome"],
      buckets: [0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10],
      registers: [registry],
    }),

    endToEndLatency: new Histogram({
      name: "pubsub_end_to_end_latency_seconds",
      help: "Time from producedAt to consumer handling the message",
      labelNames: ["topic"],
      buckets: [0.01, 0.05, 0.1, 0.5, 1, 5, 30, 120],
      registers: [registry],
    }),
  };

  return metrics;
}

/** Express handler exposing the registry in Prometheus text format. */
export function metricsHandler(metrics) {
  return async (_req, res) => {
    res.set("Content-Type", metrics.registry.contentType);
    res.end(await metrics.registry.metrics());
  };
}
