import express from "express";
import { Kafka, logLevel as kafkaLogLevel } from "kafkajs";
import {
  createLogger,
  createMetrics,
  metricsHandler,
  registerShutdownHandlers,
  withRetry,
} from "@pubsub/shared";
import { loadConfig } from "./config.js";
import { NutritionSource, SyntheticNutritionSource } from "./nutrition-source.js";
import { PublishLoop } from "./publish-loop.js";

const config = loadConfig();
const logger = createLogger("publisher", { publisher: config.name });
const metrics = createMetrics("publisher");

const kafka = new Kafka({
  clientId: `${config.clientId}-${config.name}`,
  brokers: config.brokers,
  logLevel: kafkaLogLevel.WARN,
  retry: { initialRetryTime: 300, retries: 10 },
});

const producer = kafka.producer({
  allowAutoTopicCreation: false,
  // Idempotent producer: Kafka de-duplicates retried sends, so a network
  // timeout that hides a successful write can't produce the message twice.
  idempotent: true,
});

const source = config.useSynthetic
  ? new SyntheticNutritionSource()
  : new NutritionSource({ apiKey: config.apiKey, metrics });

const loop = new PublishLoop({ source, producer, config, logger, metrics });

let kafkaReady = false;

const app = express();
app.disable("x-powered-by");
app.get("/healthz", (_req, res) => res.json({ status: "ok", publisher: config.name }));
app.get("/readyz", (_req, res) =>
  kafkaReady
    ? res.json({ status: "ready", topics: config.topics })
    : res.status(503).json({ status: "kafka_unavailable" }),
);
app.get("/metrics", metricsHandler(metrics));

const server = app.listen(config.port, () => {
  logger.info(
    { port: config.port, topics: config.topics, synthetic: config.useSynthetic },
    "Publisher listening",
  );
});

registerShutdownHandlers({
  logger,
  tasks: [
    () => loop.stop(),
    () => new Promise((resolve) => server.close(resolve)),
    () => producer.disconnect(),
  ],
});

// Brokers may still be electing leaders on a cold `compose up`; back off and
// retry instead of crash-looping.
withRetry(() => producer.connect(), {
  attempts: 15,
  baseDelayMs: 1000,
  maxDelayMs: 15_000,
  onRetry: ({ attempt, error }) =>
    logger.warn({ attempt, err: error.message }, "Waiting for Kafka"),
})
  .then(() => {
    kafkaReady = true;
    logger.info({ brokers: config.brokers }, "Connected to Kafka, starting publish loop");
    loop.start();
  })
  .catch((error) => {
    logger.fatal({ err: error }, "Could not reach Kafka; exiting for restart");
    process.exit(1);
  });
