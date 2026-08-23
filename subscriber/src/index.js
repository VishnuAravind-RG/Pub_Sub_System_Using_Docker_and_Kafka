import path from "node:path";
import { fileURLToPath } from "node:url";
import express from "express";
import { Kafka, logLevel as kafkaLogLevel } from "kafkajs";
import {
  createLogger,
  createMetrics,
  registerShutdownHandlers,
  withRetry,
} from "@pubsub/shared";
import { loadConfig } from "./config.js";
import { NutritionStore } from "./store.js";
import { SubscriptionManager } from "./subscription-manager.js";
import { createRoutes, errorHandler } from "./routes.js";

const __dirname = path.dirname(fileURLToPath(import.meta.url));

const config = loadConfig();
const logger = createLogger("subscriber", { subscriber: config.subscriberName });
const metrics = createMetrics("subscriber");

const kafka = new Kafka({
  clientId: `${config.clientId}-${config.subscriberName}`,
  brokers: config.brokers,
  connectionTimeout: config.connectionTimeoutMs,
  logLevel: kafkaLogLevel.WARN,
  retry: { initialRetryTime: 300, retries: 10 },
});

const store = new NutritionStore();
let kafkaReady = false;

// A dedicated producer for dead-lettering messages that fail the contract.
const dlqProducer = kafka.producer({ allowAutoTopicCreation: false });

const manager = new SubscriptionManager({
  kafka,
  groupPrefix: config.subscriberName,
  logger,
  metrics,
  store,
  dlqProducer,
});

const app = express();
app.disable("x-powered-by");
app.use(express.json());
app.use(express.urlencoded({ extended: true }));
app.set("views", path.join(__dirname, "..", "views"));
app.set("view engine", "ejs");

const shutdownState = { shuttingDown: false };
const health = {
  isShuttingDown: () => shutdownState.shuttingDown,
  kafkaConnected: () => kafkaReady,
};

app.use(createRoutes({ manager, store, metrics, config, health }));
app.use(errorHandler(logger));

const server = app.listen(config.port, () => {
  logger.info({ port: config.port, brokers: config.brokers }, "Subscriber listening");
});

const shutdownHandle = registerShutdownHandlers({
  logger,
  tasks: [
    async () => {
      shutdownState.shuttingDown = true;
      // Give load balancers a moment to observe /readyz failing before we
      // stop accepting connections.
      await new Promise((resolve) => setTimeout(resolve, 500));
      await new Promise((resolve) => server.close(resolve));
    },
    () => manager.shutdown(),
    () => dlqProducer.disconnect(),
  ],
});
health.isShuttingDown = shutdownHandle.isShuttingDown;

// Kafka may still be electing leaders when we boot; retry rather than crash.
withRetry(() => dlqProducer.connect(), {
  attempts: 12,
  baseDelayMs: 1000,
  maxDelayMs: 15_000,
  onRetry: ({ attempt, error }) =>
    logger.warn({ attempt, err: error.message }, "Waiting for Kafka"),
})
  .then(() => {
    kafkaReady = true;
    logger.info("Connected to Kafka");
  })
  .catch((error) => {
    logger.error({ err: error }, "Could not reach Kafka after retries");
  });
