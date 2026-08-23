import express from "express";
import { TOPIC_NAMES, isKnownTopic, metricsHandler } from "@pubsub/shared";

export function createRoutes({ manager, store, metrics, config, health }) {
  const router = express.Router();

  router.get("/", (_req, res) => {
    res.render("index", {
      subscriberName: config.subscriberName,
      topics: TOPIC_NAMES,
    });
  });

  /** Liveness: is the process up at all? Restart it if this fails. */
  router.get("/healthz", (_req, res) => {
    res.json({ status: "ok", subscriber: config.subscriberName });
  });

  /**
   * Readiness: is it safe to send traffic here? Distinct from liveness — during
   * shutdown we're alive but must stop receiving new requests, so load
   * balancers drain us before the process actually exits.
   */
  router.get("/readyz", (_req, res) => {
    if (health.isShuttingDown()) {
      return res.status(503).json({ status: "shutting_down" });
    }
    if (!health.kafkaConnected()) {
      return res.status(503).json({ status: "kafka_unavailable" });
    }
    return res.json({ status: "ready", subscriptions: manager.topics });
  });

  router.get("/metrics", metricsHandler(metrics));

  router.get("/api/subscriptions", (_req, res) => {
    res.json({ subscriptions: manager.topics, available: TOPIC_NAMES });
  });

  router.get("/api/nutrition", (_req, res) => {
    res.json({ subscriber: config.subscriberName, data: store.snapshot() });
  });

  router.post("/api/subscribe", async (req, res, next) => {
    const topic = req.body?.topic;
    if (!isKnownTopic(topic)) {
      return res.status(400).json({ error: `Unknown topic: ${topic}`, available: TOPIC_NAMES });
    }
    try {
      await manager.subscribe(topic);
      return res.status(202).json({ subscribed: manager.topics });
    } catch (error) {
      return next(error);
    }
  });

  router.post("/api/unsubscribe", async (req, res, next) => {
    const topic = req.body?.topic;
    if (!isKnownTopic(topic)) {
      return res.status(400).json({ error: `Unknown topic: ${topic}`, available: TOPIC_NAMES });
    }
    try {
      const wasSubscribed = await manager.unsubscribe(topic);
      return res.json({ wasSubscribed, subscribed: manager.topics });
    } catch (error) {
      return next(error);
    }
  });

  return router;
}

/** Central error handler — one place that logs and shapes failures. */
export function errorHandler(logger) {
   
  return (err, req, res, _next) => {
    logger.error({ err, path: req.path }, "Request failed");
    res.status(500).json({ error: "Internal server error" });
  };
}
