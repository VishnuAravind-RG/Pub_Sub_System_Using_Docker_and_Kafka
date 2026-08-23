import { TOPIC_NAMES } from "@pubsub/shared";

export function loadConfig(env = process.env) {
  const topics = (env.TOPICS ?? "")
    .split(",")
    .map((t) => t.trim().toLowerCase())
    .filter(Boolean);

  if (topics.length === 0) {
    throw new Error("TOPICS must list at least one topic to publish, e.g. TOPICS=chicken,fish");
  }
  const unknown = topics.filter((t) => !TOPIC_NAMES.includes(t));
  if (unknown.length > 0) {
    throw new Error(`Unknown topics: ${unknown.join(", ")}. Known: ${TOPIC_NAMES.join(", ")}`);
  }

  const brokers = (env.KAFKA_BROKERS ?? "kafka-1:9092")
    .split(",")
    .map((b) => b.trim())
    .filter(Boolean);
  if (brokers.length === 0) throw new Error("KAFKA_BROKERS must list at least one broker");

  const intervalMs = Number.parseInt(env.PUBLISH_INTERVAL_MS ?? "5000", 10);
  if (!Number.isInteger(intervalMs) || intervalMs < 250) {
    throw new Error(`PUBLISH_INTERVAL_MS must be an integer >= 250, got "${env.PUBLISH_INTERVAL_MS}"`);
  }

  const apiKey = env.RAPIDAPI_KEY?.trim() || null;

  return {
    name: env.PUBLISHER_NAME || env.HOSTNAME || "publisher",
    topics,
    brokers,
    intervalMs,
    apiKey,
    // Without a key we fall back to a deterministic generator so the pipeline
    // still runs end to end. Set USE_SYNTHETIC_DATA=false to force real calls.
    useSynthetic: env.USE_SYNTHETIC_DATA === "true" || (!apiKey && env.USE_SYNTHETIC_DATA !== "false"),
    port: Number.parseInt(env.PORT ?? "3000", 10),
    clientId: env.KAFKA_CLIENT_ID || "publisher",
  };
}
