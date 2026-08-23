/**
 * Configuration comes from the environment (12-factor): one image, many
 * instances, each configured at run time. This is what replaced ten copy-pasted
 * folders whose only differences were a hardcoded name and port.
 *
 * Validated once at startup so a misconfigured container fails immediately and
 * loudly, rather than half-working until it hits the bad value.
 */
export function loadConfig(env = process.env) {
  const port = Number.parseInt(env.PORT ?? "4000", 10);
  if (!Number.isInteger(port) || port <= 0 || port > 65535) {
    throw new Error(`PORT must be a valid port number, got "${env.PORT}"`);
  }

  const brokers = (env.KAFKA_BROKERS ?? "kafka-1:9092")
    .split(",")
    .map((b) => b.trim())
    .filter(Boolean);
  if (brokers.length === 0) {
    throw new Error("KAFKA_BROKERS must list at least one broker");
  }

  return {
    // Defaults to the container hostname, which Docker sets per replica — so
    // scaled instances get distinct consumer groups with no manual config.
    subscriberName: env.SUBSCRIBER_NAME || env.HOSTNAME || "subscriber",
    port,
    brokers,
    clientId: env.KAFKA_CLIENT_ID || "subscriber",
    logLevel: env.LOG_LEVEL || "info",
    connectionTimeoutMs: Number.parseInt(env.KAFKA_CONNECTION_TIMEOUT_MS ?? "5000", 10),
  };
}
