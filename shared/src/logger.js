import pino from "pino";

/**
 * Structured JSON logs. In a container the right destination is always stdout —
 * the platform (Docker/Kubernetes/Loki) handles shipping and retention. JSON
 * rather than free text so logs are queryable by field, not by grep.
 */
export function createLogger(service, extra = {}) {
  return pino({
    name: service,
    level: process.env.LOG_LEVEL || "info",
    base: { service, ...extra },
    timestamp: pino.stdTimeFunctions.isoTime,
    redact: {
      paths: ["req.headers.authorization", "*.apiKey", "*.x-rapidapi-key"],
      censor: "[redacted]",
    },
  });
}
