import { Kafka, logLevel as kafkaLogLevel } from "kafkajs";
import { TOPICS, DEAD_LETTER_TOPIC, createLogger, withRetry } from "@pubsub/shared";

/**
 * One-shot job that provisions the topic layout, then exits.
 *
 * The original version slept 60s and hoped Kafka was up. This polls for
 * readiness instead, and reconciles rather than blindly creating: existing
 * topics are left alone, so re-running is safe (important because compose
 * re-runs it on every `up`).
 */
const logger = createLogger("topic-init");

const brokers = (process.env.KAFKA_BROKERS ?? "kafka-1:9092")
  .split(",")
  .map((b) => b.trim())
  .filter(Boolean);

const replicationFactor = Number.parseInt(process.env.REPLICATION_FACTOR ?? "3", 10);

const kafka = new Kafka({
  clientId: "topic-init",
  brokers,
  logLevel: kafkaLogLevel.ERROR,
  retry: { initialRetryTime: 500, retries: 12 },
});

const admin = kafka.admin();

async function main() {
  await withRetry(() => admin.connect(), {
    attempts: 20,
    baseDelayMs: 1000,
    maxDelayMs: 10_000,
    onRetry: ({ attempt, error }) =>
      logger.warn({ attempt, err: error.message }, "Waiting for Kafka to accept admin connections"),
  });

  const cluster = await admin.describeCluster();
  logger.info({ brokers: cluster.brokers.length }, "Connected to Kafka cluster");

  // Can't replicate onto more brokers than exist — clamp so a single-broker
  // dev cluster works with the same code path as the 3-broker one.
  const effectiveRf = Math.min(replicationFactor, cluster.brokers.length);
  if (effectiveRf !== replicationFactor) {
    logger.warn(
      { requested: replicationFactor, effective: effectiveRf },
      "Clamping replication factor to available broker count",
    );
  }

  const desired = [
    ...TOPICS,
    { name: DEAD_LETTER_TOPIC, partitions: 1, replicationFactor: effectiveRf },
  ];

  // Immediately after creation, metadata has not yet propagated to every
  // broker, so a follow-up request can transiently hit one that does not yet
  // host the new partition. That is expected and retryable — reconcile in a
  // retry loop rather than failing the job and relying on a container restart.
  await withRetry(
    async () => {
      const existing = new Set(await admin.listTopics());
      const missing = desired.filter((t) => !existing.has(t.name));

      if (missing.length === 0) {
        logger.info({ topics: desired.map((t) => t.name) }, "All topics present");
        return;
      }

      await admin.createTopics({
        waitForLeaders: true,
        topics: missing.map((t) => ({
          topic: t.name,
          numPartitions: t.partitions,
          replicationFactor: Math.min(t.replicationFactor ?? effectiveRf, cluster.brokers.length),
        })),
      });

      logger.info({ created: missing.map((t) => t.name) }, "Topics provisioned");
    },
    {
      attempts: 8,
      baseDelayMs: 1000,
      maxDelayMs: 8000,
      onRetry: ({ attempt, error }) =>
        logger.warn({ attempt, err: error.message }, "Retrying topic reconciliation"),
    },
  );
}

main()
  .then(() => admin.disconnect())
  .then(() => {
    logger.info("topic-init complete");
    process.exit(0);
  })
  .catch(async (error) => {
    logger.fatal({ err: error }, "Topic provisioning failed");
    await admin.disconnect().catch(() => {});
    process.exit(1);
  });
