/**
 * Graceful shutdown.
 *
 * On `docker stop` / a Kubernetes rollout the process gets SIGTERM and a grace
 * period before SIGKILL. Without a handler the default is to die instantly,
 * dropping in-flight HTTP requests and leaving Kafka consumer group membership
 * to expire on timeout — which stalls rebalancing for every other consumer in
 * the group. Handling it means closing cleanly and telling Kafka we're leaving.
 */
export function registerShutdownHandlers({ logger, timeoutMs = 10_000, tasks = [] }) {
  let shuttingDown = false;

  async function shutdown(signal) {
    if (shuttingDown) return;
    shuttingDown = true;
    logger.info({ signal }, "Shutdown signal received, draining");

    const forceExit = setTimeout(() => {
      logger.error({ timeoutMs }, "Graceful shutdown timed out, forcing exit");
      process.exit(1);
    }, timeoutMs);
    forceExit.unref();

    const results = await Promise.allSettled(tasks.map((task) => task()));
    for (const result of results) {
      if (result.status === "rejected") {
        logger.error({ err: result.reason }, "Shutdown task failed");
      }
    }

    clearTimeout(forceExit);
    logger.info("Shutdown complete");
    process.exit(0);
  }

  process.on("SIGTERM", () => shutdown("SIGTERM"));
  process.on("SIGINT", () => shutdown("SIGINT"));

  // A rejected promise nobody handled leaves the process in an unknown state.
  // Log it loudly and exit so the orchestrator restarts us clean, rather than
  // limping along in a half-broken state.
  process.on("unhandledRejection", (reason) => {
    logger.fatal({ err: reason }, "Unhandled promise rejection");
    shutdown("unhandledRejection");
  });
  process.on("uncaughtException", (error) => {
    logger.fatal({ err: error }, "Uncaught exception");
    shutdown("uncaughtException");
  });

  return { isShuttingDown: () => shuttingDown };
}
