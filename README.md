# Distributed Pub/Sub System on Apache Kafka

A production-shaped publish/subscribe pipeline: independent publisher services
produce schema-validated events to a three-broker Kafka cluster (KRaft, no
Zookeeper), and horizontally-scaled subscriber services let users subscribe and
unsubscribe to topics at runtime while watching data arrive live.

Built to demonstrate the operational concerns that separate a working demo from
a system you would actually run: contract enforcement, dead-letter handling,
graceful shutdown, health probes, metrics, and tests that run against a real
broker in CI.

```
┌──────────────────┐   ┌──────────────────┐   ┌──────────────────┐
│ publisher-poultry│   │ publisher-seafood│   │ publisher-redmeat│
│    chicken       │   │      fish        │   │   beef, pork     │
└────────┬─────────┘   └────────┬─────────┘   └────────┬─────────┘
         │                      │                      │
         │      schema-validated events (keyed by food)│
         └──────────────┬───────┴──────────────────────┘
                        ▼
        ┌───────────────────────────────────┐
        │   Kafka cluster (KRaft quorum)    │
        │   kafka-1 · kafka-2 · kafka-3     │
        │  topics: chicken fish beef pork   │
        │  + nutrition.dlq (dead letters)   │
        └───────────────┬───────────────────┘
                        │  one consumer group per (instance, topic)
         ┌──────────────┼──────────────┐
         ▼              ▼              ▼
   ┌──────────┐   ┌──────────┐   ┌──────────┐
   │subscriber│   │subscriber│   │subscriber│   ← one image, N replicas
   │   :4000  │   │   :4001  │   │   :4002  │
   └──────────┘   └──────────┘   └──────────┘
         │
         └──► /metrics ──► Prometheus ──► Grafana dashboard
```

## Quick start

Requires Docker Desktop (or Docker Engine + Compose v2). **No API key needed** —
publishers fall back to a deterministic synthetic data source when none is set.

```bash
docker compose up --build -d
```

| What | Where |
|---|---|
| Subscriber UIs | http://localhost:4000, :4001, :4002 |
| Grafana dashboard | http://localhost:3300 (anonymous access) |
| Prometheus | http://localhost:9090 |
| Kafka UI (topics, consumer groups, lag) | http://localhost:8090 |
| Publisher health / metrics | http://localhost:3000/healthz, `/metrics` |

Open a subscriber, click **Subscribe** on a food, and readings appear within a
few seconds. Then watch the same traffic on the Grafana dashboard.

Scale subscribers up (host ports are allocated from the `4000-4009` range):

```bash
docker compose up -d --scale subscriber=8
```

For live data from the real nutrition API instead of the synthetic source, put a
[RapidAPI](https://rapidapi.com/api-ninjas/api/nutrition-by-api-ninjas) key in
`.env` (copy `.env.example`).

```bash
docker compose down -v     # stop and remove volumes
```

## Services

| Service | Role |
|---|---|
| `publisher/` | Fetches a nutrition reading per assigned topic on an interval, wraps it in a versioned event envelope, validates it, produces it. Three compose services run the **same image** with different `TOPICS`. |
| `subscriber/` | Express + EJS UI. Opens a Kafka consumer per subscribed topic, validates every message against the contract, maintains latest-value and rolling-aggregate views. Scaled to N replicas from one definition. |
| `topic-init/` | One-shot idempotent job that provisions the topic layout, then exits. Reconciles rather than blindly creating, so re-running is safe. |
| `shared/` | The message contract (JSON Schema), topic registry, logging, metrics, retry, and shutdown helpers — imported by every service so they cannot drift apart. |

## Design decisions

**Event envelope, not raw payloads.** Every message carries `eventId`,
`eventType`, `schemaVersion`, `producedAt`, and `producer` alongside its
`payload`. Consumers can trace, de-duplicate, and route without parsing domain
data, and the payload can evolve independently of the envelope.

**Contract validated on both sides.** The publisher refuses to emit an invalid
event; the subscriber refuses to trust one. A producer bug surfaces as a
dead-lettered message with the offending field named, rather than as corrupt
state written silently into a store.

**Dead-letter topic.** Malformed JSON and schema violations are diverted to
`nutrition.dlq` with the rejection reason, original topic, and raw bytes
attached. A poison message can never wedge the consumer in a crash loop, and
nothing is lost silently.

**Keyed messages.** Producing with `key = food` guarantees every reading for a
food lands on the same partition, so their relative order is preserved — the
standard way to get per-entity ordering without giving up parallelism.

**Idempotent producer.** A network timeout that hides a successful write would
otherwise cause a retry to duplicate the message; Kafka's idempotent producer
de-duplicates it at the broker.

**Configuration from the environment.** One image per role, configured at run
time. This is what replaced ten copy-pasted folders whose only differences were
a hardcoded name and port. Config is validated once at startup so a
misconfigured container fails immediately rather than half-working.

**Liveness and readiness are separate.** `/healthz` answers "is the process
alive" (restart me if not). `/readyz` answers "should I receive traffic" — it
fails during shutdown and while Kafka is unreachable, so a load balancer drains
the instance before it stops accepting connections.

**Graceful shutdown.** SIGTERM stops the publish loop, drains HTTP, and
disconnects every Kafka consumer so the group rebalances immediately instead of
waiting for a session timeout to expire.

**Retry with full jitter.** Without jitter, every client that failed during one
broker hiccup retries at the same instant and stampedes the recovering service.
Permanent failures (a rejected API key) are typed distinctly and never retried.

## Engineering notes: bugs found and fixed

Behaviours discovered while hardening the original implementation, each now
covered by a regression test.

**Leaked Kafka consumers on unsubscribe.** `unsubscribe` removed a topic from an
array but never disconnected its consumer. Every subscribe/unsubscribe cycle
leaked a live consumer, and re-subscribing added a *second* member to the same
group, forcing a rebalance on every toggle. Reproduced by describing the group
after three cycles — three members, one holding zero partitions. Subscriptions
are now tracked in a map, `unsubscribe` disconnects, and `subscribe` is
idempotent. Covered by both a unit test and an integration test that asserts the
member actually leaves the group.

**Head-of-line blocking across topics.** A publisher owning multiple topics
fetched them sequentially, so a topic exhausting its retry budget delayed every
topic behind it. Found by a test asserting "one failing topic must not stop the
others" — which failed against the original code. Topics are now published
concurrently.

**Express mutating shared state during render.** `res.render("index", food_data)`
passed the live state object as template locals; Express writes `_locals` into
it, which then leaked into the JSON API response.

**Unhandled promise rejections.** Every failed upstream call produced an
unhandled rejection warning and no recovery. Failures are now typed, retried
where retryable, counted as metrics, and surfaced through a shutdown handler.

**Broker startup handled by `setTimeout`.** Provisioning slept 60 seconds and
hoped the cluster was ready. Replaced with health-gated `depends_on` and
connection retry with backoff.

**Dependencies committed to version control.** 11,669 of 11,803 tracked files
were `node_modules`.

## Testing

```bash
npm test               # unit tests — fakes, no broker required
npm run test:integration   # against a real Kafka broker
bash scripts/smoke-test.sh # end-to-end against the running stack
```

Unit tests use in-memory doubles and cover the subscription lifecycle, contract
enforcement, retry semantics, store bounds, and config validation. Integration
tests run against a real broker and cover what fakes cannot: consumer group
membership, partition assignment for keyed messages, pub/sub fan-out across
independent groups, and dead-letter routing.

CI runs unit tests, integration tests against a real Kafka service container,
builds all three images, and finally stands up the whole compose stack and runs
an end-to-end smoke test.

## Observability

Every service exposes Prometheus metrics at `/metrics`:

| Metric | Meaning |
|---|---|
| `pubsub_messages_produced_total` | Messages written to Kafka, by topic |
| `pubsub_messages_consumed_total` | Messages handled, by topic |
| `pubsub_messages_failed_total` | Failures, by topic and reason |
| `pubsub_dead_lettered_total` | Messages diverted to the DLQ |
| `pubsub_active_subscriptions` | Open consumers — the gauge that would have exposed the leak |
| `pubsub_end_to_end_latency_seconds` | Histogram from `producedAt` to handling |
| `pubsub_upstream_request_duration_seconds` | Upstream API latency by outcome |

Prometheus discovers scaled subscriber replicas by DNS, so scaling up or down
requires no config change. The provisioned Grafana dashboard shows throughput,
p50/p95/p99 end-to-end latency, failures by reason, and DLQ volume.

## Project layout

```
├── shared/          contract, topic registry, logging, metrics, retry, shutdown
├── publisher/       fetch → validate → produce loop
├── subscriber/      consumer lifecycle, HTTP API, UI
├── topic-init/      idempotent topic provisioning
├── observability/   Prometheus config, provisioned Grafana dashboard
├── test/            integration tests (real broker)
├── scripts/         end-to-end smoke test
└── .github/         CI pipeline
```
