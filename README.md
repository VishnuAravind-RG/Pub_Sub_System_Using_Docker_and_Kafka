# Pub/Sub System Using Docker and Kafka

A distributed publish/subscribe demo built on Apache Kafka. Three publisher
services periodically pull nutrition data for a food item from an external
API and publish it to Kafka; ten subscriber web apps let a user
subscribe/unsubscribe to food topics from a browser and watch the data
arrive in near real time.

## Architecture

```
                 +-----------+   +-----------+   +-----------+
                 |  kafka-1  |   |  kafka-2  |   |  kafka-3  |
                 +-----+-----+   +-----+-----+   +-----+-----+
                       |               |               |
                       +-------+-------+-------+-------+
                               |     zookeeper-1
                               |
   topic-handler (creates "fish"/"chicken" on kafka-1,
                  "pork" on kafka-2, "beef" on kafka-3)

  pub1 --produces--> chicken, fish  (kafka-1)
  pub2 --produces--> beef           (kafka-2)
  pub3 --produces--> pork           (kafka-3)

  subscriber1..10 -- each a small Express+EJS app with its own UI.
  Connects to kafka-1 (which, as part of the same cluster/Zookeeper
  ensemble, serves metadata for all three brokers), lets you
  subscribe/unsubscribe to a food topic, and renders the latest
  protein/calories for subscribed topics.
```

All three Kafka brokers share a single Zookeeper instance (`zookeeper-1`),
so they form one logical cluster — a consumer that bootstraps against
`kafka-1` can still read topics that physically live on `kafka-2`/`kafka-3`.

| Service        | Container name | Host port(s)     |
|----------------|-----------------|-------------------|
| zookeeper-1    | -               | 22181             |
| kafka-1        | -               | 19092             |
| kafka-2        | -               | 29092             |
| kafka-3        | -               | 39092             |
| topic-handler  | topichandler    | 3050              |
| pub1           | publisher1      | 3010 (container listens on 3000) |
| pub2           | publisher2      | 3001              |
| pub3           | publisher3      | 3002              |
| subscriber1-10 | subscriber-1..10| 4000-4009         |

> `pub1`'s host port was moved to 3010 because 3000 was already taken by
> another local Docker container on this machine. Change it back to
> `3000:3000` in `docker-compose.yml` if that's not the case for you.

## Prerequisites

- Docker Desktop (or Docker Engine + Compose v2)
- A free RapidAPI key for the [Nutrition by API-Ninjas](https://rapidapi.com/api-ninjas/api/nutrition-by-api-ninjas)
  API (only needed if you want real nutrition data to flow — the system
  wires up and runs without one, publishers will just fail to fetch food
  data and nothing will show in the subscriber tables).

## Running it

```bash
cd DS-proj-2
cp .env.example .env        # then paste your RAPIDAPI_KEY into .env
docker compose up --build
```

Give the brokers ~30-60s to elect leaders before topics/publishers start
working; `topic-handler` and each `pubX` wait a bit on boot before doing
anything (see the `setInterval` guards in their `app.js`/`create_topics.js`).
`topic-handler` is a one-shot job — it creates the four topics
(`fish`, `chicken` on kafka-1; `pork` on kafka-2; `beef` on kafka-3) and
then exits (code 0), so it won't show up in `docker ps` once it's done;
that's expected, not a crash. `pub1/2/3` also have no `GET /` route, so
hitting their root URL in a browser correctly returns 404 — the useful
work happens on a timer in the background, not via HTTP.

Then open a subscriber UI, e.g. http://localhost:4000, click "Subscribe"
on a food, and its protein/calories should populate once a publisher has
sent data for that topic.

To stop everything:

```bash
docker compose down
```

## Known rough edges (inherited from the original project)

- `RAPIDAPI_KEY` used to be hardcoded directly in `pub1/pub2/pub3/app.js`
  and committed to the repo; it's now read from the environment via
  `.env` (gitignored) — see `.env.example`.
- `node_modules` is currently committed to git for every service. A
  `.gitignore` has been added so *new* changes won't re-add it, but the
  already-tracked copies haven't been removed yet.
- `subscriber1/temp.js` is dead code (an earlier, commented-out
  implementation) and isn't wired into the app.
- Each subscriber's `views/index.ejs` hardcodes its own port
  (`localhost:400X`) for its AJAX calls rather than deriving it, so
  copy-pasting a new subscriber requires updating the view too.
- `GET /` in each subscriber used to pass the live, shared `food_data`
  object straight into `res.render`, which Express mutates in place
  (adds a `_locals` key), leaking into the `/get_food_data` JSON
  response. Fixed by passing a shallow copy instead.
- `confluentinc/cp-kafka:latest` / `cp-zookeeper:latest` now resolve to
  a KRaft-only Kafka release that doesn't support the
  `KAFKA_ZOOKEEPER_CONNECT`-style config this compose file uses, so the
  images are now pinned to `7.5.0`. Pin to a newer matching pair (and
  migrate to KRaft) if you want a current Kafka version.
