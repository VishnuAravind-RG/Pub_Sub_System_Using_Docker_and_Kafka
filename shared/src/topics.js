/**
 * Single source of truth for topic layout. topic-init provisions exactly this,
 * publishers produce to it, and subscribers offer it in the UI — so the three
 * can never silently drift apart.
 */
export const TOPICS = [
  { name: "chicken", partitions: 2, replicationFactor: 3 },
  { name: "fish", partitions: 2, replicationFactor: 3 },
  { name: "beef", partitions: 1, replicationFactor: 3 },
  { name: "pork", partitions: 1, replicationFactor: 3 },
];

/** Messages that fail validation or repeatedly fail handling land here. */
export const DEAD_LETTER_TOPIC = "nutrition.dlq";

export const TOPIC_NAMES = TOPICS.map((t) => t.name);

export function isKnownTopic(name) {
  return TOPIC_NAMES.includes(name);
}
