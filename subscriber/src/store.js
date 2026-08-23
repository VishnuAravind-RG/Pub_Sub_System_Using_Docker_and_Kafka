/**
 * Latest-value-per-topic view, plus a small rolling window used to compute
 * running aggregates.
 *
 * This is a miniature version of what a streaming feature store does: rather
 * than keeping every event forever, hold a bounded window and maintain the
 * derived values a downstream consumer (a dashboard, or a model) would query.
 */
export class NutritionStore {
  #latest = new Map();
  #window = new Map();
  #windowSize;

  constructor({ windowSize = 20 } = {}) {
    this.#windowSize = windowSize;
  }

  record(topic, event) {
    const { payload } = event;
    this.#latest.set(topic, {
      food: payload.food,
      caloriesKcal: payload.caloriesKcal,
      proteinG: payload.proteinG,
      fatG: payload.fatG ?? null,
      carbohydratesG: payload.carbohydratesG ?? null,
      eventId: event.eventId,
      producer: event.producer,
      producedAt: event.producedAt,
      receivedAt: new Date().toISOString(),
    });

    const window = this.#window.get(topic) ?? [];
    window.push({ caloriesKcal: payload.caloriesKcal, proteinG: payload.proteinG });
    // Bounded: an unbounded buffer in a long-running consumer is a slow leak.
    if (window.length > this.#windowSize) window.shift();
    this.#window.set(topic, window);
  }

  forget(topic) {
    this.#latest.delete(topic);
    this.#window.delete(topic);
  }

  /** Running aggregates over the retained window — the "derived feature" view. */
  aggregates(topic) {
    const window = this.#window.get(topic);
    if (!window?.length) return null;

    const mean = (key) => window.reduce((sum, r) => sum + r[key], 0) / window.length;
    return {
      sampleCount: window.length,
      avgCaloriesKcal: Number(mean("caloriesKcal").toFixed(2)),
      avgProteinG: Number(mean("proteinG").toFixed(2)),
      maxProteinG: Math.max(...window.map((r) => r.proteinG)),
    };
  }

  snapshot() {
    const result = {};
    for (const [topic, latest] of this.#latest) {
      result[topic] = { ...latest, aggregates: this.aggregates(topic) };
    }
    return result;
  }
}
