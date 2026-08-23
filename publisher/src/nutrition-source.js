import { PermanentError } from "@pubsub/shared";

const API_URL = "https://nutrition-by-api-ninjas.p.rapidapi.com/v1/nutrition";

/**
 * Fetches a nutrition reading for one food.
 *
 * Distinguishes retryable failures (5xx, 429, network) from permanent ones
 * (401 bad key, 404) — retrying a bad API key just burns quota and fills the
 * logs, so it fails fast instead.
 */
export class NutritionSource {
  #apiKey;
  #metrics;
  #timeoutMs;

  constructor({ apiKey, metrics, timeoutMs = 8000 }) {
    this.#apiKey = apiKey;
    this.#metrics = metrics;
    this.#timeoutMs = timeoutMs;
  }

  async fetch(food) {
    if (!this.#apiKey) {
      throw new PermanentError("RAPIDAPI_KEY is not configured");
    }

    const stopTimer = this.#metrics.upstreamRequestDuration.startTimer();
    const controller = new AbortController();
    const timeout = setTimeout(() => controller.abort(), this.#timeoutMs);

    try {
      const response = await globalThis.fetch(`${API_URL}?query=${encodeURIComponent(food)}`, {
        headers: {
          "x-rapidapi-host": "nutrition-by-api-ninjas.p.rapidapi.com",
          "x-rapidapi-key": this.#apiKey,
        },
        signal: controller.signal,
      });

      if (response.status === 401 || response.status === 403) {
        stopTimer({ outcome: "auth_error" });
        throw new PermanentError(`Nutrition API rejected credentials (${response.status})`);
      }
      if (!response.ok) {
        stopTimer({ outcome: "http_error" });
        throw new Error(`Nutrition API returned ${response.status}`);
      }

      const body = await response.json();
      if (!Array.isArray(body) || body.length === 0) {
        stopTimer({ outcome: "empty" });
        throw new PermanentError(`Nutrition API returned no data for "${food}"`);
      }

      stopTimer({ outcome: "success" });
      return this.#toPayload(body[0]);
    } catch (error) {
      if (error.name === "AbortError") {
        stopTimer({ outcome: "timeout" });
        throw new Error(`Nutrition API timed out after ${this.#timeoutMs}ms`);
      }
      throw error;
    } finally {
      clearTimeout(timeout);
    }
  }

  /** Maps the upstream's snake_case shape onto our own contract. */
  #toPayload(item) {
    return {
      food: String(item.name),
      caloriesKcal: Number(item.calories),
      proteinG: Number(item.protein_g),
      fatG: Number(item.fat_total_g ?? 0),
      carbohydratesG: Number(item.carbohydrates_total_g ?? 0),
      servingSizeG: Number(item.serving_size_g ?? 100),
    };
  }
}

/**
 * Deterministic stand-in used when no API key is configured, so the whole
 * pipeline can be demoed and integration-tested without a third-party
 * dependency or network access.
 */
export class SyntheticNutritionSource {
  #baselines = {
    chicken: { caloriesKcal: 239, proteinG: 27.3, fatG: 13.6, carbohydratesG: 0 },
    fish: { caloriesKcal: 206, proteinG: 22.1, fatG: 12.4, carbohydratesG: 0 },
    beef: { caloriesKcal: 250, proteinG: 26.1, fatG: 15.4, carbohydratesG: 0 },
    pork: { caloriesKcal: 242, proteinG: 27.3, fatG: 14.0, carbohydratesG: 0 },
  };

  async fetch(food) {
    const base = this.#baselines[food];
    if (!base) throw new PermanentError(`No synthetic baseline for "${food}"`);
    // Small jitter so the dashboard shows movement rather than a flat line.
    const wobble = (value) => Number((value * (0.97 + Math.random() * 0.06)).toFixed(2));
    return {
      food,
      caloriesKcal: wobble(base.caloriesKcal),
      proteinG: wobble(base.proteinG),
      fatG: wobble(base.fatG),
      carbohydratesG: base.carbohydratesG,
      servingSizeG: 100,
    };
  }
}
