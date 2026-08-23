import { test, describe } from "node:test";
import assert from "node:assert/strict";
import { buildEvent } from "@pubsub/shared";
import { NutritionStore } from "../src/store.js";

const event = (overrides = {}) =>
  buildEvent({
    producer: "test",
    payload: { food: "chicken", caloriesKcal: 200, proteinG: 25, ...overrides },
  });

describe("NutritionStore", () => {
  test("keeps the latest reading per topic", () => {
    const store = new NutritionStore();
    store.record("chicken", event({ proteinG: 25 }));
    store.record("chicken", event({ proteinG: 31 }));

    assert.equal(store.snapshot().chicken.proteinG, 31);
  });

  test("tracks topics independently", () => {
    const store = new NutritionStore();
    store.record("chicken", event({ food: "chicken", proteinG: 27 }));
    store.record("fish", event({ food: "fish", proteinG: 22 }));

    const snap = store.snapshot();
    assert.equal(snap.chicken.proteinG, 27);
    assert.equal(snap.fish.proteinG, 22);
  });

  test("forget removes a topic entirely", () => {
    const store = new NutritionStore();
    store.record("chicken", event());
    store.forget("chicken");

    assert.deepEqual(store.snapshot(), {});
    assert.equal(store.aggregates("chicken"), null);
  });

  test("computes running aggregates over the window", () => {
    const store = new NutritionStore();
    store.record("chicken", event({ proteinG: 20, caloriesKcal: 100 }));
    store.record("chicken", event({ proteinG: 30, caloriesKcal: 200 }));

    const agg = store.aggregates("chicken");
    assert.equal(agg.sampleCount, 2);
    assert.equal(agg.avgProteinG, 25);
    assert.equal(agg.avgCaloriesKcal, 150);
    assert.equal(agg.maxProteinG, 30);
  });

  test("the window is bounded so a long-running consumer cannot leak memory", () => {
    const store = new NutritionStore({ windowSize: 5 });
    for (let i = 0; i < 500; i += 1) {
      store.record("chicken", event({ proteinG: i }));
    }

    const agg = store.aggregates("chicken");
    assert.equal(agg.sampleCount, 5, "window must stay capped");
    assert.equal(agg.maxProteinG, 499, "and must hold the most recent values");
  });

  test("aggregates are null for an untouched topic", () => {
    assert.equal(new NutritionStore().aggregates("pork"), null);
  });

  test("snapshot is a plain object safe to serialise", () => {
    const store = new NutritionStore();
    store.record("chicken", event());

    const parsed = JSON.parse(JSON.stringify(store.snapshot()));
    assert.equal(parsed.chicken.food, "chicken");
    assert.ok(parsed.chicken.aggregates);
  });
});
