import { test, describe } from "node:test";
import assert from "node:assert/strict";
import { loadConfig } from "../src/config.js";

const base = { TOPICS: "chicken", KAFKA_BROKERS: "kafka-1:9092" };

describe("publisher config", () => {
  test("parses a valid environment", () => {
    const config = loadConfig({ ...base, TOPICS: "chicken,fish", PUBLISH_INTERVAL_MS: "2000" });

    assert.deepEqual(config.topics, ["chicken", "fish"]);
    assert.equal(config.intervalMs, 2000);
  });

  test("rejects an empty topic list rather than starting up idle", () => {
    assert.throws(() => loadConfig({ ...base, TOPICS: "" }), /at least one topic/);
  });

  test("rejects a topic that is not in the shared registry", () => {
    assert.throws(() => loadConfig({ ...base, TOPICS: "chicken,tofu" }), /Unknown topics: tofu/);
  });

  test("rejects an implausibly small publish interval", () => {
    assert.throws(() => loadConfig({ ...base, PUBLISH_INTERVAL_MS: "10" }), />= 250/);
  });

  test("normalises whitespace and casing in the topic list", () => {
    const config = loadConfig({ ...base, TOPICS: " Chicken , FISH " });
    assert.deepEqual(config.topics, ["chicken", "fish"]);
  });

  test("falls back to synthetic data when no API key is present", () => {
    assert.equal(loadConfig(base).useSynthetic, true);
  });

  test("uses the real source when a key is supplied", () => {
    assert.equal(loadConfig({ ...base, RAPIDAPI_KEY: "abc123" }).useSynthetic, false);
  });

  test("an explicit override wins over key detection", () => {
    const config = loadConfig({ ...base, RAPIDAPI_KEY: "abc123", USE_SYNTHETIC_DATA: "true" });
    assert.equal(config.useSynthetic, true);
  });

  test("a blank API key counts as absent", () => {
    assert.equal(loadConfig({ ...base, RAPIDAPI_KEY: "   " }).useSynthetic, true);
  });
});
