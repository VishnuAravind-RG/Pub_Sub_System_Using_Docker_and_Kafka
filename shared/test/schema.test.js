import { test, describe } from "node:test";
import assert from "node:assert/strict";
import { buildEvent, validateEvent, SCHEMA_VERSION } from "../src/schema.js";

const payload = { food: "chicken", caloriesKcal: 239, proteinG: 27.3, fatG: 13.6 };

describe("event envelope", () => {
  test("buildEvent produces a contract-compliant envelope", () => {
    const event = buildEvent({ producer: "publisher-poultry", payload });
    const { valid, errors } = validateEvent(event);

    assert.equal(valid, true, `expected valid, got: ${errors.join("; ")}`);
    assert.equal(event.schemaVersion, SCHEMA_VERSION);
    assert.equal(event.eventType, "nutrition.reading");
    assert.ok(Date.parse(event.producedAt) > 0, "producedAt must be a parseable timestamp");
  });

  test("every event gets a unique id so consumers can de-duplicate", () => {
    const ids = new Set(
      Array.from({ length: 50 }, () => buildEvent({ producer: "p", payload }).eventId),
    );
    assert.equal(ids.size, 50);
  });
});

describe("contract enforcement", () => {
  test("rejects a missing required payload field", () => {
    const event = buildEvent({ producer: "p", payload: { food: "fish", caloriesKcal: 200 } });
    const { valid, errors } = validateEvent(event);

    assert.equal(valid, false);
    assert.ok(errors.some((e) => e.includes("proteinG")));
  });

  test("rejects physically impossible values", () => {
    const event = buildEvent({
      producer: "p",
      payload: { ...payload, proteinG: 99999 },
    });
    assert.equal(validateEvent(event).valid, false);
  });

  test("rejects negative nutrition values", () => {
    const event = buildEvent({ producer: "p", payload: { ...payload, caloriesKcal: -5 } });
    assert.equal(validateEvent(event).valid, false);
  });

  test("rejects unknown payload fields, catching producer drift", () => {
    const event = buildEvent({ producer: "p", payload: { ...payload, sneakyField: 1 } });
    assert.equal(validateEvent(event).valid, false);
  });

  test("rejects an envelope missing its metadata", () => {
    assert.equal(validateEvent({ payload }).valid, false);
  });

  test("rejects a foreign event type", () => {
    const event = { ...buildEvent({ producer: "p", payload }), eventType: "something.else" };
    assert.equal(validateEvent(event).valid, false);
  });

  test("accepts optional fields being absent", () => {
    const event = buildEvent({
      producer: "p",
      payload: { food: "beef", caloriesKcal: 250, proteinG: 26 },
    });
    assert.equal(validateEvent(event).valid, true);
  });

  test("validation never throws, it reports", () => {
    for (const input of [null, undefined, 42, "string", [], {}]) {
      assert.doesNotThrow(() => validateEvent(input));
    }
  });
});
