import Ajv from "ajv";

/**
 * Every message on the wire is an envelope: routing/provenance metadata in
 * fixed fields, domain data under `payload`. Consumers can route, trace, and
 * de-duplicate without ever parsing the payload, and the payload can evolve
 * independently of the envelope.
 */
export const SCHEMA_VERSION = 1;

export const nutritionEventSchema = {
  $id: "https://github.com/VishnuAravind-RG/pubsub/nutrition-event.json",
  type: "object",
  required: ["eventId", "eventType", "schemaVersion", "producedAt", "producer", "payload"],
  additionalProperties: false,
  properties: {
    eventId: { type: "string", minLength: 8 },
    eventType: { const: "nutrition.reading" },
    schemaVersion: { type: "integer", minimum: 1 },
    producedAt: { type: "string", minLength: 20 },
    producer: { type: "string", minLength: 1 },
    payload: {
      type: "object",
      required: ["food", "caloriesKcal", "proteinG"],
      additionalProperties: false,
      properties: {
        food: { type: "string", minLength: 1 },
        caloriesKcal: { type: "number", minimum: 0, maximum: 10000 },
        proteinG: { type: "number", minimum: 0, maximum: 1000 },
        fatG: { type: "number", minimum: 0, maximum: 1000 },
        carbohydratesG: { type: "number", minimum: 0, maximum: 1000 },
        servingSizeG: { type: "number", exclusiveMinimum: 0 },
      },
    },
  },
};

const ajv = new Ajv({ allErrors: true, strict: false });
const validateFn = ajv.compile(nutritionEventSchema);

/**
 * Validates a decoded message against the contract.
 * Returns { valid, errors } rather than throwing — callers decide whether a
 * contract violation is fatal or belongs in the dead-letter queue.
 */
export function validateEvent(event) {
  const valid = validateFn(event);
  return {
    valid,
    errors: valid ? [] : validateFn.errors.map((e) => `${e.instancePath || "/"} ${e.message}`),
  };
}

/** Builds a contract-compliant envelope around a nutrition reading. */
export function buildEvent({ producer, payload }) {
  return {
    eventId: globalThis.crypto.randomUUID(),
    eventType: "nutrition.reading",
    schemaVersion: SCHEMA_VERSION,
    producedAt: new Date().toISOString(),
    producer,
    payload,
  };
}

export class SchemaValidationError extends Error {
  constructor(errors) {
    super(`Message failed schema validation: ${errors.join("; ")}`);
    this.name = "SchemaValidationError";
    this.errors = errors;
  }
}
