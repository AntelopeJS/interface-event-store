import type { EventScalar, JsonValue } from "./value";

export function isString(value: unknown): value is string {
  return typeof value === "string";
}

export function isFiniteNumber(value: unknown): value is number {
  return typeof value === "number" && Number.isFinite(value);
}

export function isBoolean(value: unknown): value is boolean {
  return typeof value === "boolean";
}

export function isValidDate(value: unknown): value is Date {
  return value instanceof Date && !Number.isNaN(value.getTime());
}

export function isScalar(value: unknown): value is EventScalar {
  return (
    isString(value) ||
    isFiniteNumber(value) ||
    isBoolean(value) ||
    isValidDate(value)
  );
}

/** The value of a `json` field, as JSON writes it: nothing shared with the caller. */
export function jsonCopyOf(value: NonNullable<unknown>): JsonValue {
  // SAFETY: JSON.parse returns the value of a JSON text, which JsonValue describes; TypeScript types it any.
  return JSON.parse(JSON.stringify(value)) as JsonValue;
}
