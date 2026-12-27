import type { EventScalar, EventValue, JsonValue } from "./value";

const NAME = /^[A-Za-z][A-Za-z0-9_]*$/;

export function isName(value: string): boolean {
  return NAME.test(value);
}

export function isString(value: unknown): value is string {
  return typeof value === "string";
}

export function isNonEmptyString(value: unknown): value is string {
  return isString(value) && value !== "";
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

export function isJsonObject(
  value: EventValue | undefined,
): value is Record<string, JsonValue> {
  return (
    typeof value === "object" && value !== null && !(value instanceof Date)
  );
}

export function valueAt(
  fields: Readonly<Record<string, EventValue>>,
  path: string,
): EventValue | undefined {
  const [root, ...keys] = path.split(".");
  let value: EventValue | undefined = Object.hasOwn(fields, root)
    ? fields[root]
    : undefined;
  for (const key of keys) {
    value =
      isJsonObject(value) &&
      Object.prototype.propertyIsEnumerable.call(value, key)
        ? value[key]
        : undefined;
  }
  return value ?? undefined;
}

export function jsonCopyOf(value: NonNullable<unknown>): JsonValue | undefined {
  const text: string | undefined = JSON.stringify(value);
  if (text === undefined) return undefined;
  // SAFETY: JSON.parse returns the value of a JSON text, which JsonValue describes; TypeScript types it any.
  return JSON.parse(text) as JsonValue;
}
