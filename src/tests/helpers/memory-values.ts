import type {
  EventCondition,
  EventScalar,
  EventValue,
  StoredEvent,
} from "../../index";
import { isFiniteNumber, isString, isValidDate, valueAt } from "../../kinds";

type Found = EventValue | undefined;

function isSameKind(left: Found, right: Found): boolean {
  return [isString, isFiniteNumber, isValidDate].some(
    (isKind) => isKind(left) && isKind(right),
  );
}

export function compare(left: Found, right: Found): number {
  if (left === undefined || right === undefined) {
    return Number(left !== undefined) - Number(right !== undefined);
  }
  if (isString(left) && isString(right)) {
    return Number(left > right) - Number(left < right);
  }
  return Number(left) - Number(right);
}

function equals(value: Found, operand: EventScalar | null): boolean {
  if (operand === null) return value === undefined;
  return (
    value === operand ||
    (isSameKind(value, operand) && compare(value, operand) === 0)
  );
}

function contains(value: Found, text: string): boolean {
  return isString(value) && value.toLowerCase().includes(text.toLowerCase());
}

export function meets(
  event: Readonly<Record<string, EventValue>>,
  condition: EventCondition,
): boolean {
  if ("any" in condition) {
    return condition.any.some((each) => meets(event, each));
  }
  if ("all" in condition) {
    return condition.all.every((each) => meets(event, each));
  }
  const value = valueAt(event, condition.field);
  if (condition.op === "eq") return equals(value, condition.value);
  if (condition.op === "ne") return !equals(value, condition.value);
  if (condition.op === "in") {
    return condition.value.some((each) => equals(value, each));
  }
  if (condition.op === "contains") return contains(value, condition.value);
  if (condition.op === "notContains") return !contains(value, condition.value);
  if (!isSameKind(value, condition.value)) return false;
  const order = compare(value, condition.value);
  if (order === 0) return condition.op === "lte" || condition.op === "gte";
  return condition.op.startsWith(order < 0 ? "lt" : "gt");
}

/** What a figure over `path` reads of the events, the smallest first. */
export function figureValuesOf(
  events: readonly StoredEvent[],
  path: string,
): (number | Date)[] {
  return events
    .map((event) => valueAt(event, path))
    .filter((value) => isFiniteNumber(value) || isValidDate(value))
    .sort(compare);
}

export function sumOf(values: readonly (number | Date)[]): number {
  return values.reduce<number>((total, value) => total + Number(value), 0);
}
