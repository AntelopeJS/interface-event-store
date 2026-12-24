import type { EventNewestRequest } from "./newest-of-each";
import type {
  EventAggregateRequest,
  EventGroupRequest,
  EventMeasureRequest,
  EventPageRequest,
  EventPartition,
  EventSelection,
} from "./provider";
import type {
  EventCondition,
  EventDirection,
  EventGroup,
  EventInterval,
  EventMatch,
  EventMeasure,
  EventRewrite,
  NewEvent,
} from "./query";
import type {
  EventFieldSchema,
  EventFieldType,
  EventStreamDefinition,
} from "./schema";
import type { EventScalar, EventValue, StoredEvent } from "./value";
import {
  isBoolean,
  isFiniteNumber,
  isNonEmptyString,
  isScalar,
  isString,
  isValidDate,
  jsonCopyOf,
} from "./kinds";

const EVENT_ID = "_id";
const ID_FIELD: EventFieldSchema = { type: "string", filterable: true };
const MS_PER_MINUTE = 60_000;
const INTERVALS = new Map<EventInterval, number>([
  ["minute", MS_PER_MINUTE],
  ["hour", 60 * MS_PER_MINUTE],
  ["day", 24 * 60 * MS_PER_MINUTE],
]);
const EPOCH = new Date(0);

const isJsonOperand = (value: EventValue) =>
  isString(value) || isFiniteNumber(value) || isBoolean(value);

export const OPERANDS: Record<EventFieldType, (value: EventValue) => boolean> =
  {
    string: isString,
    number: isFiniteNumber,
    date: isValidDate,
    boolean: isBoolean,
    json: isJsonOperand,
  };

export function refuse(
  definition: EventStreamDefinition,
  problem: string,
): never {
  throw new TypeError(`Event stream ${definition.name}: ${problem}`);
}

function fieldNamed(
  definition: EventStreamDefinition,
  name: string,
): EventFieldSchema {
  if (Object.hasOwn(definition.fields, name)) return definition.fields[name];
  return refuse(definition, `${name} is not a declared field`);
}

export function fieldAt(
  definition: EventStreamDefinition,
  path: string,
): EventFieldSchema {
  if (path === EVENT_ID) return ID_FIELD;
  const [root, ...nested] = path.split(".");
  const field = fieldNamed(definition, root);
  if (nested.length > 0 && field.type !== "json") {
    refuse(definition, `${path} is not a path into a json field`);
  }
  return field;
}

function filterableAt(
  definition: EventStreamDefinition,
  path: string,
): EventFieldType {
  const { type, filterable } = fieldAt(definition, path);
  if (!filterable) {
    refuse(definition, `${path} is not @Filterable`);
  }
  return type;
}

export function checkCondition(
  definition: EventStreamDefinition,
  condition: EventCondition,
  typeOf: (field: string) => EventFieldType,
): void {
  if ("any" in condition) {
    for (const each of condition.any) checkCondition(definition, each, typeOf);
    return;
  }
  if ("all" in condition) {
    for (const each of condition.all) checkCondition(definition, each, typeOf);
    return;
  }
  const type = typeOf(condition.field);
  if (!acceptsOperand(type, condition)) {
    refuse(
      definition,
      `${condition.op} on the ${type} ${condition.field} cannot take ${JSON.stringify(condition.value)}`,
    );
  }
}

type FieldCondition = Extract<EventCondition, { op: string }>;

function acceptsOperand(
  type: EventFieldType,
  condition: FieldCondition,
): boolean {
  switch (condition.op) {
    case "eq":
    case "ne":
      return condition.value === null || OPERANDS[type](condition.value);
    case "in":
      return condition.value.every(OPERANDS[type]);
    case "contains":
    case "notContains":
      return (
        (type === "string" || type === "json") && isString(condition.value)
      );
    case "lt":
    case "lte":
    case "gt":
    case "gte":
      return OPERANDS[type](condition.value) && !isBoolean(condition.value);
    default:
      return false;
  }
}

export function partitionOf(
  definition: EventStreamDefinition,
  tenantId: string | undefined,
): EventPartition {
  if (definition.scope === "project") {
    if (tenantId !== undefined) {
      refuse(definition, "is project-wide, it takes no workspace");
    }
    return { stream: definition.name };
  }
  if (!isNonEmptyString(tenantId)) {
    refuse(definition, "needs the id of a workspace");
  }
  return { stream: definition.name, tenantId };
}

export function checkBounds(
  definition: EventStreamDefinition,
  { from, to }: { from?: Date; to?: Date },
): void {
  for (const bound of [from, to]) {
    if (bound !== undefined && !isValidDate(bound)) {
      refuse(definition, "from and to must be valid dates");
    }
  }
}

export function selectionOf<E>(
  definition: EventStreamDefinition,
  partition: EventPartition,
  { from, to, filter = [] }: EventMatch<E>,
): EventSelection {
  checkBounds(definition, { from, to });
  for (const condition of filter) {
    checkCondition(definition, condition, (field) =>
      filterableAt(definition, field),
    );
  }
  return { ...partition, from, to, filter };
}

function narrows(condition: EventCondition): boolean {
  if ("any" in condition) return condition.any.every(narrows);
  if ("all" in condition) return condition.all.some(narrows);
  return true;
}

export function narrowSelectionOf<E>(
  definition: EventStreamDefinition,
  partition: EventPartition,
  match: EventMatch<E>,
): EventSelection {
  const selection = selectionOf(definition, partition, match);
  if (!selection.from && !selection.to && !selection.filter.some(narrows)) {
    refuse(definition, "a purge or a rewrite needs from, to or filter");
  }
  return selection;
}

function storedValueOf(
  type: EventFieldType,
  value: NonNullable<unknown> | null,
): EventValue | undefined {
  if (value === null) return null;
  if (type === "json") return jsonCopyOf(value);
  return isScalar(value) && OPERANDS[type](value) ? value : undefined;
}

function* fieldValuesOf(
  definition: EventStreamDefinition,
  entries: readonly [string, unknown][],
): Generator<[string, EventValue]> {
  for (const [name, value] of entries) {
    if (name === EVENT_ID || value === undefined) continue;
    const { type } = fieldNamed(definition, name);
    const stored = storedValueOf(type, value);
    if (stored === undefined) {
      refuse(definition, `${name} must hold a ${type}`);
    }
    yield [name, stored];
  }
}

export function storedEventOf<E extends { _id: string }>(
  definition: EventStreamDefinition,
  id: string,
  event: NewEvent<E>,
): StoredEvent {
  if (!isNonEmptyString(id)) {
    refuse(definition, "_id must be a non-empty string");
  }
  const stored: StoredEvent = { _id: id };
  for (const [name, value] of fieldValuesOf(
    definition,
    Object.entries(event),
  )) {
    if (value !== null) stored[name] = value;
  }
  if (!Object.hasOwn(stored, definition.timeField)) {
    refuse(definition, `an event needs its ${definition.timeField}`);
  }
  return stored;
}

export function rewriteOf<E>(
  definition: EventStreamDefinition,
  set: EventRewrite<E>["set"],
): Record<string, EventValue> {
  const values = Object.fromEntries(
    fieldValuesOf(definition, Object.entries(set)),
  );
  for (const fixed of [EVENT_ID, definition.timeField]) {
    if (Object.hasOwn(set, fixed)) {
      refuse(definition, `${fixed} cannot be rewritten`);
    }
  }
  if (Object.keys(values).length === 0) {
    refuse(definition, "a rewrite needs a field to set");
  }
  return values;
}

export function checkCount(
  definition: EventStreamDefinition,
  name: string,
  value: number,
  least: number,
): void {
  if (!Number.isInteger(value) || value < least) {
    refuse(definition, `${name} must be an integer of ${least} or more`);
  }
}

export function countLimitOf(
  definition: EventStreamDefinition,
  limit: number | undefined,
): number | undefined {
  if (limit !== undefined) checkCount(definition, "limit", limit, 1);
  return limit;
}

export function checkDirection(
  definition: EventStreamDefinition,
  direction: EventDirection,
): void {
  if (direction !== "asc" && direction !== "desc") {
    refuse(definition, "a sort direction is asc or desc");
  }
}

function columnTypeAt(
  definition: EventStreamDefinition,
  field: string,
  refused: string,
): EventFieldType {
  const type = filterableAt(definition, field);
  if (field.includes(".") || type === "json") {
    refuse(definition, `${field} is json, it cannot ${refused}`);
  }
  return type;
}

export function pageRequestOf(
  definition: EventStreamDefinition,
  page: Omit<EventPageRequest, "sort" | "offset"> & {
    sort?: Partial<EventPageRequest["sort"]>;
    offset?: number;
  },
): EventPageRequest {
  const { after, limit, fields, offset = 0 } = page;
  const { field = definition.timeField, direction = "desc" } = page.sort ?? {};
  checkCount(definition, "limit", limit, 1);
  checkCount(definition, "offset", offset, 0);
  checkDirection(definition, direction);
  columnTypeAt(definition, field, "sort");
  if (after && (field !== definition.timeField || offset > 0)) {
    refuse(definition, "after works in time order, without offset");
  }
  if (after && !(isValidDate(after.time) && isNonEmptyString(after.id))) {
    refuse(definition, "after needs a valid time and id");
  }
  for (const path of fields ?? []) fieldAt(definition, path);
  return { sort: { field, direction }, after, offset, limit, fields };
}

export function newestRequestOf(
  definition: EventStreamDefinition,
  query: Omit<EventNewestRequest, "values"> & { values: readonly unknown[] },
): EventNewestRequest {
  const { field, values, limit, fields } = query;
  checkCount(definition, "limit", limit, 1);
  const type = columnTypeAt(definition, field, "split a read");
  const accepted = new Map<string, EventScalar | null>();
  for (const value of values) {
    if (value !== null && !(isScalar(value) && OPERANDS[type](value))) {
      refuse(definition, `each value of ${field} must be a ${type} or null`);
    }
    accepted.set(JSON.stringify(value), value);
  }
  for (const path of fields ?? []) fieldAt(definition, path);
  return {
    field,
    values: [...accepted.values()],
    limit,
    fields: fields && [...new Set([...fields, field])],
  };
}

function groupRequestOf(
  definition: EventStreamDefinition,
  as: string,
  group: EventGroup<string>,
): EventGroupRequest {
  if (isString(group)) {
    fieldAt(definition, group);
    return { as, path: group };
  }
  const { every, origin = EPOCH } = group;
  const everyMs = INTERVALS.get(every) ?? every;
  if (!isFiniteNumber(everyMs)) {
    refuse(definition, "every is minute, hour, day or milliseconds");
  }
  checkCount(definition, "every", everyMs, 1);
  if (!isValidDate(origin)) refuse(definition, "origin must be a valid date");
  return { as, everyMs, origin };
}

function measureOf(
  measure: Exclude<EventMeasure<string>, "count">,
): Extract<EventMeasureRequest, { path: string }> {
  if ("sum" in measure) return { as: "", op: "sum", path: measure.sum };
  if ("avg" in measure) return { as: "", op: "avg", path: measure.avg };
  if ("min" in measure) return { as: "", op: "min", path: measure.min };
  return { as: "", op: "max", path: measure.max };
}

export function measureRequestOf(
  definition: EventStreamDefinition,
  as: string,
  measure: EventMeasure<string>,
): EventMeasureRequest {
  if (measure === "count") return { as, op: "count" };
  const request = { ...measureOf(measure), as };
  const { type } = fieldAt(definition, request.path);
  const isDated =
    type === "date" && (request.op === "min" || request.op === "max");
  if (type !== "number" && type !== "json" && !isDated) {
    refuse(definition, `${request.op} cannot take the ${type} ${request.path}`);
  }
  return request;
}

export function aggregateRequestOf(
  definition: EventStreamDefinition,
  groupBy: Readonly<Record<string, EventGroup<string>>>,
  measures: Readonly<Record<string, EventMeasure<string>>>,
): EventAggregateRequest {
  const request = {
    groups: Object.entries(groupBy).map(([as, group]) =>
      groupRequestOf(definition, as, group),
    ),
    measures: Object.entries(measures).map(([as, measure]) =>
      measureRequestOf(definition, as, measure),
    ),
  };
  const names = [...request.groups, ...request.measures].map(({ as }) => as);
  if (names.length === 0 || new Set(names).size < names.length) {
    refuse(definition, "an aggregate needs names, each used once");
  }
  return request;
}
