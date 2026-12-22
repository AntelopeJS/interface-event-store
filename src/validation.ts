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
import type { EventValue, StoredEvent } from "./value";
import {
  isBoolean,
  isFiniteNumber,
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

/** What a condition on a `json` path compares: JSON has no dates. */
const isJsonOperand = (value: EventValue) =>
  isString(value) || isFiniteNumber(value) || isBoolean(value);

const OPERANDS: Record<EventFieldType, (value: EventValue) => boolean> = {
  string: isString,
  number: isFiniteNumber,
  date: isValidDate,
  json: isJsonOperand,
};

function refuse(definition: EventStreamDefinition, problem: string): never {
  throw new TypeError(`Event stream ${definition.name}: ${problem}`);
}

function fieldAt(
  definition: EventStreamDefinition,
  path: string,
): EventFieldSchema {
  if (path === EVENT_ID) return ID_FIELD;
  const [root, ...nested] = path.split(".");
  if (!Object.hasOwn(definition.fields, root)) {
    refuse(definition, `${path} is not a declared field`);
  }
  const field = definition.fields[root];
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

function checkCondition(
  definition: EventStreamDefinition,
  condition: EventCondition,
): void {
  if ("any" in condition) {
    for (const each of condition.any) checkCondition(definition, each);
    return;
  }
  if ("all" in condition) {
    for (const each of condition.all) checkCondition(definition, each);
    return;
  }
  const type = filterableAt(definition, condition.field);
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

/** The partition a module names, refused when it names a workspace wrongly. */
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
  if (!isString(tenantId) || tenantId === "") {
    refuse(definition, "needs the id of a workspace");
  }
  return { stream: definition.name, tenantId };
}

/** The selection a match describes, once its dates and conditions are checked. */
export function selectionOf<E>(
  definition: EventStreamDefinition,
  partition: EventPartition,
  { from, to, filter = [] }: EventMatch<E>,
): EventSelection {
  for (const bound of [from, to]) {
    if (bound !== undefined && !isValidDate(bound)) {
      refuse(definition, "from and to must be valid dates");
    }
  }
  for (const condition of filter) checkCondition(definition, condition);
  return { ...partition, from, to, filter };
}

/** As {@link selectionOf}, refused when nothing narrows it down. */
export function narrowSelectionOf<E>(
  definition: EventStreamDefinition,
  partition: EventPartition,
  match: EventMatch<E>,
): EventSelection {
  const selection = selectionOf(definition, partition, match);
  if (!selection.from && !selection.to && selection.filter.length === 0) {
    refuse(definition, "a purge or a rewrite needs from, to or filter");
  }
  return selection;
}

/** The value to store in each field `entries` sets, `null` for one it empties. */
function* fieldValuesOf(
  definition: EventStreamDefinition,
  entries: readonly [string, unknown][],
): Generator<[string, EventValue]> {
  for (const [name, value] of entries) {
    if (name === EVENT_ID || value === undefined) continue;
    const { type } = fieldAt(definition, name);
    if (value === null) yield [name, null];
    else if (type === "json") yield [name, jsonCopyOf(value)];
    else if (isScalar(value) && OPERANDS[type](value)) yield [name, value];
    else refuse(definition, `${name} must hold a ${type}`);
  }
}

/** The event to store: every field checked, the empty ones left out. */
export function storedEventOf<E extends { _id: string }>(
  definition: EventStreamDefinition,
  id: string,
  event: NewEvent<E>,
): StoredEvent {
  if (!isString(id) || id === "") {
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

/** The new values of a rewrite, once checked. */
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

function checkCount(
  definition: EventStreamDefinition,
  name: string,
  value: number,
  least: number,
): void {
  if (!Number.isInteger(value) || value < least) {
    refuse(definition, `${name} must be an integer of ${least} or more`);
  }
}

/** The limit of a count, once checked. */
export function countLimitOf(
  definition: EventStreamDefinition,
  limit: number | undefined,
): number | undefined {
  if (limit !== undefined) checkCount(definition, "limit", limit, 1);
  return limit;
}

/** The page a query describes, once checked. */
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
  if (direction !== "asc" && direction !== "desc") {
    refuse(definition, "a sort direction is asc or desc");
  }
  if (field.includes(".") || filterableAt(definition, field) === "json") {
    refuse(definition, `${field} is json, it cannot sort`);
  }
  if (after && (field !== definition.timeField || offset > 0)) {
    refuse(definition, "after works in time order, without offset");
  }
  if (after && !isValidDate(after.time)) {
    refuse(definition, "after needs a valid time");
  }
  for (const path of fields ?? []) fieldAt(definition, path);
  return { sort: { field, direction }, after, offset, limit, fields };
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

function measureRequestOf(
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

/** The aggregation a query describes, once checked. */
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
