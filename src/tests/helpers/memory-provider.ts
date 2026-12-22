import {
  CheckStreamEvolution,
  type EventAggregateRow,
  type EventCondition,
  type EventGroupRequest,
  type EventMeasureRequest,
  type EventAggregateRequest,
  type EventPageRequest,
  type EventPartition,
  type EventScalar,
  type EventSelection,
  type EventStoreProvider,
  type EventStreamDefinition,
  type EventValue,
  type JsonValue,
  type StoredEvent,
} from "../../index";
import { isFiniteNumber, isScalar, isString, isValidDate } from "../../kinds";

const VISIBLE_AFTER_MS = 5;

type Found = EventValue | undefined;

interface Row {
  tenantId?: string;
  event: StoredEvent;
}

interface Table {
  stored: EventStreamDefinition;
  declared?: EventStreamDefinition;
  refusal?: unknown;
  rows: Map<string, Row>;
}

function isJsonObject(value: Found): value is Record<string, JsonValue> {
  return typeof value === "object" && value !== null && !isValidDate(value);
}

function valueAt(event: StoredEvent, path: string): Found {
  const [root, ...keys] = path.split(".");
  let value: Found = Object.hasOwn(event, root) ? event[root] : undefined;
  for (const key of keys) {
    value =
      isJsonObject(value) && Object.hasOwn(value, key) ? value[key] : undefined;
  }
  return value ?? undefined;
}

function isSameKind(left: Found, right: Found): boolean {
  return [isString, isFiniteNumber, isValidDate].some(
    (isKind) => isKind(left) && isKind(right),
  );
}

/** Negative, zero or positive as `left` sorts before, with or after `right`. */
function compare(left: Found, right: Found): number {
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

function meets(event: StoredEvent, condition: EventCondition): boolean {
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

function groupValueOf(
  event: StoredEvent,
  group: EventGroupRequest,
  timeField: string,
): EventScalar | null {
  if ("path" in group) {
    const value = valueAt(event, group.path);
    return isScalar(value) ? value : null;
  }
  const origin = group.origin.getTime();
  const elapsed = Number(valueAt(event, timeField)) - origin;
  return new Date(origin + Math.floor(elapsed / group.everyMs) * group.everyMs);
}

function figureOf(
  events: readonly StoredEvent[],
  measure: EventMeasureRequest,
): EventScalar | null {
  if (measure.op === "count") return events.length;
  const values = events
    .map((event) => valueAt(event, measure.path))
    .filter((value) => isFiniteNumber(value) || isValidDate(value))
    .sort(compare);
  if (measure.op === "min") return values[0] ?? null;
  if (measure.op === "max") return values.at(-1) ?? null;
  const sum = values.reduce<number>((total, value) => total + Number(value), 0);
  if (measure.op === "sum") return sum;
  return values.length > 0 ? sum / values.length : null;
}

function aggregated(
  events: readonly StoredEvent[],
  { groups, measures }: EventAggregateRequest,
  timeField: string,
): EventAggregateRow[] {
  const valuesOf = (event: StoredEvent) =>
    groups.map((group) => groupValueOf(event, group, timeField));
  const members = new Map<string, StoredEvent[]>();
  if (groups.length === 0) members.set(JSON.stringify([]), []);
  for (const event of events) {
    const key = JSON.stringify(valuesOf(event));
    members.set(key, [...(members.get(key) ?? []), event]);
  }
  return [...members.values()].map((grouped) => {
    const values = grouped.slice(0, 1).flatMap(valuesOf);
    return Object.fromEntries([
      ...groups.map(({ as }, index) => [as, values[index]] as const),
      ...measures.map(
        (measure) => [measure.as, figureOf(grouped, measure)] as const,
      ),
    ]);
  });
}

function orderOf(
  { field, direction }: EventPageRequest["sort"],
  timeField: string,
): (left: StoredEvent, right: StoredEvent) => number {
  const sign = direction === "asc" ? 1 : -1;
  return (left, right) =>
    sign *
    ([field, timeField, "_id"]
      .map((path) => compare(valueAt(left, path), valueAt(right, path)))
      .find((difference) => difference !== 0) ?? 0);
}

function pickedFrom(
  event: StoredEvent,
  timeField: string,
  paths: readonly string[] | undefined,
): StoredEvent {
  if (!paths) return structuredClone(event);
  const picked: StoredEvent = {
    _id: event._id,
    [timeField]: valueAt(event, timeField) ?? null,
  };
  for (const path of paths) {
    const value = valueAt(event, path);
    if (value === undefined) continue;
    const [root, ...keys] = path.split(".");
    const leaf = keys.pop();
    if (leaf === undefined || isValidDate(value)) {
      picked[root] = value;
      continue;
    }
    let holder = picked[root];
    if (!isJsonObject(holder)) picked[root] = holder = {};
    for (const key of keys) {
      const next: Found = holder[key];
      holder = isJsonObject(next) ? next : (holder[key] = {});
    }
    holder[leaf] = value;
  }
  return structuredClone(picked);
}

/**
 * The reference provider: it keeps events in memory and does what the contract
 * says, nothing more. An appended event is readable a few milliseconds later,
 * so a caller that counts on reading its own writes fails here too.
 */
export function CreateMemoryProvider(): EventStoreProvider {
  const tables = new Map<string, Table>();

  const tableOf = (stream: string): Table => {
    const table = tables.get(stream);
    if (!table?.declared) throw new Error(`${stream} is not declared`);
    if (table.refusal) throw table.refusal;
    return table;
  };

  const selected = (selection: EventSelection): StoredEvent[] => {
    const { stored, rows } = tableOf(selection.stream);
    return [...rows.values()]
      .filter(({ tenantId, event }) => {
        const time = Number(valueAt(event, stored.timeField));
        return (
          tenantId === selection.tenantId &&
          (!selection.from || time >= selection.from.getTime()) &&
          (!selection.to || time < selection.to.getTime()) &&
          selection.filter.every((condition) => meets(event, condition))
        );
      })
      .map(({ event }) => event);
  };

  return {
    streams: {
      register(name, declared) {
        const known = tables.get(name);
        if (!known) {
          tables.set(name, { stored: declared, declared, rows: new Map() });
          return;
        }
        known.declared = declared;
        known.refusal = undefined;
        try {
          CheckStreamEvolution(known.stored, declared);
          known.stored = declared;
        } catch (refusal) {
          known.refusal = refusal;
        }
      },
      unregister(name) {
        const known = tables.get(name);
        if (known) known.declared = undefined;
      },
    },
    async append({ stream, tenantId }: EventPartition, events) {
      const { rows } = tableOf(stream);
      const batch = structuredClone(events);
      setTimeout(() => {
        for (const event of batch) {
          if (!rows.has(event._id)) rows.set(event._id, { tenantId, event });
        }
      }, VISIBLE_AFTER_MS);
    },
    async read(selection, { sort, after, offset, limit, fields }) {
      const { timeField } = tableOf(selection.stream).stored;
      const order = orderOf(sort, timeField);
      return selected(selection)
        .filter(
          (event) =>
            !after ||
            order(event, { _id: after.id, [timeField]: after.time }) > 0,
        )
        .sort(order)
        .slice(offset, offset + limit)
        .map((event) => pickedFrom(event, timeField, fields));
    },
    async count(selection, limit = Number.POSITIVE_INFINITY) {
      return Math.min(selected(selection).length, limit);
    },
    async aggregate(selection, request) {
      const { timeField } = tableOf(selection.stream).stored;
      return aggregated(selected(selection), request, timeField);
    },
    async purge(selection) {
      const { rows } = tableOf(selection.stream);
      for (const { _id } of selected(selection)) rows.delete(_id);
    },
    async rewrite(selection, set) {
      for (const event of selected(selection)) {
        for (const [field, value] of Object.entries(set)) {
          if (value === null) delete event[field];
          else event[field] = structuredClone(value);
        }
      }
    },
    async listStreams() {
      return [...tables.values()].flatMap(({ declared }) => declared ?? []);
    },
    async listTenants(stream) {
      const { rows } = tableOf(stream);
      return [
        ...new Set(
          [...rows.values()].flatMap(({ tenantId }) => tenantId ?? []),
        ),
      ];
    },
  };
}
