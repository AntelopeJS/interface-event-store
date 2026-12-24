import {
  CheckStreamEvolution,
  type EventAggregateRequest,
  type EventAggregateRow,
  type EventGroupRequest,
  type EventMeasureRequest,
  type EventNewestRequest,
  type EventPageRequest,
  type EventPartition,
  type EventScalar,
  type EventSelection,
  type EventStoreProvider,
  type EventStreamDefinition,
  type EventStreamSchema,
  type EventValue,
  type ReadNewestOfEach,
  type StoredEvent,
} from "../../index";
import { isJsonObject, isScalar, isValidDate, valueAt } from "../../kinds";
import { RollupTable } from "./memory-rollup-table";
import { compare, figureValuesOf, meets, sumOf } from "./memory-values";

const VISIBLE_AFTER_MS = 5;

interface Row {
  tenantId?: string;
  event: StoredEvent;
}

interface Table {
  stored: EventStreamSchema;
  declared?: EventStreamDefinition;
  refusal?: unknown;
  rows: Map<string, Row>;
  rollups: RollupTable;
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
  const values = figureValuesOf(events, measure.path);
  if (measure.op === "min") return values[0] ?? null;
  if (measure.op === "max") return values.at(-1) ?? null;
  const sum = sumOf(values);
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
      const next: EventValue | undefined = holder[key];
      holder = isJsonObject(next) ? next : (holder[key] = {});
    }
    holder[leaf] = value;
  }
  return structuredClone(picked);
}

function eventsIn(
  { stored, rows }: Table,
  { tenantId, from, to, filter }: EventSelection,
): StoredEvent[] {
  return [...rows.values()].flatMap((row) => {
    const time = Number(valueAt(row.event, stored.timeField));
    const isSelected =
      row.tenantId === tenantId &&
      (!from || time >= from.getTime()) &&
      (!to || time < to.getTime()) &&
      filter.every((condition) => meets(row.event, condition));
    return isSelected ? row.event : [];
  });
}

function newestOf(
  table: Table,
  selection: EventSelection,
  { field, values, limit, fields }: EventNewestRequest,
): StoredEvent[] {
  const { timeField } = table.stored;
  const newestFirst = orderOf(
    { field: timeField, direction: "desc" },
    timeField,
  );
  const events = eventsIn(table, selection).sort(newestFirst);
  return values.flatMap((value) =>
    events
      .filter((event) => meets(event, { field, op: "eq", value }))
      .slice(0, limit)
      .map((event) => pickedFrom(event, timeField, fields)),
  );
}

interface MemoryProvider extends EventStoreProvider {
  readNewestOfEach: ReadNewestOfEach;
}

export function CreateMemoryProvider(): MemoryProvider {
  const tables = new Map<string, Table>();

  const tableOf = (stream: string): Table => {
    const table = tables.get(stream);
    if (!table?.declared) throw new Error(`${stream} is not declared`);
    if (table.refusal) throw table.refusal;
    return table;
  };

  const selected = (selection: EventSelection): StoredEvent[] =>
    eventsIn(tableOf(selection.stream), selection);

  return {
    streams: {
      register(name, declared) {
        const known = tables.get(name);
        if (!known) {
          const stored = CheckStreamEvolution(undefined, declared);
          const rollups = new RollupTable();
          tables.set(name, { stored, declared, rows: new Map(), rollups });
          return;
        }
        known.declared = declared;
        known.refusal = undefined;
        try {
          known.stored = CheckStreamEvolution(known.stored, declared);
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
    readNewestOfEach: async (selection, request) =>
      newestOf(tableOf(selection.stream), selection, request),
    async count(selection, limit = Number.POSITIVE_INFINITY) {
      return Math.min(selected(selection).length, limit);
    },
    async aggregate(selection, request) {
      const { timeField } = tableOf(selection.stream).stored;
      return aggregated(selected(selection), request, timeField);
    },
    async purge(selection) {
      const { rows, rollups, stored } = tableOf(selection.stream);
      for (const { _id } of selected(selection)) rows.delete(_id);
      rollups.purge(stored, selection);
    },
    async rewrite(selection, set) {
      for (const event of selected(selection)) {
        for (const [field, value] of Object.entries(set)) {
          if (value === null) delete event[field];
          else event[field] = structuredClone(value);
        }
      }
      const { rollups, stored } = tableOf(selection.stream);
      rollups.rewrite(stored, selection, set);
    },
    async listStreams() {
      return [...tables.values()].flatMap(({ declared }) => declared ?? []);
    },
    async listTenants(stream) {
      const { rows, rollups } = tableOf(stream);
      return [
        ...new Set([
          ...[...rows.values()].flatMap(({ tenantId }) => tenantId ?? []),
          ...rollups.tenants(),
        ]),
      ];
    },
    async expireEvents(partition, to) {
      const { rows, rollups, declared } = tableOf(partition.stream);
      const expired = selected({ ...partition, to, filter: [] });
      if (declared) rollups.keep(declared, partition, expired);
      for (const { _id } of expired) rows.delete(_id);
    },
    async readRollup(selection, request) {
      const { rollups, stored } = tableOf(selection.stream);
      const { stream, tenantId } = selection;
      const events = selected({ stream, tenantId, filter: [] });
      return rollups.read(stored, selection, request, events);
    },
    async readKeptRows(selection, limit) {
      const { rollups, stored } = tableOf(selection.stream);
      return structuredClone(rollups.readKept(stored, selection, limit));
    },
    async writeKeptRows(partition, rollup, rows) {
      const { rollups } = tableOf(partition.stream);
      const written = structuredClone(rows);
      setTimeout(() => {
        rollups.writeKept(partition, rollup, written);
      }, VISIBLE_AFTER_MS);
    },
    async purgeKeptRows(selection) {
      tableOf(selection.stream).rollups.purgeKept(selection);
    },
  };
}
