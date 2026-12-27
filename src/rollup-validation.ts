import {
  isFiniteNumber,
  isName,
  isScalar,
  isString,
  isValidDate,
} from "./kinds";
import type {
  EventRollupRequest,
  EventRollupSelection,
  KeptRollupRow,
} from "./provider";
import type { EventDirection, EventFigure } from "./query";
import { bucketStartOf } from "./retention";
import type { EventAverage, EventRollupInterval } from "./rollup-query";
import type {
  EventFigureSchema,
  EventRollupSchema,
  EventStreamDefinition,
} from "./schema";
import type { EventScalar } from "./value";
import {
  checkBounds,
  checkCondition,
  checkCount,
  checkDirection,
  fieldAt,
  measureRequestOf,
  OPERANDS,
  refuse,
} from "./validation";

const START = "start";
const BUCKETS = new Map<EventRollupInterval, number>([
  ["hour", 3_600_000],
  ["day", 86_400_000],
]);

function figureSchemaOf(
  definition: EventStreamDefinition,
  figure: EventFigure<string>,
): EventFigureSchema {
  if (isString(figure) || !("count" in figure)) {
    const { as: _as, ...measure } = measureRequestOf(definition, "", figure);
    return measure;
  }
  for (const condition of figure.count) {
    checkCondition(
      definition,
      condition,
      (field) => fieldAt(definition, field).type,
    );
  }
  return { op: "count", where: figure.count };
}

export function rollupSchemaOf(
  definition: EventStreamDefinition,
  {
    every,
    groupBy,
    figures,
  }: {
    every: EventRollupInterval;
    groupBy: Readonly<Record<string, string>>;
    figures: Readonly<Record<string, EventFigure<string>>>;
  },
): EventRollupSchema {
  const everyMs = BUCKETS.get(every);
  if (everyMs === undefined) {
    refuse(definition, "the buckets of a rollup last an hour or a day");
  }
  for (const path of Object.values(groupBy)) {
    fieldAt(definition, path);
    if (path === "_id" || path === definition.timeField) {
      refuse(definition, `a rollup cannot group on ${path}`);
    }
  }
  const names = [START, ...Object.keys(groupBy), ...Object.keys(figures)];
  if (!names.every(isName) || new Set(names).size < names.length) {
    refuse(
      definition,
      "a rollup names each group and figure once, with letters, digits and underscores, and never start",
    );
  }
  if (Object.keys(figures).length === 0) {
    refuse(definition, "a rollup needs a figure");
  }
  return {
    everyMs,
    groups: { ...groupBy },
    figures: Object.fromEntries(
      Object.entries(figures).map(([name, figure]) => [
        name,
        figureSchemaOf(definition, figure),
      ]),
    ),
  };
}

export function rollupSelectionOf(
  definition: EventStreamDefinition,
  { groups }: EventRollupSchema,
  selection: EventRollupSelection,
): EventRollupSelection {
  checkBounds(definition, selection);
  const paths = new Map(Object.entries(groups));
  for (const condition of selection.filter) {
    checkCondition(definition, condition, (name) => {
      const path = paths.get(name);
      return path === undefined
        ? refuse(definition, `${name} is not a group of the rollup`)
        : fieldAt(definition, path).type;
    });
  }
  return selection;
}

export function rollupRequestOf(
  definition: EventStreamDefinition,
  { groups, figures }: EventRollupSchema,
  query: {
    groupBy?: readonly string[];
    sort?: { field: string; direction: EventDirection };
    limit?: number;
  },
): EventRollupRequest {
  const splits = [START, ...Object.keys(groups)];
  const { groupBy = splits, sort, limit } = query;
  if (new Set(groupBy).size < groupBy.length) {
    refuse(definition, "groupBy names each group once");
  }
  for (const name of groupBy) {
    if (!splits.includes(name)) {
      refuse(definition, `${name} is not a group of the rollup`);
    }
  }
  if (sort) {
    checkDirection(definition, sort.direction);
    if (!groupBy.includes(sort.field) && !Object.hasOwn(figures, sort.field)) {
      refuse(
        definition,
        `${sort.field} is neither a figure of the rollup nor in groupBy`,
      );
    }
  }
  if (limit !== undefined) checkCount(definition, "limit", limit, 1);
  const direction = sort?.direction ?? "asc";
  const sorted = new Set([...(sort ? [sort.field] : []), ...groupBy]);
  return {
    groupBy,
    order: [...sorted].map((field) => ({ field, direction })),
    limit,
  };
}

type RestoredValue = EventScalar | EventAverage | null | undefined;

function isCount(value: NonNullable<RestoredValue>): value is number {
  return isFiniteNumber(value) && Number.isInteger(value) && value >= 0;
}

function isAverage(value: NonNullable<RestoredValue>): value is EventAverage {
  return (
    !isScalar(value) &&
    isFiniteNumber(value.sum) &&
    isCount(value.count) &&
    (value.count > 0 || value.sum === 0)
  );
}

function isFigure(
  definition: EventStreamDefinition,
  figure: EventFigureSchema,
  value: NonNullable<RestoredValue>,
): value is number | Date | EventAverage {
  if (figure.op === "count") return isCount(value);
  if (figure.op === "avg") return isAverage(value);
  if (figure.op === "min" || figure.op === "max") {
    return fieldAt(definition, figure.path).type === "date"
      ? isValidDate(value)
      : isFiniteNumber(value);
  }
  return isFiniteNumber(value);
}

export type RestoredRow = Readonly<Record<string, RestoredValue>> & {
  readonly start: Date;
};

function keptRowOf(
  definition: EventStreamDefinition,
  { groups, figures, everyMs }: EventRollupSchema,
  row: RestoredRow,
): KeptRollupRow {
  const { start, ...values } = row;
  if (
    !isValidDate(start) ||
    bucketStartOf(start, everyMs).getTime() !== start.getTime()
  ) {
    refuse(definition, "a restored row needs the start of a bucket, in UTC");
  }
  if (start.getTime() + everyMs > Date.now()) {
    refuse(definition, "a bucket can be restored once it has ended");
  }
  const kept: KeptRollupRow = { start, groups: {}, figures: {} };
  for (const [name, path] of Object.entries(groups)) {
    const value = Object.hasOwn(values, name) ? values[name] : undefined;
    const { type } = fieldAt(definition, path);
    if (value !== null && !(isScalar(value) && OPERANDS[type](value))) {
      refuse(definition, `the group ${name} must be null or hold a ${type}`);
    }
    kept.groups[name] = value;
  }
  for (const [name, value] of Object.entries(values)) {
    if (Object.hasOwn(groups, name) || value === undefined) continue;
    if (!Object.hasOwn(figures, name)) {
      refuse(definition, `the rollup has no ${name}`);
    }
    if (value !== null && !isFigure(definition, figures[name], value)) {
      refuse(definition, `${name} is not a value of the figure ${name}`);
    }
    kept.figures[name] = value;
  }
  return kept;
}

export function keptRowsOf(
  definition: EventStreamDefinition,
  rollup: EventRollupSchema,
  rows: readonly RestoredRow[],
): KeptRollupRow[] {
  const kept = rows.map((row) => keptRowOf(definition, rollup, row));
  const names = Object.keys(rollup.groups);
  const keys = kept.map(({ start, groups }) =>
    JSON.stringify([start, ...names.map((name) => groups[name])]),
  );
  if (new Set(keys).size < keys.length) {
    refuse(
      definition,
      "two restored rows have the same bucket and groups: add them up first",
    );
  }
  return kept;
}
