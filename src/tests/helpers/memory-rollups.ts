import type {
  EventAggregateRow,
  EventAverage,
  EventFigureSchema,
  EventRollupRequest,
  EventRollupSchema,
  EventRollupSelection,
  EventScalar,
  KeptRollupRow,
  StoredEvent,
} from "../../index";
import { isScalar, valueAt } from "../../kinds";
import { bucketStartOf } from "../../retention";
import { compare, figureValuesOf, meets, sumOf } from "./memory-values";

type Figure = KeptRollupRow["figures"][string];
type RowIdentity = Pick<KeptRollupRow, "start" | "groups">;

/** The text that two rows of a rollup share when they have the same bucket and groups. */
export function RowKey({ start, groups }: RowIdentity): string {
  const names = Object.keys(groups).sort();
  return JSON.stringify([start, ...names.map((name) => groups[name])]);
}

export function IsSelected(
  { start, groups }: RowIdentity,
  { from, to, filter }: EventRollupSelection,
): boolean {
  return (
    (!from || start >= from) &&
    (!to || start < to) &&
    filter.every((condition) => meets(groups, condition))
  );
}

function gathered<Item>(
  items: readonly Item[],
  keyOf: (item: Item) => string,
): Map<string, Item[]> {
  const members = new Map<string, Item[]>();
  for (const item of items) {
    const key = keyOf(item);
    const known = members.get(key);
    if (known) known.push(item);
    else members.set(key, [item]);
  }
  return members;
}

function counted(
  events: readonly StoredEvent[],
  figure: EventFigureSchema,
): Figure {
  if (figure.op === "count") {
    return events.filter((event) =>
      (figure.where ?? []).every((condition) => meets(event, condition)),
    ).length;
  }
  const values = figureValuesOf(events, figure.path);
  if (figure.op === "min") return values[0] ?? null;
  if (figure.op === "max") return values.at(-1) ?? null;
  const sum = sumOf(values);
  return figure.op === "avg" ? { sum, count: values.length } : sum;
}

/** The rows a rollup counts from events, one per bucket and value of the groups. */
export function CountRows(
  events: readonly StoredEvent[],
  { everyMs, groups, figures }: EventRollupSchema,
  timeField: string,
): KeptRollupRow[] {
  const identityOf = (event: StoredEvent): RowIdentity => ({
    start: bucketStartOf(new Date(Number(valueAt(event, timeField))), everyMs),
    groups: Object.fromEntries(
      Object.entries(groups).map(([name, path]) => {
        const value = valueAt(event, path);
        return [name, isScalar(value) ? value : null];
      }),
    ),
  });
  const members = gathered(events, (event) => RowKey(identityOf(event)));
  return [...members.values()].map((alike) => ({
    ...identityOf(alike[0]),
    figures: Object.fromEntries(
      Object.entries(figures).map(([name, figure]) => [
        name,
        counted(alike, figure),
      ]),
    ),
  }));
}

function isAverage(figure: Figure | undefined): figure is EventAverage {
  return figure !== null && figure !== undefined && !isScalar(figure);
}

function mergedFigure(
  { op }: EventFigureSchema,
  parts: readonly (Figure | undefined)[],
): Figure {
  if (op === "avg") {
    const averages = parts.filter(isAverage);
    return {
      sum: sumOf(averages.map(({ sum }) => sum)),
      count: sumOf(averages.map(({ count }) => count)),
    };
  }
  const values = parts.flatMap((part) =>
    part === null || part === undefined || isAverage(part) ? [] : part,
  );
  if (op === "count" || op === "sum") return sumOf(values);
  const sorted = values.sort(compare);
  return (op === "min" ? sorted[0] : sorted.at(-1)) ?? null;
}

function mergedFigures(
  rows: readonly KeptRollupRow[],
  { figures }: EventRollupSchema,
): KeptRollupRow["figures"] {
  return Object.fromEntries(
    Object.entries(figures).map(([name, figure]) => [
      name,
      mergedFigure(
        figure,
        rows.map((row) => row.figures[name]),
      ),
    ]),
  );
}

/** The rows with those of the same bucket and groups merged into one. */
export function MergeRows(
  rows: readonly KeptRollupRow[],
  rollup: EventRollupSchema,
): KeptRollupRow[] {
  return [...gathered(rows, RowKey).values()].map((alike) => ({
    start: alike[0].start,
    groups: alike[0].groups,
    figures: mergedFigures(alike, rollup),
  }));
}

function readableOf(figure: Figure): EventScalar | null {
  if (!isAverage(figure)) return figure;
  return figure.count > 0 ? figure.sum / figure.count : null;
}

/** The rows as `readRollup` returns them: merged, ordered and bounded. */
export function ReadRows(
  rows: readonly KeptRollupRow[],
  rollup: EventRollupSchema,
  { groupBy, order, limit }: EventRollupRequest,
): EventAggregateRow[] {
  const splitsOf = ({ start, groups }: RowIdentity) =>
    groupBy.map((name) => (name === "start" ? start : groups[name]));
  const members = gathered(rows, (row) => JSON.stringify(splitsOf(row)));
  if (groupBy.length === 0 && members.size === 0) members.set("", []);
  return [...members.values()]
    .map((alike) => {
      const splits = alike.slice(0, 1).flatMap(splitsOf);
      return Object.fromEntries([
        ...groupBy.map((name, index) => [name, splits[index]] as const),
        ...Object.entries(mergedFigures(alike, rollup)).map(
          ([name, figure]) => [name, readableOf(figure)] as const,
        ),
      ]);
    })
    .sort(
      (left, right) =>
        order
          .map(
            ({ field, direction }) =>
              (direction === "asc" ? 1 : -1) *
              compare(left[field] ?? undefined, right[field] ?? undefined),
          )
          .find((difference) => difference !== 0) ?? 0,
    )
    .slice(0, limit);
}
