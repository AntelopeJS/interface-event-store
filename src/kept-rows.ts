import { isScalar, valueAt } from "./kinds";
import type { EventRollupSelection, EventSelection } from "./provider";
import type { EventCondition } from "./query";
import { bucketStartOf } from "./retention";
import type { EventStreamSchema } from "./schema";
import type { EventScalar, EventValue } from "./value";

/** Kept rows whose groups change, and the new values. */
export interface EventRollupRewrite {
  /** The kept rows to change. */
  selection: EventRollupSelection;
  /** The new values by group name, `null` for an empty one. */
  set: Record<string, EventScalar | null>;
}

interface RollupGroup {
  name: string;
  isJson: boolean;
}

function groupsProving(
  groups: ReadonlyMap<string, RollupGroup>,
  condition: EventCondition,
): EventCondition | undefined {
  if ("any" in condition) {
    const any = condition.any.flatMap(
      (each) => groupsProving(groups, each) ?? [],
    );
    return any.length > 0 ? { any } : undefined;
  }
  if ("all" in condition) {
    const all = condition.all.flatMap(
      (each) => groupsProving(groups, each) ?? [],
    );
    return all.length === condition.all.length ? { all } : undefined;
  }
  const group = groups.get(condition.field);
  if (!group) return undefined;
  const asksEmpty = condition.op === "eq" && condition.value === null;
  if (asksEmpty && group.isJson) return undefined;
  return { ...condition, field: group.name };
}

/**
 * The kept rows a purge deletes with the events: those whose bucket is whole
 * inside `from` and `to`, and whose groups alone tell that every event they
 * counted met the filter. The events are gone, so nothing else can tell. A
 * filter on a field that no group reads therefore reaches no kept row, unless
 * another condition of an `any` does. Neither does `eq` `null` on a `json`
 * field or a path into one: a group is `null` there for an object or a list too.
 *
 * @param schema The schema stored for the stream, as `CheckStreamEvolution`
 * returned it, so the rollups no longer declared are included
 * @param selection What the purge is about
 */
export function KeptRowsPurged(
  { fields, rollups = {} }: EventStreamSchema,
  { from, to, filter, ...partition }: EventSelection,
): EventRollupSelection[] {
  return Object.entries(rollups).flatMap(([rollup, { groups, everyMs }]) => {
    const byPath = new Map(
      Object.entries(groups).map(([name, path]) => [
        path,
        { name, isJson: fields[path.split(".")[0]].type === "json" },
      ]),
    );
    const proven = groupsProving(byPath, { all: filter });
    if (!proven || !("all" in proven)) return [];
    return {
      ...partition,
      rollup,
      from,
      to: to && bucketStartOf(to, everyMs),
      filter: proven.all,
    };
  });
}

/**
 * The kept rows a rewrite changes with the events, and the values their groups
 * take. It reaches the rows that {@link KeptRowsPurged} names, in the rollups
 * that group on a field of `set`. Two rows may then share a bucket and groups:
 * reads merge them.
 *
 * @param schema The schema stored for the stream, as `CheckStreamEvolution`
 * returned it, so the rollups no longer declared are included
 * @param selection What the rewrite is about
 * @param set The new values by field
 */
export function KeptRowsRewritten(
  schema: EventStreamSchema,
  selection: EventSelection,
  set: Readonly<Record<string, EventValue>>,
): EventRollupRewrite[] {
  const rollups = new Map(Object.entries(schema.rollups ?? {}));
  return KeptRowsPurged(schema, selection).flatMap((reached) => {
    const changed = Object.entries(rollups.get(reached.rollup)?.groups ?? {})
      .filter(([, path]) => Object.hasOwn(set, path.split(".")[0]))
      .map(([name, path]) => {
        const value = valueAt(set, path);
        return [name, isScalar(value) ? value : null] as const;
      });
    return changed.length > 0
      ? { selection: reached, set: Object.fromEntries(changed) }
      : [];
  });
}
