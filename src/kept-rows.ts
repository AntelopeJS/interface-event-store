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

/** The condition on the groups that is met only when `condition` was, by every event. */
function provenBy(
  names: ReadonlyMap<string, string>,
  condition: EventCondition,
): EventCondition | undefined {
  if ("any" in condition) {
    const any = condition.any.flatMap((each) => provenBy(names, each) ?? []);
    return any.length > 0 ? { any } : undefined;
  }
  if ("all" in condition) {
    const all = condition.all.flatMap((each) => provenBy(names, each) ?? []);
    return all.length === condition.all.length ? { all } : undefined;
  }
  const field = names.get(condition.field);
  return field === undefined ? undefined : { ...condition, field };
}

/**
 * The kept rows a purge deletes with the events: those whose bucket is whole
 * inside `from` and `to`, and whose groups alone tell that every event they
 * counted met the filter. The events are gone, so nothing else can tell. A
 * filter on a field that no group reads therefore reaches no kept row, unless
 * another condition of an `any` does.
 *
 * @param schema The schema stored for the stream, as `CheckStreamEvolution`
 * returned it, so the rollups no longer declared are included
 * @param selection What the purge is about
 */
export function KeptRowsPurged(
  { rollups = {} }: EventStreamSchema,
  { from, to, filter, ...partition }: EventSelection,
): EventRollupSelection[] {
  return Object.entries(rollups).flatMap(([rollup, { groups, everyMs }]) => {
    const names = new Map(
      Object.entries(groups).map(([name, path]) => [path, name]),
    );
    const proven = provenBy(names, { all: filter });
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
