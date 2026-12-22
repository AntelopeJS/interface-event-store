import { addRollup, type EventClass, streamDefinitionOf } from "./decorators";
import { type EventPartition, internal } from "./provider";
import type { EventFigure, EventPath } from "./query";
import { bucketExpiryOf } from "./retention";
import type {
  EventRollupGroup,
  EventRollupOptions,
  EventRollupQuery,
  EventRollupReading,
  EventRollupRestored,
} from "./rollup-query";
import {
  keptRowsOf,
  rollupRequestOf,
  rollupSchemaOf,
  rollupSelectionOf,
} from "./rollup-validation";
import type {
  EventRollupDefinition,
  EventStreamDefinition,
  EventStreamScope,
} from "./schema";
import { typedRows } from "./typed-rows";
import { partitionOf } from "./validation";

/** What {@link RegisterEventRollup} returns and {@link GetEventRollup} opens. */
export interface EventRollupDeclaration<
  E extends { _id: string },
  Scope extends EventStreamScope,
  Groups,
  Figures,
> {
  /** The class of the events it counts. */
  readonly type: EventClass<E, Scope>;
  /** Its name in the stream. */
  readonly name: string;
  /** What its groups read. */
  readonly groupBy: Groups;
  /** What its figures compute. */
  readonly figures: Figures;
}

/**
 * Declares a rollup of a stream: figures kept per bucket of time and per value
 * of its groups, which outlive the events. Declare it right after the class of
 * the stream, once.
 *
 * On a stream that already holds events, it counts those too. A later
 * declaration may add a figure, which is empty in the rows whose events are
 * gone. One that changes the buckets, a group or a figure, or removes a group or
 * a figure, is refused: every call on the stream then rejects with an
 * {@link IncompatibleStreamError}, and nothing stored changes. Declare the new
 * shape under another name instead. A rollup you no longer declare counts
 * nothing more, and has its rows back once declared again.
 *
 * @param type The class declared with `@RegisterEventStream`
 * @param name Name of the rollup, unique in the stream
 * @param options Buckets, groups, figures and retention
 * @returns What {@link GetEventRollup} opens
 * @throws {TypeError} When the options do not fit the stream
 */
export function RegisterEventRollup<
  E extends { _id: string },
  Scope extends EventStreamScope,
  const Groups extends Record<string, EventRollupGroup<E>>,
  const Figures extends Record<string, EventFigure<EventPath<E>>>,
>(
  type: EventClass<E, Scope>,
  name: string,
  options: EventRollupOptions<E, Groups, Figures>,
): EventRollupDeclaration<E, Scope, Groups, Figures> {
  const { groupBy, figures, retention } = options;
  const schema = rollupSchemaOf(streamDefinitionOf(type), options);
  addRollup(type, name, { ...schema, retention });
  return { type, name, groupBy, figures };
}

/**
 * The figures of one rollup, of one workspace when its stream has workspaces.
 * {@link GetEventRollup} opens it.
 *
 * While the events of a bucket are stored, its figures are what `aggregate`
 * computes over them. So an event sent twice under its `_id` counts once, a late
 * event counts in the bucket of its date, and a purge or a rewrite of events
 * changes the figures as if the events had always been so. Once their retention
 * takes the events, the figures stay as they are: an event dated in such a
 * bucket no longer counts in the groups it had.
 *
 * A figure is right a few seconds after the call that changes it, not at once.
 */
class EventRollup<E extends { _id: string }, Groups, Figures> {
  constructor(
    private readonly definition: EventStreamDefinition,
    private readonly name: string,
    private readonly rollup: EventRollupDefinition<[tenantId: string]>,
    private readonly partition: EventPartition,
  ) {}

  /**
   * Reads the rows of the buckets in a range, merged over what `groupBy` leaves
   * out. An average stays right when buckets merge: it is the one of all the
   * values. A bucket past the retention of the rollup is not returned.
   */
  async read<
    const By extends Extract<keyof Groups, string> | "start" =
      | Extract<keyof Groups, string>
      | "start",
  >(
    query: EventRollupQuery<
      Extract<keyof Groups, string>,
      Extract<keyof Figures, string>,
      By
    > = {},
  ): Promise<EventRollupReading<E, Groups, Figures, By>[]> {
    const { definition, name, partition, rollup } = this;
    const { from, to, filter = [] } = query;
    const selection = rollupSelectionOf(definition, rollup, {
      ...partition,
      rollup: name,
      from,
      to,
      filter,
    });
    const request = rollupRequestOf(definition, rollup, query);
    const expiry = await bucketExpiryOf(
      `Event stream ${definition.name}, rollup ${name}`,
      rollup.retention,
      partition,
      [rollup],
    );
    if (expiry && !(from && from > expiry)) selection.from = expiry;
    return typedRows(await internal.readRollup(selection, request));
  }

  /**
   * Stores rows computed elsewhere, such as old statistics, for buckets that
   * have no events left. Each row takes the place of what the rollup has for its
   * bucket and groups, events included, so restoring the same rows again changes
   * nothing. The other rows of the bucket stay.
   *
   * It refuses a bucket that has not ended, and two rows with the same bucket
   * and groups, since the second would take the place of the first.
   */
  async restore(
    rows: readonly EventRollupRestored<E, Groups, Figures>[],
  ): Promise<void> {
    const kept = keptRowsOf(this.definition, this.rollup, rows);
    if (kept.length === 0) return;
    await internal.writeKeptRows(this.partition, this.name, kept);
  }
}

export type { EventRollup };

/**
 * Opens the figures a workspace has in a rollup.
 *
 * @param declaration What {@link RegisterEventRollup} returned
 * @param tenantId Id of the workspace
 */
export function GetEventRollup<E extends { _id: string }, Groups, Figures>(
  declaration: EventRollupDeclaration<E, "workspace", Groups, Figures>,
  tenantId: string,
): EventRollup<E, Groups, Figures>;
/**
 * Opens the figures of a project-wide stream.
 *
 * @param declaration What {@link RegisterEventRollup} returned
 */
export function GetEventRollup<E extends { _id: string }, Groups, Figures>(
  declaration: EventRollupDeclaration<E, "project", Groups, Figures>,
): EventRollup<E, Groups, Figures>;
export function GetEventRollup<E extends { _id: string }, Groups, Figures>(
  { type, name }: EventRollupDeclaration<E, EventStreamScope, Groups, Figures>,
  tenantId?: string,
): EventRollup<E, Groups, Figures> {
  const definition = streamDefinitionOf(type);
  const rollup = new Map(Object.entries(definition.rollups ?? {})).get(name);
  if (!rollup) {
    throw new TypeError(`${type.name} has no rollup ${name}`);
  }
  const partition = partitionOf(definition, tenantId);
  return new EventRollup(definition, name, rollup, partition);
}
