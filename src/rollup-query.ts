import type {
  EventCondition,
  EventDirection,
  EventFigure,
  EventPath,
  GroupValue,
  MeasureValue,
} from "./query";
import type { EventRetentionPolicy } from "./schema";

/** The length of the buckets of a rollup, counted from midnight UTC. */
export type EventRollupInterval = "hour" | "day";

/** What a group of a rollup reads: a field, or a path into a `json` field. */
export type EventRollupGroup<E> = Exclude<EventPath<E>, "_id">;

/** The options of {@link RegisterEventRollup}. */
export interface EventRollupOptions<
  E,
  Groups extends Record<string, EventRollupGroup<E>>,
  Figures extends Record<string, EventFigure<EventPath<E>>>,
> {
  /** One row per bucket of this length, and per value of the groups. */
  every: EventRollupInterval;
  /**
   * The fields that split the events of a bucket, by the name they take in a
   * row. `{}` for one row per bucket. A row is stored for each different set of
   * values, so never group on a value that each event has to itself.
   */
  groupBy: Groups;
  /** The figures by the name they take in a row. */
  figures: Figures;
  /**
   * How long the rows are kept, which can be longer or shorter than the events.
   * The one of a {@link WorkspaceEvent} may be a function of the workspace's id.
   */
  retention: EventRetentionPolicy<[tenantId: string]>;
}

/** Which rows of a rollup to read, and how to merge and order them. */
export interface EventRollupQuery<
  Group extends string,
  Figure extends string,
  By extends Group | "start",
> {
  /** Buckets that start at this instant or after. */
  from?: Date;
  /** Buckets that start strictly before this instant. */
  to?: Date;
  /** Conditions on the groups, by their names, all of them to meet. */
  filter?: readonly EventCondition<Group>[];
  /**
   * What splits the rows: names of groups, and `start` for the buckets.
   * Everything when left out. What the list leaves out is merged: without
   * `start`, every bucket of the range counts in one row per group. An empty
   * list gives one row, even when nothing matches.
   */
  groupBy?: readonly By[];
  /**
   * The order. Rows with equal values follow the names of `groupBy`, one after
   * the other, in the same direction. When left out, the rows follow these
   * names, in ascending order.
   */
  sort?: {
    /** A figure, or a name of `groupBy`. */
    field: NoInfer<By> | Figure;
    /** An empty value comes before any other in ascending order. */
    direction: EventDirection;
  };
  /** Most rows to return, at least 1. Every row when left out. */
  limit?: number;
}

/**
 * One row of a rollup: the start of its bucket, its groups, `null` for an empty
 * field, and its figures. `sum` of nothing is 0, `avg`, `min` and `max` of
 * nothing are `null`.
 */
export type EventRollupReading<E, Groups, Figures, By extends PropertyKey> = {
  [Name in By]: Name extends keyof Groups ? GroupValue<E, Groups[Name]> : Date;
} & {
  [Name in keyof Figures]: MeasureValue<E, Figures[Name]>;
};

/** An average as it is stored, so that averages of several buckets merge right. */
export interface EventAverage {
  /** The sum of the values, 0 when there is none. */
  sum: number;
  /** How many values there are. */
  count: number;
}

/**
 * A row to restore: the start of its bucket, every group, `null` for an empty
 * field, and its figures. An average is given as its sum and its count. A
 * figure left out is empty.
 */
export type EventRollupRestored<E, Groups, Figures> = {
  start: Date;
} & {
  [Name in keyof Groups]: GroupValue<E, Groups[Name]>;
} & {
  [Name in keyof Figures]?: Figures[Name] extends { avg: string }
    ? EventAverage
    : MeasureValue<E, Figures[Name]>;
};
