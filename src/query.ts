import type { EventScalar } from "./value";

type FieldName<E> = Extract<keyof E, string>;

/**
 * A declared field of `E`, `_id`, or a path into a `json` field, such as
 * `actor.name`.
 *
 * In an array, a key reads the element at that index, counted from 0:
 * `actor.tags.0` is the first tag. Any other key finds nothing there, `length`
 * included. In an object, `0` is the member of that name.
 */
export type EventPath<E> = "_id" | FieldName<E> | `${FieldName<E>}.${string}`;

/**
 * One condition on an event. An array of conditions is met when every one is.
 *
 * A field is empty when nothing, or `null`, is stored in it. `eq` and `ne`
 * accept `null` for empty. `ne` and `notContains` match exactly the events
 * `eq` and `contains` do not, so they match an empty field. The other
 * operators never do. On a `boolean` field, only `eq`, `ne` and `in` are
 * accepted.
 *
 * On a path into a `json` field, a value of another type than the operand
 * matches nothing but `ne` and `notContains`. `contains` ignores case and
 * takes its text literally, `%`, `_` and `.` included. `in` and `any` with an
 * empty list match nothing.
 */
export type EventCondition<Path extends string = string> =
  | { field: Path; op: "eq" | "ne"; value: EventScalar | null }
  | { field: Path; op: "in"; value: readonly EventScalar[] }
  | {
      field: Path;
      op: "lt" | "lte" | "gt" | "gte";
      value: string | number | Date;
    }
  | { field: Path; op: "contains" | "notContains"; value: string }
  | { any: readonly EventCondition<Path>[] }
  | { all: readonly EventCondition<Path>[] };

/** Which events of a stream a call is about. Left out, every event matches. */
export interface EventMatch<E> {
  /** Events dated at this instant or after. */
  from?: Date;
  /** Events dated strictly before this instant, so adjacent ranges never overlap. */
  to?: Date;
  /** Conditions on `_id` and on `@Filterable` fields, all of them to meet. */
  filter?: readonly EventCondition<EventPath<E>>[];
}

/**
 * `asc` puts the oldest or smallest first, `false` before `true`, and an empty
 * field before any value.
 * How strings rank beyond digits and lowercase letters is up to the provider.
 */
export type EventDirection = "asc" | "desc";

/** The last event a reader saw, from which a page in time order continues. */
export interface EventCursor {
  /** The date of the event. */
  time: Date;
  /** The `_id` of the event. */
  id: string;
}

/** What a page of events holds, and where it starts. */
export interface EventPageQuery<
  E,
  Path extends EventPath<E>,
> extends EventMatch<E> {
  /** Most events to return, at least 1. */
  limit: number;
  /**
   * The order, newest first when left out. Events with equal values follow
   * their time, then their `_id`, in the same direction.
   */
  sort?: {
    /**
     * The time field, `_id`, or a `@Filterable` field that is not `json`. The
     * time field when left out.
     */
    field?: FieldName<E>;
    /** `desc` when left out. */
    direction?: EventDirection;
  };
  /** Continues after this event. Only in time order, and never with `offset`. */
  after?: EventCursor;
  /** Events to skip, for numbered pages. */
  offset?: number;
  /**
   * The fields and `json` paths to return, every field when left out. `_id`
   * and the time field always come.
   */
  fields?: readonly Path[];
}

/** One page of a read, and where the next one starts. */
export interface EventPage<Row> {
  /** The events, in the order asked for. */
  events: Row[];
  /**
   * Pass it as `after` to read on. Absent when nothing follows, and when the
   * page is sorted on another field than time.
   */
  next?: EventCursor;
}

/** Whose newest events to read, and how many of each. */
export interface EventNewestQuery<
  E,
  Field extends FieldName<E>,
  Path extends EventPath<E>,
> extends EventMatch<E> {
  /** The time field, `_id`, or a `@Filterable` field that is not `json`. */
  field: Field;
  /** The values of `field` to read, `null` for an empty field. */
  values: readonly (NonNullable<E[Field]> | null)[];
  /** Most events to return of each value, at least 1. */
  limit: number;
  /** As in {@link EventPageQuery}. `field` always comes too. */
  fields?: readonly Path[];
}

/** The newest events that hold one value. */
export interface EventNewest<Value, Row> {
  /** The value, as the query gave it. */
  value: Value;
  /** Newest first, ties by `_id` in descending order. Empty when no event matches. */
  events: Row[];
}

/** What {@link EventStream.export} reads, and in pages of what size. */
export interface EventExportQuery<
  E,
  Path extends EventPath<E>,
> extends EventMatch<E> {
  /** `asc`, oldest first, when left out. */
  direction?: EventDirection;
  /** Events per page, 1000 when left out. */
  pageSize?: number;
  /** As in {@link EventPageQuery}. */
  fields?: readonly Path[];
}

/** The length of a time bucket: a named one, or a whole number of milliseconds, at least 1. */
export type EventInterval = "minute" | "hour" | "day" | number;

/**
 * What a group shares: the value of a field, of a `json` path that holds
 * strings, numbers or booleans, or a time bucket. Buckets are counted from
 * `origin`, midnight UTC when left out.
 */
export type EventGroup<Path extends string> =
  | Path
  | { every: EventInterval; origin?: Date };

/**
 * A figure of a group. `sum` and `avg` take a number field or a `json` path,
 * `min` and `max` also a date field. They skip empty fields and, on a path,
 * what is not a number.
 */
export type EventMeasure<Path extends string> =
  | "count"
  | { sum: Path }
  | { avg: Path }
  | { min: Path }
  | { max: Path };

/**
 * A figure of a rollup: one of `aggregate`, or a count of only the events that
 * meet every condition. The conditions may read any declared field.
 */
export type EventFigure<Path extends string> =
  | EventMeasure<Path>
  | { count: readonly EventCondition<Path>[] };

/** How to group the matching events, and what to compute of each group. */
export interface EventAggregateQuery<
  E,
  Groups extends Record<string, EventGroup<EventPath<E>>>,
  Measures extends Record<string, EventMeasure<EventPath<E>>>,
> extends EventMatch<E> {
  /** The groups by the name they take in a row. One group of every event when left out. */
  groupBy?: Groups;
  /** The figures by the name they take in a row. */
  measures: Measures;
}

export type GroupValue<E, Group> = Group extends { every: EventInterval }
  ? Date
  : Group extends keyof E
    ? NonNullable<E[Group]> | null
    : EventScalar | null;

type FigureType<E, Path> = Path extends keyof E
  ? Extract<E[Path], number | Date> | null
  : number | null;

export type MeasureValue<E, Measure> = Measure extends
  | "count"
  | { count: unknown }
  | { sum: string }
  ? number
  : Measure extends { avg: string }
    ? number | null
    : Measure extends { min: infer Path } | { max: infer Path }
      ? FigureType<E, Path>
      : never;

/**
 * One group: its values, `null` for an empty field, the start of a time
 * bucket, and its figures. `sum` of nothing is 0, `avg`, `min` and `max` of
 * nothing are `null`.
 */
export type EventAggregate<E, Groups, Measures> = {
  [Name in keyof Groups]: GroupValue<E, Groups[Name]>;
} & {
  [Name in keyof Measures]: MeasureValue<E, Measures[Name]>;
};

/** Which events to rewrite, and the new value of their fields. */
export interface EventRewrite<E> extends EventMatch<E> {
  /**
   * New values by field, `null` to empty one. A `json` field is replaced
   * whole. `_id` and the time field cannot change.
   */
  set: { [Field in Exclude<FieldName<E>, "_id">]?: E[Field] | null };
}

/** An event to append: `_id` may be left to the event store. */
export type NewEvent<E extends { _id: string }> = Omit<E, "_id"> & {
  _id?: string;
};

type PickPath<T, Path extends string> = Path extends keyof T
  ? Pick<T, Path>
  : Path extends `${infer Head}.${infer Rest}`
    ? Head extends keyof T
      ? { [Key in keyof Pick<T, Head>]: PickPath<NonNullable<T[Key]>, Rest> }
      : unknown
    : unknown;

type Intersection<Union> = (
  Union extends unknown ? (part: Union) => void : never
) extends (whole: infer Whole) => void
  ? Whole
  : never;

/** An event of `E` holding only the fields and paths a read asked for. */
export type PickedEvent<E extends { _id: string }, Path extends string> = [
  Path,
] extends [never]
  ? E
  : Pick<E, "_id"> &
      Intersection<Path extends string ? PickPath<E, Path> : never>;
