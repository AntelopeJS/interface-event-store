/**
 * The type of a declared field. A `boolean` field takes `eq`, `ne` and `in`,
 * and can be grouped and sorted on, but takes no ordering operator, no
 * `contains` and no `sum`, `avg`, `min` or `max`. `json` holds any JSON value,
 * a lone boolean included, stored as `JSON.stringify` writes it.
 */
export type EventFieldType = "string" | "number" | "date" | "boolean" | "json";

/** Who the events of a stream belong to: one workspace each, or the whole project. */
export type EventStreamScope = "workspace" | "project";

/** One declared field of a stream. */
export interface EventFieldSchema {
  /** What the field holds. */
  type: EventFieldType;
  /** Whether reads may filter and sort on the field. */
  filterable: boolean;
  /**
   * `false` on a field declared `@Filterable({ index: false })`: the provider
   * builds no index for it. Absent on every other field. No read gives another
   * result because of it, and a later declaration may add or remove it while
   * the events stay.
   */
  index?: false;
}

/** What a provider stores of a stream's declaration: plain data, safe to serialize. */
export interface EventStreamSchema {
  /** The stream's name, which is also the name of its table. */
  name: string;
  /** Whether each event belongs to a workspace or to the project. */
  scope: EventStreamScope;
  /** The field that dates an event. It is one of `fields`. */
  timeField: string;
  /** Every declared field by name, the time field included and `_id` left out. */
  fields: Record<string, EventFieldSchema>;
}

/** How long events are kept: a positive number of days, fractions allowed, or forever. */
export type EventRetention = { days: number } | "forever";

/**
 * Reads a retention that can change. It is called each time retention is
 * applied, so a value edited in Settings takes effect without a restart.
 */
export type EventRetentionReader<Args extends unknown[]> = (
  ...args: Args
) => EventRetention | Promise<EventRetention>;

/** A stream's retention: fixed, or read when it is applied. */
export type EventRetentionPolicy<Args extends unknown[]> =
  | EventRetention
  | EventRetentionReader<Args>;

/**
 * Where rows written before the event store sit in `interface-database`. The
 * table itself is named like the stream.
 */
export interface EventTableLocation {
  /** Id of the schema that holds the table. */
  schema: string;
  /**
   * Schema instance that holds a project-wide stream. The default instance when
   * left out. A workspace stream uses one instance per workspace.
   */
  instance?: string;
}

/** The options of {@link RegisterEventStream}. */
export interface EventStreamOptions<Args extends unknown[]> {
  /** How long events are kept. The provider applies it at least once a day. */
  retention: EventRetentionPolicy<Args>;
  /**
   * Where the stream's existing rows are, for a table that predates the event
   * store. Providers that are not built on `interface-database` ignore it.
   */
  storedIn?: EventTableLocation;
  /**
   * Groups of fields that reads often filter on together, such as
   * `[["table", "recordId"]]`. Each group names two or more different fields,
   * in the order of the index. Each field is `@Filterable` or the time field,
   * is not `@Filterable({ index: false })` and is not `json`.
   *
   * A hint about speed: a provider may ignore it, and no read gives another
   * result because of it. A later declaration may add, change or remove
   * groups, and the events stay.
   */
  indexes?: readonly (readonly string[])[];
}

/** A declared stream, as a provider receives it. */
export type EventStreamDefinition = EventStreamSchema &
  (
    | ({ scope: "workspace" } & EventStreamOptions<[tenantId: string]>)
    | ({ scope: "project" } & EventStreamOptions<[]>)
  );

const INCOMPATIBLE_STREAM_BRAND = Symbol.for(
  "@antelopejs/interface-event-store/IncompatibleStreamError",
);

/** A stream was declared again in a way its stored events do not allow. */
export class IncompatibleStreamError extends Error {
  /**
   * @param stream Name of the stream
   * @param changes What the declaration changed, one sentence each
   */
  constructor(
    readonly stream: string,
    readonly changes: readonly string[],
  ) {
    super(`Event stream ${stream} cannot change: ${changes.join("; ")}`);
    this.name = "IncompatibleStreamError";
    Object.defineProperty(this, INCOMPATIBLE_STREAM_BRAND, { value: true });
  }
}

/**
 * Whether a value is an {@link IncompatibleStreamError}, one thrown by another
 * copy of this package included, which `instanceof` misses.
 */
export function IsIncompatibleStreamError<T>(
  value: T,
): value is T & IncompatibleStreamError {
  return (
    value instanceof Error && Object.hasOwn(value, INCOMPATIBLE_STREAM_BRAND)
  );
}

/**
 * Refuses a declaration the stored events do not allow. A provider calls it
 * before it touches a stream's table, so every provider refuses the same
 * changes.
 *
 * @param stored The schema the stream's events were stored under
 * @param declared The schema declared now
 * @throws {IncompatibleStreamError} When a field was removed or retyped, the
 * time field moved or the scope changed
 */
export function CheckStreamEvolution(
  stored: EventStreamSchema,
  declared: EventStreamSchema,
): void {
  const declaredFields = new Map(Object.entries(declared.fields));
  const changes = Object.entries(stored.fields).flatMap(([name, { type }]) => {
    const now = declaredFields.get(name);
    if (!now) return [`field ${name} was removed`];
    return now.type === type
      ? []
      : [`field ${name} was ${type} and is now ${now.type}`];
  });
  if (stored.timeField !== declared.timeField) {
    changes.push(
      `the time field was ${stored.timeField} and is now ${declared.timeField}`,
    );
  }
  if (stored.scope !== declared.scope) {
    changes.push(`the scope was ${stored.scope} and is now ${declared.scope}`);
  }
  if (changes.length > 0) {
    throw new IncompatibleStreamError(declared.name, changes);
  }
}
