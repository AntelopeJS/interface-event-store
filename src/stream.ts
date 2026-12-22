import type {
  EventAggregate,
  EventAggregateQuery,
  EventExportQuery,
  EventGroup,
  EventMatch,
  EventMeasure,
  EventPage,
  EventPageQuery,
  EventPath,
  EventRewrite,
  NewEvent,
  PickedEvent,
} from "./query";
import type { EventStreamDefinition } from "./schema";
import { type EventClass, streamDefinitionOf } from "./decorators";
import { cursorAfter } from "./cursor";
import { nextMonotonicEventId } from "./event-id";
import { type EventPartition, internal } from "./provider";
import {
  aggregateRequestOf,
  countLimitOf,
  narrowSelectionOf,
  pageRequestOf,
  partitionOf,
  rewriteOf,
  selectionOf,
  storedEventOf,
} from "./validation";

const DEFAULT_EXPORT_PAGE = 1000;

/**
 * The events of one stream, of one workspace when the stream has workspaces.
 * {@link GetEventStream} opens it.
 *
 * An appended event is readable within a few seconds, not at once: never count
 * on reading back what was just written. A call that names an undeclared field,
 * filters on a field that is not `@Filterable` or passes a value of the wrong
 * type rejects with a `TypeError` before it reaches the store.
 */
class EventStream<E extends { _id: string }> {
  constructor(
    private readonly definition: EventStreamDefinition,
    private readonly partition: EventPartition,
  ) {}

  /**
   * Stores a batch of events.
   *
   * An event without `_id` gets one. Among the events of a batch that get one
   * and share a date, an `asc` read follows the order of the batch and a `desc`
   * read reverses it.
   *
   * An event appended again under its `_id` as it was is stored once, so a
   * failed batch can be sent again under the same ids. Send it as it was: when
   * the two differ, which version stays is not defined, and with another date
   * both may stay.
   *
   * @returns The ids of the events, in the order of the batch
   */
  async append(events: readonly NewEvent<E>[]): Promise<string[]> {
    const stored = events.map((event) =>
      storedEventOf(
        this.definition,
        event._id ?? nextMonotonicEventId(),
        event,
      ),
    );
    if (stored.length > 0) await internal.append(this.partition, stored);
    return stored.map(({ _id }) => _id);
  }

  /** Reads one page of the matching events, newest first unless `sort` says otherwise. */
  async read<const Path extends EventPath<E> = never>(
    query: EventPageQuery<E, Path>,
  ): Promise<EventPage<PickedEvent<E, Path>>> {
    const selection = selectionOf(this.definition, this.partition, query);
    const page = pageRequestOf(this.definition, query);
    const found = await internal.read(selection, {
      ...page,
      limit: page.limit + 1,
    });
    const events = found.slice(0, page.limit);
    const { timeField } = this.definition;
    const goesOn =
      page.sort.field === timeField && found.length > events.length;
    const last = goesOn ? events.at(-1) : undefined;
    return {
      // SAFETY: a provider cannot know E. The package checks written values against the declared field types, never against the TypeScript types of E.
      events: events as PickedEvent<E, Path>[],
      ...(last && { next: cursorAfter(last, timeField) }),
    };
  }

  /**
   * Reads every matching event page by page, oldest first by default. Events
   * appended or purged meanwhile neither shift nor repeat the others.
   */
  async *export<const Path extends EventPath<E> = never>({
    direction = "asc",
    pageSize = DEFAULT_EXPORT_PAGE,
    ...query
  }: EventExportQuery<E, Path> = {}): AsyncGenerator<PickedEvent<E, Path>[]> {
    let page: EventPage<PickedEvent<E, Path>> | undefined;
    do {
      page = await this.read({
        ...query,
        sort: { direction },
        limit: pageSize,
        after: page?.next,
      });
      if (page.events.length > 0) yield page.events;
    } while (page.next);
  }

  /**
   * Counts the matching events. With `limit`, counting stops there: ask for one
   * more than you show to know whether the total is capped.
   */
  async count(match: EventMatch<E> & { limit?: number } = {}): Promise<number> {
    return internal.count(
      selectionOf(this.definition, this.partition, match),
      countLimitOf(this.definition, match.limit),
    );
  }

  /**
   * Computes figures over the matching events, one row per group, in no
   * particular order. Without `groupBy`, one row, even when nothing matches.
   */
  async aggregate<
    const Groups extends Record<string, EventGroup<EventPath<E>>>,
    const Measures extends Record<string, EventMeasure<EventPath<E>>>,
  >(
    query: EventAggregateQuery<E, Groups, Measures>,
  ): Promise<EventAggregate<E, Groups, Measures>[]> {
    const rows = await internal.aggregate(
      selectionOf(this.definition, this.partition, query),
      aggregateRequestOf(this.definition, query.groupBy ?? {}, query.measures),
    );
    // SAFETY: the provider names each value after the group or the figure it was asked for and computes it from a field of a declared type; EventAggregate describes that, but a provider cannot know Groups and Measures.
    return rows as EventAggregate<E, Groups, Measures>[];
  }

  /**
   * Deletes the matching events for good. `to` alone purges what is older than
   * a date. Counting the same match first tells how many events it covers.
   *
   * Reads no longer return them once this resolves. An event appended a moment
   * before the call, not readable yet, may stay. A match with no `from`, `to`
   * or `filter` is refused: {@link PurgeWorkspace} deletes everything.
   */
  async purge(match: EventMatch<E>): Promise<void> {
    await internal.purge(
      narrowSelectionOf(this.definition, this.partition, match),
    );
  }

  /**
   * Replaces fields of the matching events, to erase a person from them. The
   * events stay, under their `_id` and date. To rewrite known events, filter
   * on `_id` with `in`.
   *
   * Reads return the new values once this resolves. An event appended a moment
   * before the call, not readable yet, may keep the old ones. A match with no
   * `from`, `to` or `filter` is refused.
   */
  async rewrite({ set, ...match }: EventRewrite<E>): Promise<void> {
    await internal.rewrite(
      narrowSelectionOf(this.definition, this.partition, match),
      rewriteOf(this.definition, set),
    );
  }
}

export type { EventStream };

/**
 * Opens the events a workspace has in a stream.
 *
 * @param type The class declared with `@RegisterEventStream`
 * @param tenantId Id of the workspace
 */
export function GetEventStream<E extends { _id: string }>(
  type: EventClass<E, "workspace">,
  tenantId: string,
): EventStream<E>;
/**
 * Opens a project-wide stream.
 *
 * @param type The class declared with `@RegisterEventStream`
 */
export function GetEventStream<E extends { _id: string }>(
  type: EventClass<E, "project">,
): EventStream<E>;
export function GetEventStream<E extends { _id: string }>(
  type: EventClass<E>,
  tenantId?: string,
): EventStream<E> {
  const definition = streamDefinitionOf(type);
  return new EventStream(definition, partitionOf(definition, tenantId));
}
