import { cursorAfter } from "./cursor";
import type { EventPartition, internal } from "./provider";
import type { EventCursor } from "./query";
import { type Report, runAll } from "./run-all";
import type { EventStreamDefinition } from "./schema";
import type { StoredEvent } from "./value";

const DEFAULT_COPY_PAGE = 1000;

/**
 * This package bound to one provider: what `require` returns for the `path` of
 * a `GetInterfaceInstance` connection.
 */
export interface EventStoreBinding {
  /** The proxies of that copy, attached to its provider. */
  readonly internal: Pick<
    typeof internal,
    | "append"
    | "listStreams"
    | "listTenants"
    | "read"
    | "readKeptRows"
    | "streams"
    | "writeKeptRows"
  >;
}

/** What was copied of a stream, of one workspace when the stream has workspaces. */
export interface CopiedEvents extends EventPartition {
  /** Events read from the source, the ones the target already held included. */
  events: number;
  /**
   * Rows of its rollups read from the source, for the buckets whose events are
   * gone. Absent when the stream has no rollup.
   */
  keptRows?: number;
}

/** An event that the target of a copy refused. Its `cause` is what the target said. */
export class RefusedEventError extends Error {
  /** Name of the stream. */
  readonly stream: string;
  /** Workspace of the event, absent in a project-wide stream. */
  readonly tenantId?: string;

  /**
   * @param partition Where the event is
   * @param eventId The `_id` of the event
   * @param cause What the target rejected the event with
   */
  constructor(
    { stream, tenantId }: EventPartition,
    readonly eventId: string,
    cause: unknown,
  ) {
    const workspace = tenantId === undefined ? "" : ` of workspace ${tenantId}`;
    super(
      `Event stream ${stream}: the target refused event ${eventId}${workspace}`,
      { cause },
    );
    this.name = "RefusedEventError";
    this.stream = stream;
    this.tenantId = tenantId;
  }
}

async function partitionsOf(
  from: EventStoreBinding,
  { name: stream, scope }: EventStreamDefinition,
): Promise<EventPartition[]> {
  if (scope === "project") return [{ stream }];
  const tenants = await from.internal.listTenants(stream);
  return tenants.map((tenantId) => ({ stream, tenantId }));
}

async function answersReads(
  { internal: { read } }: EventStoreBinding,
  partition: EventPartition,
  timeField: string,
): Promise<boolean> {
  const sort = { field: timeField, direction: "asc" } as const;
  return read(
    { ...partition, filter: [] },
    { sort, offset: 0, limit: 1, fields: [] },
  ).then(
    () => true,
    () => false,
  );
}

async function appendAccepted(
  to: EventStoreBinding,
  partition: EventPartition,
  events: readonly StoredEvent[],
  { timeField, report }: { timeField: string; report: Report },
): Promise<void> {
  try {
    await to.internal.append(partition, events);
  } catch (cause) {
    if (!(await answersReads(to, partition, timeField))) throw cause;
    if (events.length === 1) {
      report(new RefusedEventError(partition, events[0]._id, cause));
      return;
    }
    const middle = Math.ceil(events.length / 2);
    for (const half of [events.slice(0, middle), events.slice(middle)]) {
      await appendAccepted(to, partition, half, { timeField, report });
    }
  }
}

async function copyPartition(
  from: EventStoreBinding,
  to: EventStoreBinding,
  partition: EventPartition,
  {
    timeField,
    pageSize,
    report,
  }: { timeField: string; pageSize: number; report: Report },
): Promise<CopiedEvents> {
  let events = 0;
  let after: EventCursor | undefined;
  do {
    const page = await from.internal.read(
      { ...partition, filter: [] },
      {
        sort: { field: timeField, direction: "asc" },
        after,
        offset: 0,
        limit: pageSize,
      },
    );
    if (page.length > 0) {
      await appendAccepted(to, partition, page, { timeField, report });
    }
    events += page.length;
    const last = page.length === pageSize ? page.at(-1) : undefined;
    after = last && cursorAfter(last, timeField);
  } while (after);
  return { ...partition, events };
}

async function copyKeptRows(
  from: EventStoreBinding,
  to: EventStoreBinding,
  partition: EventPartition,
  { rollup, pageSize }: { rollup: string; pageSize: number },
): Promise<number> {
  let copied = 0;
  let limit = pageSize;
  let start: Date | undefined;
  do {
    const page = await from.internal.readKeptRows(
      { ...partition, rollup, from: start, filter: [] },
      limit,
    );
    const cutBucket = page.length === limit ? page.at(-1)?.start : undefined;
    const wholeBuckets = cutBucket
      ? page.filter((row) => row.start < cutBucket)
      : page;
    if (wholeBuckets.length > 0) {
      await to.internal.writeKeptRows(partition, rollup, wholeBuckets);
    } else {
      limit *= 2;
    }
    copied += wholeBuckets.length;
    start = cutBucket;
  } while (start);
  return copied;
}

async function streamsOf({
  internal: { listStreams },
}: EventStoreBinding): Promise<Map<string, EventStreamDefinition>> {
  const streams = await listStreams();
  return new Map(streams.map((definition) => [definition.name, definition]));
}

async function whileDeclaredOn(
  bindings: readonly EventStoreBinding[],
  definition: EventStreamDefinition,
  task: () => Promise<void>,
): Promise<void> {
  for (const { internal } of bindings) {
    internal.streams.register(definition.name, definition);
  }
  try {
    await task();
  } finally {
    for (const { internal } of bindings) {
      internal.streams.unregister(definition.name);
    }
  }
}

/**
 * Copies every stream of a provider to another one, workspace by workspace and
 * page by page, then the rows of its rollups whose events are gone. The target
 * counts the others from the events. An event keeps its `_id`, and a row takes
 * the place of the one of the same bucket and groups, so a copy run again adds
 * what is new and duplicates nothing.
 *
 * It covers the streams the running modules declare on either provider, so it
 * works before the project changes provider and after, for the events appended
 * in between. The source is left as it is.
 *
 * It copies events, not what happened to them. A rewrite or a purge made on one
 * provider does not reach the other, and a purge made on the target only is
 * undone by the next copy: apply them to both as long as you copy.
 *
 * An event the target refuses, such as one with a text too long for its index,
 * holds back no other. When the target rejects a page, the copy sends the page
 * again in smaller parts until it knows which events are refused. A target that
 * answers no read either ends the copy of the stream.
 *
 * @param from The package bound to the provider to read
 * @param to The package bound to the provider to fill
 * @param options Events, or rows of a rollup, per page, 1000 when left out
 * @returns What was copied, by stream and workspace
 * @throws {AggregateError} Once every stream was tried, when something was not
 * copied. Its `errors` hold one {@link RefusedEventError} per refused event, and
 * what ended the copy of a stream. Run it again once the causes are fixed
 */
export async function CopyEventStreams(
  from: EventStoreBinding,
  to: EventStoreBinding,
  { pageSize = DEFAULT_COPY_PAGE }: { pageSize?: number } = {},
): Promise<CopiedEvents[]> {
  if (!Number.isInteger(pageSize) || pageSize < 1) {
    throw new RangeError("pageSize must be an integer of 1 or more");
  }
  const copied: CopiedEvents[] = [];
  const onSource = await streamsOf(from);
  const onTarget = await streamsOf(to);
  const streams = new Map([...onTarget, ...onSource]);
  await runAll(
    "Some event streams were not copied whole",
    [...streams.values()].map((definition) => async (report) => {
      const undeclaredOn = [
        ...(onSource.has(definition.name) ? [] : [from]),
        ...(onTarget.has(definition.name) ? [] : [to]),
      ];
      await whileDeclaredOn(undeclaredOn, definition, async () => {
        const { timeField, rollups } = definition;
        for (const partition of await partitionsOf(from, definition)) {
          const page = { timeField, pageSize, report };
          const events = await copyPartition(from, to, partition, page);
          copied.push(events);
          if (!rollups) continue;
          events.keptRows = 0;
          for (const rollup of Object.keys(rollups)) {
            const rows = { rollup, pageSize };
            events.keptRows += await copyKeptRows(from, to, partition, rows);
          }
        }
      });
    }),
  );
  return copied;
}
