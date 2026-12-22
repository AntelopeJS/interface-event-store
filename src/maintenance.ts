import { isValidDate } from "./kinds";
import { type EventPartition, internal } from "./provider";
import { runAll } from "./run-all";
import type {
  EventRetention,
  EventRetentionPolicy,
  EventRetentionReader,
  EventStreamDefinition,
} from "./schema";
import { partitionOf } from "./validation";

const MS_PER_DAY = 86_400_000;

function isReader<Args extends unknown[]>(
  policy: EventRetentionPolicy<Args>,
): policy is EventRetentionReader<Args> {
  return typeof policy === "function";
}

async function readRetention<Args extends unknown[]>(
  policy: EventRetentionPolicy<Args>,
  ...args: Args
): Promise<EventRetention> {
  return isReader(policy) ? policy(...args) : policy;
}

async function purgeExpired(
  partition: EventPartition,
  retention: EventRetention,
): Promise<void> {
  if (retention === "forever") return;
  const to = new Date(Date.now() - retention.days * MS_PER_DAY);
  if (!isValidDate(to) || retention.days <= 0) {
    throw new RangeError(
      `Event stream ${partition.stream}: a retention is a positive number of days, or "forever"`,
    );
  }
  await internal.purge({ ...partition, to, filter: [] });
}

async function applyRetention(
  definition: EventStreamDefinition,
): Promise<void> {
  const { name: stream } = definition;
  if (definition.scope === "project") {
    await purgeExpired({ stream }, await readRetention(definition.retention));
    return;
  }
  const { retention } = definition;
  if (retention === "forever") return;
  const tenants = await internal.listTenants(stream);
  await runAll(
    `The retention of event stream ${stream} failed for some workspaces`,
    tenants.map((tenantId) => async () => {
      await purgeExpired(
        { stream, tenantId },
        await readRetention(retention, tenantId),
      );
    }),
  );
}

/**
 * Purges the events each declared stream no longer keeps, reading each
 * retention now.
 * A provider applies retention at least once a day and may do it with this
 * function. A module calls it to apply a retention just shortened.
 *
 * @throws {AggregateError} Once every stream was tried, when some failed
 */
export async function ApplyEventRetention(): Promise<void> {
  const streams = await internal.listStreams();
  await runAll(
    "The retention of some event streams failed",
    streams.map((definition) => () => applyRetention(definition)),
  );
}

/**
 * Deletes the events a workspace has in every workspace stream declared now on
 * the provider the module is bound to. Project-wide streams keep theirs.
 *
 * A stream that no running module declares keeps its events. An event appended
 * a moment before the call, not readable yet, may stay.
 *
 * @param tenantId Id of the workspace
 * @throws {AggregateError} Once every stream was tried, when some failed: call
 * it again
 */
export async function PurgeWorkspace(tenantId: string): Promise<void> {
  const streams = await internal.listStreams();
  const partitions = streams
    .filter(({ scope }) => scope === "workspace")
    .map((definition) => partitionOf(definition, tenantId));
  await runAll(
    `Some event streams kept the events of workspace ${tenantId}`,
    partitions.map((partition) => async () => {
      await internal.purge({ ...partition, filter: [] });
    }),
  );
}
