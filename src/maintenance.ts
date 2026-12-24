import { type EventPartition, internal } from "./provider";
import { bucketExpiryOf } from "./retention";
import { runAll } from "./run-all";
import type { EventStreamDefinition } from "./schema";
import { partitionOf } from "./validation";

function expiriesIn(
  partition: EventPartition,
  { name, retention, rollups = {} }: EventStreamDefinition,
): (() => Promise<void>)[] {
  const stream = `Event stream ${name}`;
  return [
    async () => {
      const kept = Object.values(rollups);
      const to = await bucketExpiryOf(stream, retention, partition, kept);
      if (to) await internal.expireEvents(partition, to);
    },
    ...Object.entries(rollups).map(([rollup, kept]) => async () => {
      const what = `${stream}, rollup ${rollup}`;
      const to = await bucketExpiryOf(what, kept.retention, partition, [kept]);
      if (!to) return;
      await internal.purgeKeptRows({ ...partition, rollup, to, filter: [] });
    }),
  ];
}

function retentionsOf(
  definition: EventStreamDefinition,
): (() => Promise<void>)[] {
  const { name: stream, scope, retention, rollups = {} } = definition;
  if (scope === "project") return expiriesIn({ stream }, definition);
  const policies = [
    retention,
    ...Object.values(rollups).map((rollup) => rollup.retention),
  ];
  if (policies.every((policy) => policy === "forever")) return [];
  return [
    async () => {
      const tenants = await internal.listTenants(stream);
      await runAll(
        `The retention of event stream ${stream} failed for some workspaces`,
        tenants.flatMap((tenantId) =>
          expiriesIn({ stream, tenantId }, definition),
        ),
      );
    },
  ];
}

/**
 * Purges the events each declared stream no longer keeps, and the rows each
 * declared rollup no longer keeps, reading each retention now. The figures of a
 * rollup outlive the events: a bucket goes whole, so the events of a stream with
 * a daily rollup stay until their whole day, in UTC, is past the retention.
 *
 * A provider applies retention at least once a day and may do it with this
 * function. A module calls it to apply a retention just shortened.
 *
 * @throws {AggregateError} Once every stream was tried, when some failed
 */
export async function ApplyEventRetention(): Promise<void> {
  const streams = await internal.listStreams();
  await runAll(
    "The retention of some event streams failed",
    streams.flatMap(retentionsOf),
  );
}

/**
 * Deletes the events and the figures a workspace has in every workspace stream
 * declared now on the provider the module is bound to. Project-wide streams keep
 * theirs.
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
