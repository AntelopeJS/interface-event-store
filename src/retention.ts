import { isValidDate } from "./kinds";
import type { EventPartition } from "./provider";
import type {
  EventRetentionPolicy,
  EventRetentionReader,
  EventRollupSchema,
} from "./schema";

const MS_PER_DAY = 86_400_000;

function isReader<Args extends unknown[]>(
  policy: EventRetentionPolicy<Args>,
): policy is EventRetentionReader<Args> {
  return typeof policy === "function";
}

export function bucketStartOf(time: Date, everyMs: number): Date {
  return new Date(Math.floor(time.getTime() / everyMs) * everyMs);
}

/**
 * The instant before which `policy` keeps nothing now, moved back to the start
 * of a bucket of every one of `rollups`, so a bucket goes whole or stays whole.
 */
export async function expiryOf(
  what: string,
  policy: EventRetentionPolicy<string[]>,
  { tenantId }: EventPartition,
  rollups: readonly Pick<EventRollupSchema, "everyMs">[],
): Promise<Date | undefined> {
  const retention = isReader(policy)
    ? await policy(...(tenantId === undefined ? [] : [tenantId]))
    : policy;
  if (retention === "forever") return undefined;
  const expiry = new Date(Date.now() - retention.days * MS_PER_DAY);
  if (!isValidDate(expiry) || retention.days <= 0) {
    throw new RangeError(
      `${what}: a retention is a positive number of days, or "forever"`,
    );
  }
  const longest = Math.max(1, ...rollups.map(({ everyMs }) => everyMs));
  return bucketStartOf(expiry, longest);
}
