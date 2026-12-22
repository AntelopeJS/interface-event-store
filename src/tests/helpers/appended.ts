import assert from "node:assert/strict";
import { setTimeout as sleep } from "node:timers/promises";

import type { EventStream, NewEvent } from "../../index";

const READABLE_WITHIN_MS = 15_000;
const POLL_EVERY_MS = 25;

/** Polls a count until it reaches `expected`, for as long as an append may take to be readable. */
export async function reaches(
  expected: number,
  count: () => Promise<number>,
): Promise<void> {
  const deadline = Date.now() + READABLE_WITHIN_MS;
  let found = await count();
  while (found !== expected && Date.now() < deadline) {
    await sleep(POLL_EVERY_MS);
    found = await count();
  }
  assert.equal(found, expected, "events readable a few seconds after append");
}

/** Appends a batch and waits until it is readable. */
export async function appended<E extends { _id: string }>(
  stream: EventStream<E>,
  events: readonly NewEvent<E>[],
): Promise<string[]> {
  const ids = await stream.append(events);
  await reaches(ids.length, () =>
    stream.count({ filter: [{ field: "_id", op: "in", value: ids }] }),
  );
  return ids;
}
