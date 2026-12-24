import assert from "node:assert/strict";

import type { EventValue } from "../index";
import { assertBecomes } from "./helpers/appended";
import { callsOf, daysAgo, routeDaysOf } from "./helpers/calls";
import { newWorkspace } from "./helpers/streams";
import { unchecked } from "./helpers/unchecked";

async function seededWorkspace(): Promise<string> {
  const tenantId = newWorkspace();
  await callsOf(tenantId).append([
    { at: daysAgo(30), route: "/a", ms: 10 },
    { at: daysAgo(3), route: "/a", ms: 1 },
    { at: daysAgo(3), route: "/a", ms: 1 },
    { at: daysAgo(3), route: "/a", ms: 4 },
    { at: daysAgo(3), route: "/a" },
    { at: daysAgo(3), route: "/b", ms: 100 },
    { at: daysAgo(3), route: "/b", ms: 300 },
    { at: daysAgo(2), route: "/c" },
    { at: daysAgo(2), route: "/d", ms: 7 },
  ]);
  await assertBecomes(async () => {
    const [{ calls }] = await routeDaysOf(tenantId).read({ groupBy: [] });
    return calls;
  }, 9);
  return tenantId;
}

describe("merged rows of a rollup", () => {
  let tenantId: string;

  before(async () => {
    tenantId = await seededWorkspace();
  });

  it("merges the buckets of a range, an average over all its values", async () => {
    const rows = await routeDaysOf(tenantId).read({
      from: daysAgo(30),
      to: daysAgo(2),
      groupBy: ["route"],
    });

    assert.deepEqual(
      rows.map(({ route, calls, totalMs, averageMs, fastestMs, slowestMs }) => [
        route,
        calls,
        totalMs,
        averageMs,
        fastestMs,
        slowestMs,
      ]),
      [
        ["/a", 5, 16, 4, 1, 10],
        ["/b", 2, 400, 200, 100, 300],
      ],
    );
  });

  it("merges the groups of a bucket", async () => {
    const rows: { start: Date; calls: number; averageMs: number | null }[] =
      await routeDaysOf(tenantId).read({
        from: daysAgo(3),
        groupBy: ["start"],
        sort: { field: "start", direction: "desc" },
      });

    assert.deepEqual(
      rows.map(({ start, calls, averageMs }) => [start, calls, averageMs]),
      [
        [daysAgo(2), 2, 7],
        [daysAgo(3), 6, 81.2],
      ],
    );
  });

  it("gives one row when nothing matches and nothing splits, and none otherwise", async () => {
    const filter = [{ field: "route", op: "eq", value: "/none" }] as const;

    const [{ calls, totalMs, averageMs, slowestMs }, ...others] =
      await routeDaysOf(tenantId).read({ filter, groupBy: [] });

    assert.deepEqual(
      [calls, totalMs, averageMs, slowestMs],
      [0, 0, null, null],
    );
    assert.deepEqual(others, []);
    assert.deepEqual(await routeDaysOf(tenantId).read({ filter }), []);
  });
});

describe("selected rows of a rollup", () => {
  let tenantId: string;

  before(async () => {
    tenantId = await seededWorkspace();
  });

  it("takes the buckets that start in the range", async () => {
    const startsIn = async (from: Date, to?: Date) => {
      const rows = await routeDaysOf(tenantId).read({
        from,
        to,
        groupBy: ["start"],
      });
      return rows.map(({ start }) => start);
    };

    assert.deepEqual(await startsIn(daysAgo(3), daysAgo(2)), [daysAgo(3)]);
    assert.deepEqual(await startsIn(daysAgo(3, 1), daysAgo(2, 1)), [
      daysAgo(2),
    ]);
  });

  it("filters on the groups, sorts on a figure and stops at the limit", async () => {
    const slowest = await routeDaysOf(tenantId).read({
      filter: [{ field: "route", op: "in", value: ["/a", "/b", "/c"] }],
      groupBy: ["route"],
      sort: { field: "averageMs", direction: "desc" },
      limit: 2,
    });
    assert.deepEqual(
      slowest.map(({ route, averageMs }) => [route, averageMs]),
      [
        ["/b", 200],
        ["/a", 4],
      ],
    );

    const fastest = await routeDaysOf(tenantId).read({
      filter: [{ field: "route", op: "ne", value: "/b" }],
      groupBy: ["route"],
      sort: { field: "averageMs", direction: "asc" },
    });
    assert.deepEqual(
      fastest.map(({ route, averageMs }) => [route, averageMs]),
      [
        ["/c", null],
        ["/a", 4],
        ["/d", 7],
      ],
    );
  });

  it("orders rows with equal figures on groupBy, in the direction of the sort", async () => {
    const routesBy = async (direction: "asc" | "desc") => {
      const rows = await routeDaysOf(tenantId).read({
        from: daysAgo(2),
        groupBy: ["route"],
        sort: { field: "calls", direction },
      });
      return rows.map(({ route }) => route);
    };

    assert.deepEqual(await routesBy("asc"), ["/c", "/d"]);
    assert.deepEqual(await routesBy("desc"), ["/d", "/c"]);
  });

  it("refuses a name the rollup does not have, and a limit of no row", async () => {
    const condition = { field: "calls", op: "eq", value: "/a" };
    const refused: [Record<string, EventValue>, RegExp][] = [
      [{ groupBy: ["status"] }, /status is not a group/],
      [{ groupBy: ["route", "route"] }, /names each group once/],
      [
        { groupBy: ["start"], sort: { field: "route", direction: "asc" } },
        /route is neither a figure of the rollup nor in groupBy/,
      ],
      [{ filter: [condition] }, /calls is not a group/],
      [{ limit: 0 }, /limit must be an integer of 1 or more/],
    ];

    for (const [query, problem] of refused) {
      await assert.rejects(
        routeDaysOf(tenantId).read(unchecked({}, query)),
        problem,
      );
    }
  });
});
