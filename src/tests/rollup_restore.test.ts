import assert from "node:assert/strict";

import { ApplyEventRetention, type EventValue } from "../index";
import { appended, assertBecomes } from "./helpers/appended";
import {
  callsByDay,
  callsOf,
  daysAgo,
  eventsKept,
  figuresKept,
  routeDaysOf,
} from "./helpers/calls";
import { newWorkspace } from "./helpers/streams";
import { unchecked } from "./helpers/unchecked";

const FIRST = {
  start: daysAgo(300),
  route: "/a",
  calls: 10,
  failures: 2,
  totalMs: 100,
  averageMs: { sum: 100, count: 8 },
  fastestMs: 1,
  slowestMs: 50,
  lastEnded: daysAgo(299),
  open: -3,
};

describe("restored rows of a rollup", () => {
  let tenantId: string;

  beforeEach(() => {
    tenantId = newWorkspace();
  });

  it("reads restored rows, once however often they are restored", async () => {
    const days = routeDaysOf(tenantId);
    const partial = { start: daysAgo(299), route: "/a", calls: 1 };
    const expected = [
      { ...FIRST, averageMs: 12.5 },
      {
        ...partial,
        failures: 0,
        totalMs: 0,
        averageMs: null,
        fastestMs: null,
        slowestMs: null,
        lastEnded: null,
        open: 0,
      },
    ];
    await days.restore([FIRST, partial]);
    await assertBecomes(() => days.read(), expected);

    await days.restore([FIRST]);
    await days.restore([partial]);
    await days.restore([FIRST, { ...partial, route: "/b" }]);

    await assertBecomes(
      () => days.read(),
      [...expected, { ...expected[1], route: "/b" }],
    );
    await ApplyEventRetention();
    await assertBecomes(
      () => callsByDay(tenantId),
      ["300 /a: 10", "299 /a: 1", "299 /b: 1"],
    );
  });

  it("merges restored averages with counted ones", async () => {
    await callsOf(tenantId).append([
      { at: daysAgo(3), route: "/a", ms: 200 },
      { at: daysAgo(2), route: "/a", ms: 24 },
    ]);
    await routeDaysOf(tenantId).restore([FIRST]);

    await assertBecomes(async () => {
      const rows = await routeDaysOf(tenantId).read({ groupBy: ["route"] });
      return rows.map(({ calls, averageMs }) => [calls, averageMs]);
    }, [[12, 32.4]]);
  });

  it("takes the place of the events and the kept rows of its bucket and groups", async () => {
    const calls = callsOf(tenantId);
    await appended(calls, [
      { at: daysAgo(50), route: "/a" },
      { at: daysAgo(5), route: "/a" },
      { at: daysAgo(5), route: "/b" },
    ]);
    eventsKept.set(tenantId, { days: 20 });
    await assertBecomes(
      () => callsByDay(tenantId),
      ["50 /a: 1", "5 /a: 1", "5 /b: 1"],
    );
    await ApplyEventRetention().finally(() => eventsKept.delete(tenantId));

    await routeDaysOf(tenantId).restore([
      { start: daysAgo(50), route: "/a", calls: 7 },
      { start: daysAgo(5), route: "/a", calls: 8 },
    ]);

    await assertBecomes(
      () => callsByDay(tenantId),
      ["50 /a: 7", "5 /a: 8", "5 /b: 1"],
    );
  });

  it("deletes restored rows past the retention of the rollup", async () => {
    await routeDaysOf(tenantId).restore([
      FIRST,
      { start: daysAgo(30), route: "/a", calls: 1 },
    ]);
    await assertBecomes(() => callsByDay(tenantId), ["300 /a: 10", "30 /a: 1"]);

    figuresKept.set(tenantId, { days: 100 });
    await ApplyEventRetention().finally(() => figuresKept.delete(tenantId));

    await assertBecomes(() => callsByDay(tenantId), ["30 /a: 1"]);
  });

  it("refuses a row that does not fit the rollup, and the others with it", async () => {
    const days = routeDaysOf(tenantId);
    const currentDay = new Date(new Date().setUTCHours(0, 0, 0, 0));
    const refused: [Record<string, EventValue>, RegExp][] = [
      [{ start: daysAgo(300, 1) }, /the start of a bucket/],
      [{ start: currentDay }, /once it has ended/],
      [{ route: 3 }, /the group route must be null or hold a string/],
      [{ averageMs: 12.5 }, /averageMs is not a value of the figure/],
      [{ averageMs: { sum: 1 } }, /averageMs is not a value of the figure/],
      [
        { averageMs: { sum: 1, count: 0 } },
        /averageMs is not a value of the figure/,
      ],
      [{ lastEnded: 3 }, /lastEnded is not a value of the figure/],
      [{ calls: "10" }, /calls is not a value of the figure/],
      [{ calls: 1.5 }, /calls is not a value of the figure/],
      [{ failures: -1 }, /failures is not a value of the figure/],
      [{ hits: 10 }, /the rollup has no hits/],
    ];

    for (const [values, problem] of refused) {
      const other = { ...FIRST, route: "/b" };
      await assert.rejects(
        days.restore([other, unchecked({ ...FIRST }, values)]),
        problem,
      );
    }
    await assert.rejects(
      days.restore([FIRST, { ...FIRST, calls: 1 }]),
      /two restored rows have the same bucket and groups/,
    );
    await days.restore([FIRST]);
    await assertBecomes(() => callsByDay(tenantId), ["300 /a: 10"]);
  });
});
