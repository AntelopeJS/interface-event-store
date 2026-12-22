import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";

import { ApplyEventRetention, type NewEvent, PurgeWorkspace } from "../index";
import { appended, assertBecomes } from "./helpers/appended";
import {
  type Call,
  callerDaysOf,
  callsByDay,
  callsOf,
  daysAgo,
  eventsKept,
  figuresKept,
  routeDaysOf,
} from "./helpers/calls";
import { newWorkspace } from "./helpers/streams";

const MS_PER_DAY = 86_400_000;

describe("rollups and the retention of their events", () => {
  let tenantId: string;
  let old: NewEvent<Call>;

  beforeEach(async () => {
    tenantId = newWorkspace();
    old = { _id: randomUUID(), at: daysAgo(50), route: "/a", ms: 10 };
    await appended(callsOf(tenantId), [
      old,
      { at: daysAgo(50, 23), route: "/a", ms: 30, status: 500 },
      { at: daysAgo(50), route: "/b" },
      { at: daysAgo(5), route: "/a", ms: 80 },
    ]);
    await assertBecomes(
      () => callsByDay(tenantId),
      ["50 /a: 2", "50 /b: 1", "5 /a: 1"],
    );
    eventsKept.set(tenantId, { days: 20 });
  });

  afterEach(() => {
    eventsKept.delete(tenantId);
    figuresKept.delete(tenantId);
  });

  it("keeps the figures of events that their retention purged", async () => {
    const before = await routeDaysOf(tenantId).read();
    assert.deepEqual(
      before.map(({ route, calls, failures, averageMs }) => [
        route,
        calls,
        failures,
        averageMs,
      ]),
      [
        ["/a", 2, 1, 20],
        ["/b", 1, 0, null],
        ["/a", 1, 0, 80],
      ],
    );

    await ApplyEventRetention();
    assert.equal(await callsOf(tenantId).count(), 1);
    assert.deepEqual(await routeDaysOf(tenantId).read(), before);

    await ApplyEventRetention();
    assert.deepEqual(await routeDaysOf(tenantId).read(), before);
  });

  it("merges the buckets whose events are gone with the others", async () => {
    await ApplyEventRetention();

    const [{ calls, totalMs, averageMs, fastestMs, slowestMs }] =
      await routeDaysOf(tenantId).read({
        filter: [{ field: "route", op: "eq", value: "/a" }],
        groupBy: [],
      });

    assert.deepEqual(
      [calls, totalMs, averageMs, fastestMs, slowestMs],
      [3, 120, 40, 10, 80],
    );
  });

  it("purges the events of a bucket together, once its last instant expired", async () => {
    const calls = callsOf(tenantId);
    const middleOfDay = daysAgo(7, 12).getTime();
    await appended(calls, [
      { at: daysAgo(8), route: "/a" },
      { at: daysAgo(7), route: "/a" },
      { at: daysAgo(7, 23.99), route: "/a" },
    ]);
    const days = (Date.now() - middleOfDay) / MS_PER_DAY;
    eventsKept.set(tenantId, { days });

    await ApplyEventRetention();

    assert.equal(await calls.count({ to: daysAgo(7) }), 0);
    assert.equal(await calls.count({ from: daysAgo(7), to: daysAgo(6) }), 2);
  });

  it("does not count again an event sent again after its bucket expired", async () => {
    await ApplyEventRetention();
    const before = await routeDaysOf(tenantId).read();

    await appended(callsOf(tenantId), [old]);
    await callsOf(tenantId).append([{ at: daysAgo(49), route: "/a" }]);
    await assertBecomes(async () => {
      const rows = await routeDaysOf(tenantId).read({ from: daysAgo(49) });
      return rows.length;
    }, 2);
    assert.deepEqual(
      await routeDaysOf(tenantId).read({ to: daysAgo(49) }),
      before.slice(0, 2),
    );

    await ApplyEventRetention();
    assert.deepEqual(await callsByDay(tenantId), [
      "50 /a: 2",
      "50 /b: 1",
      "49 /a: 1",
      "5 /a: 1",
    ]);
  });
});

describe("the retention of a rollup", () => {
  let tenantId: string;

  beforeEach(async () => {
    tenantId = newWorkspace();
    await appended(callsOf(tenantId), [
      { at: daysAgo(100), route: "/a", caller: { id: "ada" } },
      { at: daysAgo(50), route: "/a", caller: { id: "ada" } },
      { at: daysAgo(5), route: "/a", caller: { id: "ada" } },
    ]);
    await assertBecomes(
      () => callsByDay(tenantId),
      ["100 /a: 1", "50 /a: 1", "5 /a: 1"],
    );
  });

  afterEach(() => {
    eventsKept.delete(tenantId);
    figuresKept.delete(tenantId);
  });

  it("deletes the rows it no longer keeps, those of the other rollups staying", async () => {
    eventsKept.set(tenantId, { days: 20 });
    figuresKept.set(tenantId, { days: 70 });
    await ApplyEventRetention();
    assert.deepEqual(await callsByDay(tenantId), ["50 /a: 1", "5 /a: 1"]);

    figuresKept.set(tenantId, "forever");
    await assertBecomes(() => callsByDay(tenantId), ["50 /a: 1", "5 /a: 1"]);
    await assertBecomes(async () => {
      const callers = await callerDaysOf(tenantId).read();
      return callers.map(({ start }) => start);
    }, [daysAgo(100), daysAgo(50), daysAgo(5)]);
  });

  it("is read again each time, for a workspace with no event left too", async () => {
    eventsKept.set(tenantId, { days: 1 });
    await ApplyEventRetention();
    assert.equal(await callsOf(tenantId).count(), 0);
    assert.deepEqual(await callsByDay(tenantId), [
      "100 /a: 1",
      "50 /a: 1",
      "5 /a: 1",
    ]);

    figuresKept.set(tenantId, { days: 20 });
    await ApplyEventRetention();

    figuresKept.set(tenantId, "forever");
    await assertBecomes(() => callsByDay(tenantId), ["5 /a: 1"]);
  });

  it("hides what it no longer keeps while the events are still there", async () => {
    figuresKept.set(tenantId, { days: 20 });

    assert.deepEqual(await callsByDay(tenantId), ["5 /a: 1"]);
    const [{ calls }] = await routeDaysOf(tenantId).read({
      from: daysAgo(200),
      groupBy: [],
    });
    assert.equal(calls, 1);
    assert.equal(await callsOf(tenantId).count(), 3);
  });

  it("refuses a retention that is no number of days, and still applies the others", async () => {
    eventsKept.set(tenantId, { days: 20 });
    figuresKept.set(tenantId, { days: 0 });

    await assert.rejects(routeDaysOf(tenantId).read(), /route_days/);
    await assert.rejects(ApplyEventRetention(), AggregateError);

    assert.equal(await callsOf(tenantId).count(), 1);
    figuresKept.delete(tenantId);
    assert.equal((await callsByDay(tenantId)).length, 3);
  });
});

describe("rollups of a purged workspace", () => {
  it("deletes its figures with its events, and those of no other workspace", async () => {
    const [mine, theirs] = [newWorkspace(), newWorkspace()];
    for (const tenantId of [mine, theirs]) {
      await appended(callsOf(tenantId), [
        { at: daysAgo(50), route: "/a", caller: { id: "ada" } },
        { at: daysAgo(5), route: "/a", caller: { id: "ada" } },
      ]);
      await assertBecomes(() => callsByDay(tenantId), ["50 /a: 1", "5 /a: 1"]);
      eventsKept.set(tenantId, { days: 20 });
    }
    await ApplyEventRetention();

    await PurgeWorkspace(mine);

    await assertBecomes(() => callsByDay(mine), []);
    await assertBecomes(() => callerDaysOf(mine).read(), []);
    assert.deepEqual(await callsByDay(theirs), ["50 /a: 1", "5 /a: 1"]);
  });
});
