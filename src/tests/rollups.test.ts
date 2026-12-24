import { randomUUID } from "node:crypto";

import {
  EventField,
  GetEventRollup,
  GetEventStream,
  ProjectEvent,
  RegisterEventRollup,
  RegisterEventStream,
  TimeField,
} from "../index";
import { appended, assertBecomes } from "./helpers/appended";
import {
  callerDaysOf,
  CallHours,
  callsByDay,
  callsOf,
  daysAgo,
  routeDaysOf,
} from "./helpers/calls";
import { newWorkspace } from "./helpers/streams";

@RegisterEventStream("conformance_jobs", { retention: "forever" })
class Job extends ProjectEvent {
  @TimeField() declare at: Date;
  @EventField("string") declare run: string;
}

const JobDays = RegisterEventRollup(Job, "job_days", {
  every: "day",
  groupBy: { run: "run" },
  figures: { jobs: "count" },
  retention: "forever",
});

const NOTHING = {
  failures: 0,
  totalMs: 0,
  averageMs: null,
  fastestMs: null,
  slowestMs: null,
  lastEnded: null,
  open: 0,
};

describe("rollups", () => {
  let tenantId: string;

  beforeEach(() => {
    tenantId = newWorkspace();
  });

  it("keeps the figures of each group and day, counting only the events a figure asks for", async () => {
    await callsOf(tenantId).append([
      { at: daysAgo(2), route: "/a", status: 200, ms: 30 },
      {
        at: daysAgo(2, 23.999),
        route: "/a",
        status: 503,
        ms: 10,
        endedAt: daysAgo(1, 1),
      },
      { at: daysAgo(2, 5), route: "/a", status: 404, endedAt: daysAgo(2, 6) },
      { at: daysAgo(2, 5), route: "/b" },
      { at: daysAgo(1), route: "/a", status: 600 },
    ]);

    await assertBecomes(
      () => routeDaysOf(tenantId).read(),
      [
        {
          start: daysAgo(2),
          route: "/a",
          calls: 3,
          failures: 1,
          totalMs: 40,
          averageMs: 20,
          fastestMs: 10,
          slowestMs: 30,
          lastEnded: daysAgo(1, 1),
          open: 0,
        },
        { start: daysAgo(2), route: "/b", calls: 1, ...NOTHING },
        { start: daysAgo(1), route: "/a", calls: 1, ...NOTHING },
      ],
    );
  });

  it("counts an event sent twice once", async () => {
    const calls = callsOf(tenantId);
    const call = { _id: randomUUID(), at: daysAgo(1), route: "/a", ms: 10 };
    await appended(calls, [call]);
    await assertBecomes(() => callsByDay(tenantId), ["1 /a: 1"]);

    await calls.append([call]);
    await calls.append([call, { at: daysAgo(1), route: "/b" }]);

    await assertBecomes(() => callsByDay(tenantId), ["1 /a: 1", "1 /b: 1"]);
  });

  it("counts a late event in the bucket of its date", async () => {
    const calls = callsOf(tenantId);
    await calls.append([
      { at: daysAgo(40), route: "/a" },
      { at: daysAgo(0), route: "/a" },
    ]);
    await assertBecomes(() => callsByDay(tenantId), ["40 /a: 1", "0 /a: 1"]);

    await calls.append([
      { at: daysAgo(40, 12), route: "/a" },
      { at: daysAgo(41), route: "/a" },
    ]);

    await assertBecomes(
      () => callsByDay(tenantId),
      ["41 /a: 1", "40 /a: 2", "0 /a: 1"],
    );
  });

  it("adds up a figure that goes down", async () => {
    const calls = callsOf(tenantId);
    const openByDay = async () => {
      const rows = await routeDaysOf(tenantId).read();
      return rows.map(({ open }) => open);
    };
    await calls.append([
      { at: daysAgo(2), route: "/a", open: 1 },
      { at: daysAgo(2), route: "/a", open: 1 },
    ]);
    await assertBecomes(openByDay, [2]);

    await calls.append([
      { at: daysAgo(2, 1), route: "/a", open: -1 },
      { at: daysAgo(1), route: "/a", open: -1 },
    ]);

    await assertBecomes(openByDay, [1, -1]);
  });

  it("belongs to one workspace, or to the project", async () => {
    const other = newWorkspace();
    const run = randomUUID();
    await callsOf(tenantId).append([{ at: daysAgo(1), route: "/a" }]);
    await callsOf(other).append([{ at: daysAgo(1), route: "/b" }]);
    await GetEventStream(Job).append([
      { at: daysAgo(1), run },
      { at: daysAgo(1), run: randomUUID() },
    ]);

    await assertBecomes(() => callsByDay(tenantId), ["1 /a: 1"]);
    await assertBecomes(() => callsByDay(other), ["1 /b: 1"]);
    await assertBecomes(
      () =>
        GetEventRollup(JobDays).read({
          filter: [{ field: "run", op: "eq", value: run }],
        }),
      [{ start: daysAgo(1), run, jobs: 1 }],
    );
  });
});

describe("groups and buckets of a rollup", () => {
  it("has buckets of an hour, and rows without a group", async () => {
    const tenantId = newWorkspace();
    await callsOf(tenantId).append([
      { at: daysAgo(1, 1), route: "/a" },
      { at: daysAgo(1, 1.999), route: "/b" },
      { at: daysAgo(1, 2), route: "/a" },
    ]);

    await assertBecomes(
      () => GetEventRollup(CallHours, tenantId).read(),
      [
        { start: daysAgo(1, 1), calls: 2 },
        { start: daysAgo(1, 2), calls: 1 },
      ],
    );
  });

  it("groups on a json path, null where it is empty", async () => {
    const tenantId = newWorkspace();
    await callsOf(tenantId).append([
      { at: daysAgo(1), route: "/a", caller: { id: "ada" } },
      { at: daysAgo(1), route: "/a" },
    ]);

    await assertBecomes(
      () => callerDaysOf(tenantId).read(),
      [
        { start: daysAgo(1), caller: null, route: "/a", calls: 1 },
        { start: daysAgo(1), caller: "ada", route: "/a", calls: 1 },
      ],
    );
  });
});
