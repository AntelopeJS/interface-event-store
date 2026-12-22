import assert from "node:assert/strict";

import { type EventStream, GetEventStream } from "../index";
import { appended } from "./helpers/appended";
import { at, newWorkspace, Visit } from "./helpers/streams";

async function seededVisits(): Promise<EventStream<Visit>> {
  const visits = GetEventStream(Visit, newWorkspace());
  await appended(visits, [
    {
      at: at("01:00:00"),
      page: "/a",
      duration: 10,
      leftAt: at("01:30:00"),
      actor: { kind: "user", age: 30 },
    },
    {
      at: at("01:59:59.999"),
      page: "/a",
      duration: 2.5,
      leftAt: at("05:00:00"),
      actor: { kind: "user", age: "unknown" },
    },
    {
      at: at("02:00:00"),
      page: "/a",
      actor: { kind: "bot", age: 50 },
    },
    { at: at("23:30:00"), page: "/b", duration: -4 },
    { at: new Date("2026-03-11T00:00:00Z"), page: "/b", duration: 0 },
  ]);
  return visits;
}

describe("aggregates", () => {
  let visits: EventStream<Visit>;

  before(async () => {
    visits = await seededVisits();
  });

  it("computes figures over every matching event, skipping empty fields", async () => {
    const figures: {
      visits: number;
      total: number;
      average: number | null;
      shortest: number | null;
      longest: number | null;
      firstLeft: Date | null;
      lastLeft: Date | null;
    }[] = await visits.aggregate({
      measures: {
        visits: "count",
        total: { sum: "duration" },
        average: { avg: "duration" },
        shortest: { min: "duration" },
        longest: { max: "duration" },
        firstLeft: { min: "leftAt" },
        lastLeft: { max: "leftAt" },
      },
    });

    assert.deepEqual(figures, [
      {
        visits: 5,
        total: 8.5,
        average: 2.125,
        shortest: -4,
        longest: 10,
        firstLeft: at("01:30:00"),
        lastLeft: at("05:00:00"),
      },
    ]);
  });

  it("gives one row when nothing matches, and none when grouped", async () => {
    const query = {
      from: new Date("2027-01-01T00:00:00Z"),
      measures: {
        visits: "count",
        total: { sum: "duration" },
        average: { avg: "duration" },
        lastLeft: { max: "leftAt" },
      },
    } as const;

    assert.deepEqual(await visits.aggregate(query), [
      { visits: 0, total: 0, average: null, lastLeft: null },
    ]);
    assert.deepEqual(
      await visits.aggregate({ ...query, groupBy: { page: "page" } }),
      [],
    );
  });

  it("groups by a field of the events in the range", async () => {
    const rows = await visits.aggregate({
      to: new Date("2026-03-11T00:00:00Z"),
      groupBy: { name: "page" },
      measures: { visits: "count", total: { sum: "duration" } },
    });

    assert.deepEqual(
      rows.sort((left, right) => right.visits - left.visits),
      [
        { name: "/a", visits: 3, total: 12.5 },
        { name: "/b", visits: 1, total: -4 },
      ],
    );
  });

  it("groups by a json path, null where it is empty, and skips what is no number", async () => {
    const rows = await visits.aggregate({
      groupBy: { kind: "actor.kind" },
      measures: { oldest: { max: "actor.age" }, ages: { sum: "actor.age" } },
    });

    assert.deepEqual(
      new Map(rows.map(({ kind, ...figures }) => [kind, figures])),
      new Map([
        ["user", { oldest: 30, ages: 30 }],
        ["bot", { oldest: 50, ages: 50 }],
        [null, { oldest: null, ages: 0 }],
      ]),
    );
  });
});

describe("aggregates by time", () => {
  let visits: EventStream<Visit>;

  before(async () => {
    visits = await seededVisits();
  });

  for (const { every, starts } of [
    {
      every: "hour",
      starts: [
        [at("01:00:00"), 2],
        [at("02:00:00"), 1],
        [at("23:00:00"), 1],
        [new Date("2026-03-11T00:00:00Z"), 1],
      ],
    },
    {
      every: "day",
      starts: [
        [new Date("2026-03-10T00:00:00Z"), 4],
        [new Date("2026-03-11T00:00:00Z"), 1],
      ],
    },
  ] as const) {
    it(`groups by ${every}`, async () => {
      const rows = await visits.aggregate({
        groupBy: { start: { every } },
        measures: { visits: "count" },
      });

      assert.deepEqual(
        rows
          .sort((left, right) => left.start.getTime() - right.start.getTime())
          .map((row) => [row.start, row.visits]),
        starts,
      );
    });
  }

  it("counts days from another midnight when given an origin", async () => {
    const rows = await visits.aggregate({
      groupBy: {
        start: { every: "day", origin: new Date("2026-01-01T23:00:00Z") },
      },
      measures: { visits: "count" },
    });

    assert.deepEqual(
      rows
        .sort((left, right) => left.start.getTime() - right.start.getTime())
        .map((row) => [row.start, row.visits]),
      [
        [new Date("2026-03-09T23:00:00Z"), 3],
        [at("23:00:00"), 2],
      ],
    );
  });

  it("groups by several values at once", async () => {
    const rows = await visits.aggregate({
      filter: [{ field: "actor", op: "ne", value: null }],
      groupBy: { hour: { every: "hour" }, kind: "actor.kind" },
      measures: { visits: "count" },
    });

    assert.deepEqual(
      rows.sort((left, right) => right.visits - left.visits),
      [
        { hour: at("01:00:00"), kind: "user", visits: 2 },
        { hour: at("02:00:00"), kind: "bot", visits: 1 },
      ],
    );
  });
});
