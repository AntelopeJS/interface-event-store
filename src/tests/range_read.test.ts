import assert from "node:assert/strict";

import {
  type EventCondition,
  type EventPath,
  type EventStream,
  GetEventStream,
} from "../index";
import { appended } from "./helpers/appended";
import { at, newWorkspace, Visit } from "./helpers/streams";

const VISITS = [
  {
    at: at("01:00:00"),
    page: "/Pricing",
    duration: 10,
    leftAt: at("01:10:00"),
    actor: { kind: "user", name: "Ada", age: 36, trusted: true },
  },
  {
    at: at("02:00:00"),
    page: "/pricing",
    duration: 0,
    leftAt: at("02:20:00"),
    actor: { kind: "user", name: "ADAM", age: "36", trusted: false },
  },
  {
    at: at("03:00:00"),
    page: "/50%_off",
    duration: 20.5,
    actor: { kind: "bot" },
  },
  { at: at("04:00:00"), page: "/50 off.html" },
];

type Condition = EventCondition<EventPath<Visit>>;

const CASES: [title: string, filter: Condition[], hours: number[]][] = [
  ["eq is exact", [{ field: "page", op: "eq", value: "/pricing" }], [2]],
  ["eq 0 is not empty", [{ field: "duration", op: "eq", value: 0 }], [2]],
  ["eq null", [{ field: "duration", op: "eq", value: null }], [4]],
  ["ne null", [{ field: "duration", op: "ne", value: null }], [1, 2, 3]],
  ["ne keeps empty", [{ field: "duration", op: "ne", value: 0 }], [1, 3, 4]],
  ["in", [{ field: "duration", op: "in", value: [10, 20.5, 99] }], [1, 3]],
  ["in nothing", [{ field: "duration", op: "in", value: [] }], []],
  ["lt", [{ field: "duration", op: "lt", value: 10 }], [2]],
  ["lte", [{ field: "duration", op: "lte", value: 10 }], [1, 2]],
  ["gt", [{ field: "duration", op: "gt", value: 10 }], [3]],
  ["gte", [{ field: "duration", op: "gte", value: 10 }], [1, 3]],
  ["a date", [{ field: "leftAt", op: "gt", value: at("01:10:00") }], [2]],
  ["the time", [{ field: "at", op: "lte", value: at("02:00:00") }], [1, 2]],
  [
    "contains ignores case",
    [{ field: "page", op: "contains", value: "PRIC" }],
    [1, 2],
  ],
  [
    "contains takes % and _ literally",
    [{ field: "page", op: "contains", value: "0%_o" }],
    [3],
  ],
  [
    "contains takes . literally",
    [{ field: "page", op: "contains", value: "0.off" }],
    [],
  ],
  [
    "notContains",
    [{ field: "page", op: "notContains", value: "pricing" }],
    [3, 4],
  ],
  ["a path", [{ field: "actor.kind", op: "eq", value: "user" }], [1, 2]],
  [
    "ne on a path keeps empty",
    [{ field: "actor.name", op: "ne", value: "Ada" }],
    [2, 3, 4],
  ],
  [
    "eq null on a path",
    [{ field: "actor.name", op: "eq", value: null }],
    [3, 4],
  ],
  [
    "contains on a path",
    [{ field: "actor.name", op: "contains", value: "ada" }],
    [1, 2],
  ],
  [
    "notContains on a path keeps empty",
    [{ field: "actor.name", op: "notContains", value: "m" }],
    [1, 3, 4],
  ],
  ["a number is no text", [{ field: "actor.age", op: "eq", value: 36 }], [1]],
  ["a text is no number", [{ field: "actor.age", op: "gte", value: 1 }], [1]],
  ["a boolean", [{ field: "actor.trusted", op: "eq", value: false }], [2]],
  [
    "every condition of the filter",
    [
      { field: "page", op: "contains", value: "pricing" },
      { field: "duration", op: "gt", value: 0 },
    ],
    [1],
  ],
  [
    "any of all",
    [
      {
        any: [
          {
            all: [
              { field: "page", op: "contains", value: "pricing" },
              { field: "duration", op: "eq", value: 0 },
            ],
          },
          { field: "actor", op: "eq", value: null },
        ],
      },
    ],
    [2, 4],
  ],
  ["any of nothing", [{ any: [] }], []],
];

describe("range read", () => {
  let visits: EventStream<Visit>;

  before(async () => {
    visits = GetEventStream(Visit, newWorkspace());
    await appended(visits, VISITS);
  });

  it("includes from, excludes to, and gives the newest first", async () => {
    const { events } = await visits.read({
      from: at("01:00:00"),
      to: at("03:00:00"),
      limit: 10,
    });

    assert.deepEqual(
      events.map((event) => event.at),
      [at("02:00:00"), at("01:00:00")],
    );
  });

  for (const [title, filter, hours] of CASES) {
    it(`filters: ${title}`, async () => {
      const { events } = await visits.read({
        filter,
        sort: { direction: "asc" },
        limit: 10,
      });

      assert.deepEqual(
        events.map((event) => event.at.getUTCHours()),
        hours,
      );
    });
  }

  it("reads an array in json by index, and an object by name", async () => {
    const tagged = GetEventStream(Visit, newWorkspace());
    const tags = {
      first: ["a", "b"],
      second: ["b", "a"],
      named: { 0: "a", length: 2 },
      "other name": { x: "a" },
      none: [],
    };
    await appended(
      tagged,
      Object.entries(tags).map(([page, each]) => ({
        at: at("01:00:00"),
        page,
        actor: { kind: "user", tags: each },
      })),
    );
    const pagesWhere = async (
      field: EventPath<Visit>,
      value: string | number | null,
    ) => {
      const { events } = await tagged.read({
        filter: [{ field, op: "eq", value }],
        limit: 10,
      });
      return events.map(({ page }) => page).sort();
    };

    assert.deepEqual(await pagesWhere("actor.tags.0", "a"), ["first", "named"]);
    assert.deepEqual(await pagesWhere("actor.tags.1", "a"), ["second"]);
    assert.deepEqual(await pagesWhere("actor.tags.0", null), [
      "none",
      "other name",
    ]);
    assert.deepEqual(await pagesWhere("actor.tags.length", 2), ["named"]);
  });

  it("applies the range and the filter to a count too", async () => {
    const counted = await visits.count({
      from: at("01:00:00.001"),
      filter: [{ field: "actor.kind", op: "ne", value: null }],
    });

    assert.deepEqual(counted, 2);
  });

  it("returns only the fields and paths asked for, with the id and the time", async () => {
    const { events } = await visits.read({
      to: at("04:00:00"),
      sort: { direction: "asc" },
      limit: 10,
      fields: ["duration", "actor.name", "actor.trusted"],
    });

    assert.deepEqual(
      events.map(({ _id, ...picked }) => picked),
      [
        {
          at: at("01:00:00"),
          duration: 10,
          actor: { name: "Ada", trusted: true },
        },
        {
          at: at("02:00:00"),
          duration: 0,
          actor: { name: "ADAM", trusted: false },
        },
        { at: at("03:00:00"), duration: 20.5 },
      ],
    );
  });
});
