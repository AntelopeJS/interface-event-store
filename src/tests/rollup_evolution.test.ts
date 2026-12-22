import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";

import {
  ApplyEventRetention,
  EventField,
  type EventRetention,
  type EventValue,
  Filterable,
  GetEventRollup,
  GetEventStream,
  IsIncompatibleStreamError,
  ProjectEvent,
  RegisterEventRollup,
  RegisterEventStream,
  TimeField,
  WorkspaceEvent,
} from "../index";
import { appended, assertBecomes } from "./helpers/appended";
import { daysAgo } from "./helpers/calls";
import { newWorkspace } from "./helpers/streams";
import { unchecked } from "./helpers/unchecked";

const newStreamName = () =>
  `conformance_rolled_${randomUUID().replaceAll("-", "")}`;

const kept = new Map<string, EventRetention>();

function declareStream(name: string) {
  @RegisterEventStream(name, {
    retention: (tenantId) => kept.get(tenantId) ?? "forever",
  })
  class Hit extends WorkspaceEvent {
    @TimeField() declare at: Date;
    @Filterable() @EventField("string") declare page: string;
    @EventField("number") declare ms?: number;
  }
  return Hit;
}

const declarePages = (name: string) =>
  RegisterEventRollup(declareStream(name), "pages", {
    every: "day",
    groupBy: { page: "page" },
    figures: { hits: "count", longest: { max: "ms" } },
    retention: "forever",
  });

const ROWS = [
  { start: daysAgo(50), page: "/a", hits: 1, longest: 7 },
  { start: daysAgo(5), page: "/a", hits: 1, longest: 3 },
  { start: daysAgo(5), page: "/b", hits: 1, longest: 1 },
];

async function seededStream(name: string, tenantId: string): Promise<void> {
  await appended(GetEventStream(declareStream(name), tenantId), [
    { at: daysAgo(50), page: "/a", ms: 7 },
    { at: daysAgo(5), page: "/a", ms: 3 },
    { at: daysAgo(5), page: "/b", ms: 1 },
  ]);
}

const pagesOf = (name: string, tenantId: string) =>
  GetEventRollup(declarePages(name), tenantId).read();

/** Seeds the stream, then lets the retention purge the oldest event. */
async function expiredStream(name: string, tenantId: string): Promise<void> {
  await seededStream(name, tenantId);
  await assertBecomes(() => pagesOf(name, tenantId), ROWS);
  kept.set(tenantId, { days: 20 });
  await ApplyEventRetention().finally(() => kept.delete(tenantId));
  assert.equal(await GetEventStream(declareStream(name), tenantId).count(), 2);
}

describe("declaration of a rollup", () => {
  it("refuses groups, figures and buckets that make no rollup", () => {
    const type = declareStream(newStreamName());
    const pages = {
      every: "day",
      groupBy: { page: "page" },
      figures: { hits: "count" },
      retention: "forever",
    } as const;
    const refused: [Record<string, EventValue>, RegExp][] = [
      [{ every: "week" }, /last an hour or a day/],
      [{ groupBy: { page: "path" } }, /path is not a declared field/],
      [{ groupBy: { id: "_id" } }, /cannot group on _id/],
      [{ groupBy: { day: "at" } }, /cannot group on at/],
      [{ groupBy: { start: "page" } }, /never start/],
      [{ groupBy: { hits: "page" } }, /names each group and figure once/],
      [{ groupBy: { "a.b": "page" } }, /letters, digits and underscores/],
      [{ figures: {} }, /needs a figure/],
      [{ figures: { total: { sum: "page" } } }, /sum cannot take the string/],
      [
        {
          figures: { slow: { count: [{ field: "ms", op: "eq", value: "3" }] } },
        },
        /eq on the number ms/,
      ],
    ];

    for (const [values, problem] of refused) {
      assert.throws(
        () =>
          RegisterEventRollup(type, "pages", unchecked({ ...pages }, values)),
        problem,
      );
    }
    RegisterEventRollup(type, "pages", pages);
    assert.throws(
      () => RegisterEventRollup(type, "pages", pages),
      /"pages" cannot name a rollup/,
    );
  });

  it("refuses a rollup of a project-wide stream that depends on a workspace", () => {
    @RegisterEventStream(newStreamName(), { retention: "forever" })
    class Wide extends ProjectEvent {
      @TimeField() declare at: Date;
    }

    assert.throws(
      () =>
        RegisterEventRollup(Wide, "days", {
          every: "day",
          groupBy: {},
          figures: { events: "count" },
          retention: (tenantId) => ({ days: tenantId.length }),
        }),
      /rollup days cannot depend on a workspace/,
    );
  });
});

describe("evolution of a rollup", () => {
  let name: string;
  let tenantId: string;

  beforeEach(() => {
    name = newStreamName();
    tenantId = newWorkspace();
  });

  it("counts the events its stream already holds", async () => {
    await seededStream(name, tenantId);

    await assertBecomes(() => pagesOf(name, tenantId), ROWS);
  });

  it("refuses a change of buckets, groups or figures, and keeps the rows", async () => {
    await expiredStream(name, tenantId);

    const type = declareStream(name);
    const changed = RegisterEventRollup(type, "pages", {
      every: "hour",
      groupBy: { ms: "ms", page: "ms" },
      figures: {
        hits: { count: [{ field: "page", op: "ne", value: "/b" }] },
      },
      retention: "forever",
    });
    const calls = [
      () => GetEventRollup(changed, tenantId).read(),
      () => GetEventStream(type, tenantId).count(),
      () => GetEventStream(type, tenantId).purge({ to: daysAgo(0) }),
    ];
    for (const call of calls) {
      await assert.rejects(call(), (error) => {
        assert.ok(IsIncompatibleStreamError(error));
        assert.deepEqual(error.changes, [
          "rollup pages: its buckets have another length",
          "rollup pages: group page read page and now reads ms",
          "rollup pages: group ms was added",
          "rollup pages: figure hits is computed in another way",
          "rollup pages: figure longest was removed",
        ]);
        return true;
      });
    }

    await assertBecomes(() => pagesOf(name, tenantId), ROWS);
  });

  it("adds a figure, empty where the events are gone", async () => {
    await expiredStream(name, tenantId);

    const grown = RegisterEventRollup(declareStream(name), "pages", {
      every: "day",
      groupBy: { page: "page" },
      figures: {
        hits: "count",
        longest: { max: "ms" },
        slow: { count: [{ field: "ms", op: "gte", value: 3 }] },
        average: { avg: "ms" },
      },
      retention: "forever",
    });

    await assertBecomes(
      () => GetEventRollup(grown, tenantId).read(),
      [
        { ...ROWS[0], slow: 0, average: null },
        { ...ROWS[1], slow: 1, average: 3 },
        { ...ROWS[2], slow: 0, average: 1 },
      ],
    );
  });
});

describe("a rollup no longer declared", () => {
  let name: string;
  let tenantId: string;

  beforeEach(async () => {
    name = newStreamName();
    tenantId = newWorkspace();
    await expiredStream(name, tenantId);
    declareStream(name);
    await ApplyEventRetention();
  });

  afterEach(() => {
    declarePages(name);
  });

  it("has its rows back once declared again", async () => {
    await assertBecomes(() => pagesOf(name, tenantId), ROWS);
  });

  it("is refused when it comes back changed", async () => {
    const type = declareStream(name);
    assert.equal(await GetEventStream(type, tenantId).count(), 2);

    RegisterEventRollup(type, "pages", {
      every: "day",
      groupBy: {},
      figures: { hits: "count", longest: { max: "ms" } },
      retention: "forever",
    });

    await assert.rejects(
      GetEventStream(type, tenantId).count(),
      /rollup pages: group page was removed/,
    );
  });

  it("loses the rows that a purge names", async () => {
    await GetEventStream(declareStream(name), tenantId).purge({
      filter: [{ field: "page", op: "eq", value: "/a" }],
    });

    await assertBecomes(() => pagesOf(name, tenantId), [ROWS[2]]);
  });
});
