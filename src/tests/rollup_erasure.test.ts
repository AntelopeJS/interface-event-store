import { ApplyEventRetention, type EventMatch } from "../index";
import { appended, assertBecomes } from "./helpers/appended";
import {
  type Call,
  callerDaysOf,
  callsByDay,
  callsOf,
  daysAgo,
  eventsKept,
} from "./helpers/calls";
import { newWorkspace } from "./helpers/streams";

const ADA = { id: "ada" };
const BOB = { id: "bob" };
const ERASED = { id: "erased" };
const ofAda = { field: "caller.id", op: "eq", value: "ada" } as const;

/** The calls each caller made of each route, the buckets whose events are gone apart. */
async function callers(tenantId: string): Promise<string[]> {
  const rows = await callerDaysOf(tenantId).read();
  return rows.map(({ start, caller, route, calls }) => {
    const bucket = start < daysAgo(20) ? "gone" : "open";
    return `${bucket} ${String(caller)} ${route}: ${calls}`;
  });
}

const BEFORE = [
  "gone ada /a: 2",
  "gone ada /b: 1",
  "gone bob /a: 1",
  "gone erased /a: 4",
  "open ada /a: 1",
  "open bob /a: 1",
];

describe("rollups after a purge or a rewrite", () => {
  let tenantId: string;

  beforeEach(async () => {
    tenantId = newWorkspace();
    const erased = { at: daysAgo(50), route: "/a", caller: ERASED };
    await appended(callsOf(tenantId), [
      { at: daysAgo(50), route: "/a", caller: ADA },
      { at: daysAgo(50), route: "/a", caller: ADA },
      { at: daysAgo(50), route: "/b", caller: ADA },
      { at: daysAgo(50), route: "/a", caller: BOB },
      ...[1, 2, 3, 4].map(() => erased),
      { at: daysAgo(5), route: "/a", caller: ADA },
      { at: daysAgo(5), route: "/a", caller: BOB },
    ]);
    await assertBecomes(() => callers(tenantId), BEFORE);
    eventsKept.set(tenantId, { days: 20 });
    await ApplyEventRetention();
  });

  afterEach(() => {
    eventsKept.delete(tenantId);
  });

  it("drops the figures of what a purge names by a group, events gone or not", async () => {
    await callsOf(tenantId).purge({ filter: [ofAda] });

    await assertBecomes(
      () => callers(tenantId),
      ["gone bob /a: 1", "gone erased /a: 4", "open bob /a: 1"],
    );
    await assertBecomes(
      () => callsByDay(tenantId),
      ["50 /a: 7", "50 /b: 1", "5 /a: 1"],
    );
  });

  it("renames the rows of a rewritten group, events gone or not, adding up those that meet", async () => {
    await callsOf(tenantId).rewrite({
      filter: [ofAda],
      set: { caller: ERASED },
    });

    await assertBecomes(
      () => callers(tenantId),
      [
        "gone bob /a: 1",
        "gone erased /a: 6",
        "gone erased /b: 1",
        "open bob /a: 1",
        "open erased /a: 1",
      ],
    );
  });

  it("empties a group whose field a rewrite empties", async () => {
    await callsOf(tenantId).rewrite({
      filter: [{ field: "caller.id", op: "in", value: ["ada", "erased"] }],
      set: { caller: null },
    });

    await assertBecomes(
      () => callers(tenantId),
      [
        "gone null /a: 6",
        "gone null /b: 1",
        "gone bob /a: 1",
        "open null /a: 1",
        "open bob /a: 1",
      ],
    );
  });

  const reaches: [string, EventMatch<Call>, string[]][] = [
    [
      "every condition on a group",
      { filter: [ofAda, { field: "route", op: "eq", value: "/b" }] },
      BEFORE.filter((row) => row !== "gone ada /b: 1"),
    ],
    [
      "one of several conditions on a group",
      { filter: [{ any: [ofAda, { field: "_id", op: "eq", value: "none" }] }] },
      BEFORE.filter((row) => !row.includes("ada")),
    ],
    [
      "a condition on a field without group: the events alone",
      { filter: [ofAda, { field: "_id", op: "ne", value: "none" }] },
      BEFORE.filter((row) => row !== "open ada /a: 1"),
    ],
    [
      "whole buckets",
      { from: daysAgo(50), to: daysAgo(49), filter: [ofAda] },
      BEFORE.filter((row) => !row.startsWith("gone ada")),
    ],
    [
      "a part of a bucket: its events alone",
      { from: daysAgo(50, 1), to: daysAgo(5, 1), filter: [ofAda] },
      BEFORE.filter((row) => row !== "open ada /a: 1"),
    ],
    [
      "a range without filter",
      { to: daysAgo(5) },
      BEFORE.filter((row) => row.startsWith("open")),
    ],
  ];
  for (const [what, match, expected] of reaches) {
    it(`follows a purge of ${what}`, async () => {
      await callsOf(tenantId).purge(match);

      await assertBecomes(() => callers(tenantId), expected);
    });
  }
});
