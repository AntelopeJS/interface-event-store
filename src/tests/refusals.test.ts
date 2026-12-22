import assert from "node:assert/strict";

import { type EventStream, GetEventStream, PurgeWorkspace } from "../index";
import { at, newWorkspace, Visit } from "./helpers/streams";

const VISIT = { at: at("01:00:00"), page: "/a" };
const NOT_A_DATE = new Date(Number.NaN);

describe("refusals, before a call reaches the provider", () => {
  let visits: EventStream<Visit>;

  beforeEach(() => {
    visits = GetEventStream(Visit, newWorkspace());
  });

  it("refuses an event that does not fit its stream, and the batch with it", async () => {
    const undeclared = { ...VISIT, browser: "lynx" };
    const refused = [
      [undeclared, /browser is not a declared field/],
      [{ ...VISIT, duration: Number.NaN }, /duration must hold a number/],
      [{ ...VISIT, at: NOT_A_DATE }, /at must hold a date/],
      [{ ...VISIT, _id: "" }, /_id must be a non-empty string/],
      [{ ...VISIT, details: () => "Ada" }, /details must hold a json/],
      [{ ...VISIT, "actor.name": "Ada" }, /actor.name is not a declared field/],
    ] as const;

    for (const [event, problem] of refused) {
      await assert.rejects(visits.append([VISIT, event]), problem);
    }
    assert.equal(await visits.count(), 0);
  });

  it("refuses a filter on what is not filterable, or with the wrong type", async () => {
    const refused = [
      [{ field: "details", op: "ne", value: null }, /not @Filterable/],
      [{ field: "page.name", op: "eq", value: "a" }, /not a path into a json/],
      [{ field: "page", op: "eq", value: 3 }, /eq on the string page/],
      [{ field: "duration", op: "in", value: [1, "2"] }, /in on the number/],
      [{ field: "duration", op: "contains", value: "1" }, /contains on the/],
      [{ field: "actor.age", op: "gt", value: at("01:00:00") }, /gt on the/],
      [
        { any: [{ all: [{ field: "details", op: "eq", value: null }] }] },
        /not @Filterable/,
      ],
    ] as const;

    for (const [condition, problem] of refused) {
      await assert.rejects(visits.count({ filter: [condition] }), problem);
    }
    await assert.rejects(visits.count({ from: NOT_A_DATE }), /valid dates/);
  });

  it("refuses a page it cannot order or bound", async () => {
    const after = { time: VISIT.at, id: "a" };
    const refused = [
      [{ limit: 0 }, /limit must be an integer of 1 or more/],
      [{ limit: 1, offset: -1 }, /offset must be an integer of 0 or more/],
      [{ limit: 1, sort: { field: "actor" } }, /actor is json/],
      [{ limit: 1, sort: { field: "details" } }, /not @Filterable/],
      [{ limit: 1, after, offset: 1 }, /without offset/],
      [{ limit: 1, after, sort: { field: "page" } }, /in time order/],
      [{ limit: 1, after: { ...after, time: NOT_A_DATE } }, /after needs/],
      [{ limit: 1, after: { ...after, id: "" } }, /after needs/],
      [{ limit: 1, fields: ["page.name"] }, /not a path into a json/],
    ] as const;

    for (const [query, problem] of refused) {
      await assert.rejects(visits.read(query), problem);
    }
  });

  it("refuses a figure of the wrong type and a name used twice", async () => {
    await assert.rejects(
      visits.aggregate({ measures: { total: { sum: "page" } } }),
      /sum cannot take the string page/,
    );
    await assert.rejects(
      visits.aggregate({ measures: { total: { sum: "leftAt" } } }),
      /sum cannot take the date leftAt/,
    );
    await assert.rejects(
      visits.aggregate({
        groupBy: { same: "page" },
        measures: { same: "count" },
      }),
      /each used once/,
    );
  });

  it("refuses to purge or rewrite everything by leaving the match out", async () => {
    await assert.rejects(visits.purge({}), /needs from, to or filter/);
    await assert.rejects(
      visits.rewrite({ set: { page: "/erased" } }),
      /needs from, to or filter/,
    );
    await assert.rejects(
      visits.purge({ filter: [{ all: [] }, { any: [{ all: [] }] }] }),
      /needs from, to or filter/,
    );
  });

  it("refuses to rewrite the time of an event, a json path, or nothing", async () => {
    const to = at("02:00:00");
    const nested = { page: "/erased", "actor.name": null };

    await assert.rejects(
      visits.rewrite({ to, set: nested }),
      /actor.name is not a declared field/,
    );
    await assert.rejects(
      visits.rewrite({ to, set: { at: to } }),
      /at cannot be rewritten/,
    );
    await assert.rejects(visits.rewrite({ to, set: {} }), /needs a field/);
  });

  it("refuses to open or purge a workspace without its id", async () => {
    assert.throws(() => GetEventStream(Visit, ""), /the id of a workspace/);
    await assert.rejects(PurgeWorkspace(""), /the id of a workspace/);
  });
});
