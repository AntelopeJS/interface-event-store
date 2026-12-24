import assert from "node:assert/strict";

import {
  type EventCondition,
  type EventDirection,
  type EventStream,
  GetEventStream,
} from "../index";
import { appended } from "./helpers/appended";
import { at, newWorkspace, Visit } from "./helpers/streams";

describe("boolean fields", () => {
  let visits: EventStream<Visit>;

  beforeEach(async () => {
    visits = GetEventStream(Visit, newWorkspace());
    await appended(visits, [
      { at: at("01:00:00"), page: "t", bounced: true },
      { at: at("02:00:00"), page: "f", bounced: false },
      { at: at("03:00:00"), page: "e" },
      { at: at("04:00:00"), page: "g", bounced: false },
    ]);
  });

  const pagesOf = async (
    condition: EventCondition<"bounced">,
    direction: EventDirection = "asc",
  ) => {
    const { events } = await visits.read({
      filter: [condition],
      sort: { direction },
      limit: 10,
    });
    return events.map(({ page }) => page).join("");
  };

  it("filters on true, on false and on empty", async () => {
    const field = "bounced";

    assert.equal(await pagesOf({ field, op: "eq", value: true }), "t");
    assert.equal(await pagesOf({ field, op: "eq", value: false }), "fg");
    assert.equal(await pagesOf({ field, op: "eq", value: null }), "e");
    assert.equal(await pagesOf({ field, op: "ne", value: true }), "feg");
    assert.equal(await pagesOf({ field, op: "ne", value: false }), "te");
    assert.equal(await pagesOf({ field, op: "ne", value: null }), "tfg");
    assert.equal(await pagesOf({ field, op: "in", value: [false] }), "fg");
    assert.equal(
      await pagesOf({ field, op: "in", value: [true, false] }),
      "tfg",
    );
  });

  it("groups by true, false and empty", async () => {
    const rows = await visits.aggregate({
      groupBy: { bounced: "bounced" },
      measures: { visits: "count" },
    });

    assert.deepEqual(
      new Map(rows.map((row) => [row.bounced, row.visits])),
      new Map([
        [true, 1],
        [false, 2],
        [null, 1],
      ]),
    );
  });

  it("sorts empty, then false, then true, and back", async () => {
    const sorted = async (direction: EventDirection) => {
      const { events } = await visits.read({
        sort: { field: "bounced", direction },
        limit: 10,
      });
      return events.map(({ page }) => page).join("");
    };

    assert.equal(await sorted("asc"), "efgt");
    assert.equal(await sorted("desc"), "tgfe");
  });

  it("keeps a false written by a rewrite", async () => {
    await visits.rewrite({
      filter: [{ field: "page", op: "eq", value: "t" }],
      set: { bounced: false },
    });

    assert.equal(
      await pagesOf({ field: "bounced", op: "eq", value: false }),
      "tfg",
    );
  });
});
