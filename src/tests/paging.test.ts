import assert from "node:assert/strict";

import {
  type EventCursor,
  type EventDirection,
  type EventStream,
  GetEventStream,
} from "../index";
import { appended } from "./helpers/appended";
import { at, newWorkspace, Visit } from "./helpers/streams";

async function readThrough(
  visits: EventStream<Visit>,
  direction: EventDirection,
  limit: number,
): Promise<string[][]> {
  const pages: string[][] = [];
  let after: EventCursor | undefined;
  do {
    const { events, next } = await visits.read({
      sort: { direction },
      limit,
      after,
    });
    pages.push(events.map(({ page }) => page));
    after = next;
  } while (after && pages.length < 20);
  return pages;
}

describe("paging", () => {
  let visits: EventStream<Visit>;
  let workspace: string;

  beforeEach(async () => {
    workspace = newWorkspace();
    visits = GetEventStream(Visit, workspace);
    await appended(visits, [
      { _id: `${workspace}-c`, at: at("02:00:00"), page: "c", duration: 5 },
      { _id: `${workspace}-e`, at: at("03:00:00"), page: "y", duration: 1 },
      { _id: `${workspace}-b`, at: at("02:00:00"), page: "b", duration: 5 },
      { _id: `${workspace}-z`, at: at("01:00:00"), page: "a", duration: 9 },
      { _id: `${workspace}-d`, at: at("02:00:00"), page: "d" },
      { _id: `${workspace}-f`, at: at("04:00:00"), page: "x", duration: 5 },
    ]);
  });

  it("walks events of one date once each, in both directions", async () => {
    assert.deepEqual(await readThrough(visits, "asc", 2), [
      ["a", "b"],
      ["c", "d"],
      ["y", "x"],
    ]);
    assert.deepEqual(await readThrough(visits, "desc", 4), [
      ["x", "y", "d", "c"],
      ["b", "a"],
    ]);
  });

  it("goes on after the last event read when newer ones arrive", async () => {
    const first = await visits.read({ limit: 2 });
    await appended(visits, [{ at: at("05:00:00"), page: "new" }]);

    const second = await visits.read({ limit: 2, after: first.next });

    assert.deepEqual(
      [...first.events, ...second.events].map(({ page }) => page),
      ["x", "y", "d", "c"],
    );
  });

  it("goes on after the last event read when that one was purged", async () => {
    const first = await visits.read({ limit: 3 });
    await visits.purge({
      filter: [{ field: "_id", op: "eq", value: `${workspace}-d` }],
    });

    const second = await visits.read({ limit: 3, after: first.next });

    assert.deepEqual(
      second.events.map(({ page }) => page),
      ["c", "b", "a"],
    );
    assert.equal(second.next, undefined);
  });

  it("numbers pages with an offset", async () => {
    const { events } = await visits.read({ limit: 2, offset: 3 });

    assert.deepEqual(
      events.map(({ page }) => page),
      ["c", "b"],
    );
    assert.deepEqual(await visits.read({ limit: 2, offset: 6 }), {
      events: [],
    });
  });

  it("stops counting at the limit", async () => {
    assert.equal(await visits.count({ limit: 4 }), 4);
    assert.equal(await visits.count({ limit: 7 }), 6);
  });

  it("sorts on a declared field, then on the time and the id, empty before any value", async () => {
    const sorted = async (
      field: "duration" | "page",
      direction: EventDirection,
    ) => {
      const { events } = await visits.read({
        sort: { field, direction },
        limit: 10,
      });
      return events.map(({ page }) => page).join("");
    };

    assert.equal(await sorted("duration", "asc"), "dybcxa");
    assert.equal(await sorted("duration", "desc"), "axcbyd");
    assert.equal(await sorted("page", "desc"), "yxdcba");
  });

  it("walks the ids whatever the time", async () => {
    const { events } = await visits.read({
      filter: [{ field: "_id", op: "gt", value: `${workspace}-b` }],
      sort: { field: "_id", direction: "asc" },
      limit: 10,
    });

    assert.deepEqual(
      events.map(({ page }) => page),
      ["c", "d", "y", "x", "a"],
    );
  });

  it("pages a declared sort with an offset, without a cursor", async () => {
    const page = await visits.read({
      sort: { field: "duration", direction: "desc" },
      offset: 1,
      limit: 3,
    });

    assert.deepEqual(
      page.events.map(({ page: name }) => name),
      ["x", "c", "b"],
    );
    assert.equal(page.next, undefined);
  });

  it("exports every matching event page by page, oldest first", async () => {
    const pages: string[][] = [];
    for await (const events of visits.export({
      from: at("02:00:00"),
      pageSize: 2,
    })) {
      pages.push(events.map(({ page }) => page));
    }

    assert.deepEqual(pages, [["b", "c"], ["d", "y"], ["x"]]);
  });
});
