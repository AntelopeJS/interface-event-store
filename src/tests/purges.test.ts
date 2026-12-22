import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";

import { type EventStream, GetEventStream, PurgeWorkspace } from "../index";
import { appended } from "./helpers/appended";
import { at, newWorkspace, RequestLog, Send, Visit } from "./helpers/streams";

async function pagesOf(visits: EventStream<Visit>): Promise<string[]> {
  const { events } = await visits.read({
    sort: { direction: "asc" },
    limit: 10,
  });
  return events.map(({ page }) => page);
}

describe("purges", () => {
  let workspace: string;
  let mine: EventStream<Visit>;
  let theirs: EventStream<Visit>;

  beforeEach(async () => {
    workspace = newWorkspace();
    mine = GetEventStream(Visit, workspace);
    theirs = GetEventStream(Visit, newWorkspace());
    for (const visits of [mine, theirs]) {
      await appended(visits, [
        { at: at("01:00:00"), page: "/old" },
        { at: at("02:00:00"), page: "/limit" },
        { at: at("03:00:00"), page: "/new" },
      ]);
    }
  });

  it("deletes what is before a date, in one workspace", async () => {
    await mine.purge({ to: at("02:00:00") });

    assert.deepEqual(await pagesOf(mine), ["/limit", "/new"]);
    assert.equal(await mine.count(), 2);
    assert.deepEqual(await pagesOf(theirs), ["/old", "/limit", "/new"]);
  });

  it("deletes what a filter matches", async () => {
    await mine.purge({
      from: at("01:30:00"),
      filter: [{ field: "page", op: "contains", value: "l" }],
    });

    assert.deepEqual(await pagesOf(mine), ["/old", "/new"]);
  });

  it("deletes a workspace from every stream but the project-wide ones", async () => {
    const mySends = GetEventStream(Send, workspace);
    await appended(mySends, [{ at: at("01:00:00"), email: "ada@example.com" }]);
    const requests = GetEventStream(RequestLog);
    const run = randomUUID();
    await appended(requests, [{ at: at("01:00:00"), run, uri: workspace }]);

    await PurgeWorkspace(workspace);

    assert.equal(await mine.count(), 0);
    assert.equal(await mySends.count(), 0);
    assert.equal(await theirs.count(), 3);
    assert.equal(
      await requests.count({
        filter: [{ field: "run", op: "eq", value: run }],
      }),
      1,
    );
  });
});
