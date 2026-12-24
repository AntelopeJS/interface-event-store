import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";

import { GetEventStream } from "../index";
import { appended } from "./helpers/appended";
import { at, newWorkspace, RequestLog, Visit } from "./helpers/streams";

describe("append", () => {
  it("returns an id per event, and a batch of one date reads back in its order", async () => {
    const visits = GetEventStream(Visit, newWorkspace());
    const pages = Array.from({ length: 20 }, (_, index) => `/page-${index}`);

    const ids = await appended(
      visits,
      pages.map((page) => ({ at: at("08:00:00"), page })),
    );

    const { events } = await visits.read({
      sort: { direction: "asc" },
      limit: 50,
    });
    assert.deepEqual(
      events.map(({ page }) => page),
      pages,
    );
    assert.deepEqual(
      events.map(({ _id }) => _id),
      ids,
    );
  });

  it("stores an event appended again under its id once", async () => {
    const visits = GetEventStream(Visit, newWorkspace());
    const visit = { _id: randomUUID(), at: at("08:00:00"), page: "/twice" };
    assert.deepEqual(await appended(visits, [visit]), [visit._id]);

    await appended(visits, [visit, { at: at("09:00:00"), page: "/last" }]);

    assert.equal(await visits.count(), 2);
    const { events } = await visits.read({ limit: 10 });
    assert.deepEqual(
      events.map(({ page }) => page),
      ["/last", "/twice"],
    );
  });

  it("reads each type back as written and leaves empty fields out", async () => {
    const visits = GetEventStream(Visit, newWorkspace());
    const full = {
      at: at("08:00:00.123"),
      page: "Été 🚀 'quoted' \\ \n",
      duration: -12.75,
      leftAt: at("23:59:59.999"),
      bounced: false,
      actor: { kind: "user", name: "", age: 0, trusted: false },
      details: { list: [1, "two", false, null, { deep: { er: [] } }] },
    };

    const [fullId, lone, bareId] = await appended(visits, [
      full,
      {
        at: at("07:00:00"),
        page: "",
        duration: 0,
        bounced: true,
        details: false,
      },
      { at: at("06:00:00"), page: "/bare", duration: undefined },
    ]);

    const { events } = await visits.read({ limit: 10 });
    assert.deepEqual(events, [
      { _id: fullId, ...full },
      {
        _id: lone,
        at: at("07:00:00"),
        page: "",
        duration: 0,
        bounced: true,
        details: false,
      },
      { _id: bareId, at: at("06:00:00"), page: "/bare" },
    ]);
  });

  it("keeps the events of a workspace out of the others", async () => {
    const [mine, theirs] = [newWorkspace(), newWorkspace()];
    await appended(GetEventStream(Visit, mine), [
      { at: at("08:00:00"), page: "/mine" },
    ]);
    await appended(GetEventStream(Visit, theirs), [
      { at: at("08:00:00"), page: "/theirs" },
      { at: at("08:00:00"), page: "/theirs" },
    ]);

    assert.equal(await GetEventStream(Visit, mine).count(), 1);
    assert.equal(await GetEventStream(Visit, theirs).count(), 2);
    assert.equal(await GetEventStream(Visit, newWorkspace()).count(), 0);
  });

  it("stores the events of a project-wide stream without a workspace", async () => {
    const requests = GetEventStream(RequestLog);
    const run = randomUUID();

    const request = { at: at("08:00:00"), run, uri: "/users" };
    const [_id] = await appended(requests, [request]);

    const { events } = await requests.read({
      filter: [{ field: "run", op: "eq", value: run }],
      limit: 10,
    });
    assert.deepEqual(events, [{ _id, ...request }]);
  });
});
