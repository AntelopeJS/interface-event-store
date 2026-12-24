import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";

import { type EventStream, GetEventStream } from "../index";
import { appended } from "./helpers/appended";
import { at, newWorkspace, RequestLog, Visit } from "./helpers/streams";

const ADA = {
  at: at("01:00:00"),
  page: "/users/ada",
  duration: 3,
  leftAt: at("01:01:00"),
  actor: { kind: "user", name: "Ada", age: 36 },
};
const BOB = {
  at: at("02:00:00"),
  page: "/users/bob",
  duration: 4,
  actor: { kind: "user", name: "Bob" },
};
const ERASED = { kind: "erased" };

describe("rewrite", () => {
  let mine: EventStream<Visit>;
  let theirs: EventStream<Visit>;
  let ids: string[];

  beforeEach(async () => {
    mine = GetEventStream(Visit, newWorkspace());
    theirs = GetEventStream(Visit, newWorkspace());
    ids = await appended(mine, [ADA, BOB]);
    await appended(theirs, [ADA]);
  });

  const eventsOf = async (visits: EventStream<Visit>) => {
    const { events } = await visits.read({
      sort: { direction: "asc" },
      limit: 10,
    });
    return events;
  };

  it("replaces fields of what a filter matches, and nothing else", async () => {
    await mine.rewrite({
      filter: [{ field: "actor.name", op: "eq", value: "Ada" }],
      set: { actor: ERASED, page: "/users/erased", leftAt: null },
    });

    assert.deepEqual(await eventsOf(mine), [
      {
        _id: ids[0],
        at: ADA.at,
        page: "/users/erased",
        duration: 3,
        actor: ERASED,
      },
      { _id: ids[1], ...BOB },
    ]);
    const [other] = await eventsOf(theirs);
    assert.deepEqual(other.actor, ADA.actor);
  });

  it("replaces fields of the events whose ids are given", async () => {
    await mine.rewrite({
      filter: [{ field: "_id", op: "in", value: [ids[1], randomUUID()] }],
      set: { page: "/users/erased" },
    });

    assert.deepEqual(
      (await eventsOf(mine)).map(({ page }) => page),
      ["/users/ada", "/users/erased"],
    );
  });

  it("is found by its new values and no longer by the old ones", async () => {
    await mine.rewrite({
      to: at("02:00:00"),
      set: { actor: ERASED, duration: 99 },
    });

    const matching = (value: string) =>
      mine.count({ filter: [{ field: "actor.kind", op: "eq", value }] });
    assert.equal(await matching("erased"), 1);
    assert.equal(await matching("user"), 1);
    const { events } = await mine.read({
      sort: { field: "duration", direction: "desc" },
      limit: 1,
    });
    assert.equal(events[0]._id, ids[0]);
  });

  it("reaches a project-wide stream", async () => {
    const requests = GetEventStream(RequestLog);
    const run = randomUUID();
    const mineOnly = {
      filter: [{ field: "run", op: "eq", value: run }],
    } as const;
    await appended(requests, [{ at: at("01:00:00"), run, uri: "/users/ada" }]);

    await requests.rewrite({ ...mineOnly, set: { uri: "/users/erased" } });

    const { events } = await requests.read({ ...mineOnly, limit: 10 });
    assert.deepEqual(
      events.map(({ uri }) => uri),
      ["/users/erased"],
    );
  });
});
