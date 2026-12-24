import assert from "node:assert/strict";
import { randomBytes, randomUUID } from "node:crypto";

import {
  EventField,
  type EventStreamOptions,
  Filterable,
  GetEventStream,
  internal,
  RegisterEventStream,
  TimeField,
  WorkspaceEvent,
} from "../index";
import { appended } from "./helpers/appended";
import { at, newWorkspace } from "./helpers/streams";

type Indexes = EventStreamOptions<[]>["indexes"];

const newStreamName = () =>
  `conformance_indexed_${randomUUID().replaceAll("-", "")}`;

function declare(name: string, indexes?: Indexes) {
  @RegisterEventStream(name, { retention: "forever", indexes })
  class Change extends WorkspaceEvent {
    @TimeField() declare at: Date;
    @Filterable() @EventField("string") declare table: string;
    @Filterable() @EventField("string") declare recordId: string;
    @Filterable() @EventField("json") declare diff?: unknown;
    @EventField("string") declare author?: string;
    @Filterable({ index: false }) @EventField("string") declare note?: string;
  }
  return Change;
}

function declareFailures(name: string, index: "indexed" | "unindexed") {
  const options =
    index === "unindexed" ? ({ index: false } as const) : undefined;
  @RegisterEventStream(name, { retention: "forever" })
  class Failure extends WorkspaceEvent {
    @TimeField() declare at: Date;
    @Filterable(options) @EventField("string") declare errorMessage: string;
    @Filterable() @EventField("string") declare run: string;
  }
  return Failure;
}

const CHANGES = [
  { at: at("01:00:00"), table: "users", recordId: "settings" },
  { at: at("02:00:00"), table: "roles", recordId: "settings" },
  { at: at("03:00:00"), table: "users", recordId: "42" },
  { at: at("04:00:00"), table: "users", recordId: "settings" },
  { at: at("05:00:00"), table: "teams", recordId: "settings" },
];

describe("compound indexes", () => {
  it("returns the events and the count that match both fields of a group", async () => {
    const stream = GetEventStream(
      declare(newStreamName(), [["table", "recordId"]]),
      newWorkspace(),
    );
    const ids = await appended(stream, CHANGES);
    const filter = [
      { field: "table", op: "eq", value: "users" },
      { field: "recordId", op: "eq", value: "settings" },
    ] as const;

    assert.deepEqual(await stream.read({ filter, limit: 10 }), {
      events: [
        { _id: ids[3], ...CHANGES[3] },
        { _id: ids[0], ...CHANGES[0] },
      ],
    });
    assert.equal(await stream.count({ filter }), 2);
  });

  it("accepts another group, then none, and keeps the events", async () => {
    const name = newStreamName();
    const tenantId = newWorkspace();
    const ids = await appended(
      GetEventStream(declare(name, [["table", "recordId"]]), tenantId),
      CHANGES,
    );
    const stored = CHANGES.map((change, index) => ({
      _id: ids[index],
      ...change,
    }));

    for (const indexes of [[["recordId", "at"]], undefined]) {
      const stream = GetEventStream(declare(name, indexes), tenantId);
      assert.deepEqual(
        await stream.read({ sort: { direction: "asc" }, limit: 10 }),
        { events: stored },
      );
    }
  });

  it("gives the provider the declared groups, in their order", async () => {
    const name = newStreamName();
    const indexes = [
      ["table", "recordId"],
      ["recordId", "table", "at"],
    ];
    declare(name, indexes);

    const streams = await internal.listStreams();
    const definition = streams.find((stream) => stream.name === name);
    assert.deepEqual(definition?.indexes, [
      ["table", "recordId"],
      ["recordId", "table", "at"],
    ]);
  });

  it("refuses a group that cannot be an index", () => {
    const refused = [
      [["table"], /cannot index \[table\]: an index names two or more/],
      [["table", "table"], /two or more different fields/],
      [["table", "recordId", "table"], /two or more different fields/],
      [["table", "rowId"], /rowId is in an index but declares no @EventField/],
      [["table", "_id"], /_id is in an index but declares no @EventField/],
      [["table", "author"], /author is in an index but is not @Filterable/],
      [["table", "diff"], /diff cannot be in an index: it is json/],
      [
        ["table", "note"],
        /note is in an index but is @Filterable\(\{ index: false \}\)/,
      ],
    ] as const;

    for (const [group, message] of refused) {
      assert.throws(
        () => declare(newStreamName(), [["table", "recordId"], group]),
        { name: "TypeError", message },
      );
    }
  });
});

describe("a filterable field without an index", () => {
  it("stores a long text whole, and finds it with contains and eq", async () => {
    const stream = GetEventStream(
      declareFailures(newStreamName(), "unindexed"),
      newWorkspace(),
    );
    const errorMessage = randomBytes(45_000).toString("base64");
    const failure = { at: at("01:00:00"), errorMessage, run: "1" };
    const [_id] = await appended(stream, [
      failure,
      { at: at("02:00:00"), errorMessage: "timeout", run: "2" },
    ]);

    const conditions = [
      { op: "contains", value: errorMessage.slice(30_000, 30_100) },
      { op: "eq", value: errorMessage },
    ] as const;
    for (const condition of conditions) {
      assert.deepEqual(
        await stream.read({
          filter: [{ field: "errorMessage", ...condition }],
          limit: 10,
        }),
        { events: [{ _id, ...failure }] },
      );
    }
  });

  it("tells the provider, and leaves an indexed field's schema as it was", async () => {
    const name = newStreamName();
    declareFailures(name, "unindexed");

    const streams = await internal.listStreams();
    const definition = streams.find((stream) => stream.name === name);
    assert.deepStrictEqual(definition?.fields, {
      at: { type: "date", filterable: true },
      errorMessage: { type: "string", filterable: true, index: false },
      run: { type: "string", filterable: true },
    });
  });

  it("can be marked and unmarked on a stream with events", async () => {
    const name = newStreamName();
    const tenantId = newWorkspace();
    const failure = { at: at("01:00:00"), errorMessage: "timeout", run: "1" };
    const [_id] = await appended(
      GetEventStream(declareFailures(name, "indexed"), tenantId),
      [failure],
    );

    for (const index of ["unindexed", "indexed"] as const) {
      const stream = GetEventStream(declareFailures(name, index), tenantId);
      assert.deepEqual(await stream.read({ limit: 10 }), {
        events: [{ _id, ...failure }],
      });
    }
  });
});
