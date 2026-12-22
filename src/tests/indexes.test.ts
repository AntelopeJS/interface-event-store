import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";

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
  }
  return Change;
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
    ] as const;

    for (const [group, message] of refused) {
      assert.throws(
        () => declare(newStreamName(), [["table", "recordId"], group]),
        { name: "TypeError", message },
      );
    }
  });
});
