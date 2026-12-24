import assert from "node:assert/strict";

import * as tested from "../index";
import { appended } from "./helpers/appended";
import { openSecondBinding } from "./helpers/second-binding";
import { at, newWorkspace, Visit } from "./helpers/streams";
import { unchecked } from "./helpers/unchecked";

type Binding = typeof tested;

async function declaredSecondBinding(): Promise<Binding> {
  const second = await openSecondBinding();
  for (const definition of await tested.internal.listStreams()) {
    second.internal.streams.register(definition.name, definition);
  }
  return second;
}

const bindings: [string, () => Promise<Binding>][] = [
  ["the provider", async () => tested],
  ["a provider that offers no such read", declaredSecondBinding],
];

function visitsOf(workspace: string): Visit[] {
  const visit = (id: string, time: string, fields: Partial<Visit>) => ({
    page: "/a",
    ...fields,
    _id: `${workspace}-${id}`,
    at: at(time),
  });
  return [
    visit("a2", "03:00:00", { duration: 7, actor: { kind: "user" } }),
    visit("a1", "03:00:00", { duration: 7, bounced: true }),
    visit("a3", "03:00:00", { bounced: false }),
    visit("a0", "04:00:00", { duration: 1.5, leftAt: at("05:00:00") }),
    visit("a4", "01:00:00", { duration: 7 }),
    visit("b1", "02:00:00", { page: "/b", duration: 7 }),
    visit("b0", "06:00:00", { page: "/b", leftAt: at("06:00:00.001") }),
    visit("c0", "07:00:00", { page: "/c" }),
  ];
}

for (const [name, open] of bindings) {
  describe(`newest events of each value, from ${name}`, () => {
    let visits: tested.EventStream<Visit>;
    let workspace: string;

    before(async () => {
      const binding = await open();
      workspace = newWorkspace();
      visits = binding.GetEventStream(Visit, workspace);
      await appended(visits, visitsOf(workspace));
      await appended(binding.GetEventStream(Visit, newWorkspace()), [
        { at: at("08:00:00"), page: "/a", duration: 7 },
      ]);
    });

    const idsOf = <Value>(
      rows: readonly tested.EventNewest<Value, { _id: string }>[],
    ) =>
      rows.map(({ value, events }) => [
        value,
        events.map(({ _id }) => _id.slice(workspace.length + 1)).join(" "),
      ]);

    it("gives each value its own newest events, ties by the id, in the order of the values", async () => {
      const rows = await visits.readNewestOfEach({
        field: "page",
        values: ["/b", "/none", "/a"],
        limit: 3,
      });

      assert.deepEqual(idsOf(rows), [
        ["/b", "b0 b1"],
        ["/none", ""],
        ["/a", "a0 a3 a2"],
      ]);
    });

    it("counts to the limit within the period and the filter", async () => {
      const rows = await visits.readNewestOfEach({
        from: at("02:00:00"),
        to: at("04:00:00"),
        filter: [{ field: "duration", op: "eq", value: 7 }],
        field: "page",
        values: ["/a", "/b", "/c"],
        limit: 1,
      });

      assert.deepEqual(idsOf(rows), [
        ["/a", "a2"],
        ["/b", "b1"],
        ["/c", ""],
      ]);
    });

    it("splits by a number, a date, a boolean and an empty field", async () => {
      const limit = 2;
      const durations = await visits.readNewestOfEach({
        field: "duration",
        values: [null, 1.5, 7],
        limit,
      });
      const departures = await visits.readNewestOfEach({
        field: "leftAt",
        values: [at("06:00:00.001"), at("05:00:00"), at("06:00:00")],
        limit,
      });
      const bounces = await visits.readNewestOfEach({
        field: "bounced",
        values: [false, null, true],
        limit,
      });

      assert.deepEqual(idsOf(durations), [
        [null, "c0 b0"],
        [1.5, "a0"],
        [7, "a2 a1"],
      ]);
      assert.deepEqual(idsOf(departures), [
        [at("06:00:00.001"), "b0"],
        [at("05:00:00"), "a0"],
        [at("06:00:00"), ""],
      ]);
      assert.deepEqual(idsOf(bounces), [
        [false, "a3"],
        [null, "c0 b0"],
        [true, "a1"],
      ]);
    });

    it("returns only the fields asked for, with the id, the time and the field of the values", async () => {
      const [row] = await visits.readNewestOfEach({
        filter: [{ field: "actor", op: "ne", value: null }],
        field: "page",
        values: ["/a"],
        limit: 1,
        fields: ["actor.kind"],
      });

      assert.deepEqual(row.events, [
        {
          _id: `${workspace}-a2`,
          at: at("03:00:00"),
          page: "/a",
          actor: { kind: "user" },
        },
      ]);
    });

    it("answers a value given twice at both places, and no value with nothing", async () => {
      const query = { field: "page", limit: 1 } as const;
      const twice = await visits.readNewestOfEach({
        ...query,
        values: ["/c", "/b", "/c"],
      });

      assert.deepEqual(idsOf(twice), [
        ["/c", "c0"],
        ["/b", "b0"],
        ["/c", "c0"],
      ]);
      assert.deepEqual(
        await visits.readNewestOfEach({ ...query, values: [] }),
        [],
      );
    });
  });
}

describe("a provider that offers to read the newest events of each value", () => {
  it("is called once for all the values", async () => {
    const second = await declaredSecondBinding();
    const asked: tested.EventNewestRequest[] = [];
    second.OfferNewestOfEach(async (_, request) => {
      asked.push(request);
      return [
        { _id: "b", at: at("02:00:00"), page: "/b" },
        { _id: "a", at: at("01:00:00"), page: "/a" },
      ];
    });

    const rows = await second
      .GetEventStream(Visit, newWorkspace())
      .readNewestOfEach({ field: "page", values: ["/a", "/b"], limit: 4 });

    assert.deepEqual(asked, [
      { field: "page", values: ["/a", "/b"], limit: 4, fields: undefined },
    ]);
    assert.deepEqual(
      rows.map(({ events }) => events.map(({ _id }) => _id)),
      [["a"], ["b"]],
    );
  });
});

describe("refusals of a read of the newest events of each value", () => {
  it("refuses a field that is no filterable column, and a value of another type", async () => {
    const visits = tested.GetEventStream(Visit, newWorkspace());
    const refused: [Record<string, tested.EventValue>, RegExp][] = [
      [{ field: "actor" }, /actor is json/],
      [{ field: "details" }, /not @Filterable/],
      [{ field: "actor.kind" }, /actor.kind is json/],
      [{ field: "duration" }, /duration must be a number or null/],
      [{ field: "leftAt" }, /leftAt must be a date or null/],
      [{ limit: 0 }, /limit must be an integer of 1 or more/],
      [{ fields: ["page.name"] }, /not a path into a json/],
    ];

    for (const [query, problem] of refused) {
      const typed = { field: "page", values: ["/a"], limit: 1 } as const;
      await assert.rejects(
        visits.readNewestOfEach(unchecked({ ...typed }, query)),
        problem,
      );
    }
  });
});
