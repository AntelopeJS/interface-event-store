import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";

import * as tested from "../index";
import { appended, reaches } from "./helpers/appended";
import { openSecondBinding } from "./helpers/second-binding";
import { at, newWorkspace, RequestLog, Send, Visit } from "./helpers/streams";

type Binding = typeof tested;

const PAGE_SIZE = 2;

/** Every event the test appended, read through a binding, by stream and workspace. */
async function contentsOf(binding: Binding, run: string, tenants: string[]) {
  const contents = new Map<string, object[]>();
  const limit = 50;
  for (const tenantId of tenants) {
    const visits = await binding
      .GetEventStream(Visit, tenantId)
      .read({ limit });
    const sends = await binding.GetEventStream(Send, tenantId).read({ limit });
    contents.set(`visits ${tenantId}`, visits.events);
    contents.set(`sends ${tenantId}`, sends.events);
  }
  const requests = await binding.GetEventStream(RequestLog).read({
    filter: [{ field: "run", op: "eq", value: run }],
    limit,
  });
  contents.set("requests", requests.events);
  return contents;
}

async function declareAll(binding: Binding) {
  for (const definition of await tested.internal.listStreams()) {
    binding.internal.streams.register(definition.name, definition);
  }
}

describe("copy", () => {
  let second: Binding;
  let tenants: string[];
  let run: string;

  beforeEach(async () => {
    second = await openSecondBinding();
    tenants = [newWorkspace(), newWorkspace()];
    run = randomUUID();
  });

  const seed = async (binding: Binding) => {
    for (const tenantId of tenants) {
      await appended(
        binding.GetEventStream(Visit, tenantId),
        ["a", "b", "c", "d", "e"].map((page) => ({
          at: at("01:00:00"),
          page,
          actor: { kind: "user" },
        })),
      );
    }
    await appended(binding.GetEventStream(Send, tenants[0]), [
      { at: at("02:00:00"), email: "ada@example.com" },
    ]);
    await appended(binding.GetEventStream(RequestLog), [
      { at: at("03:00:00"), run, uri: "/users" },
      { at: at("04:00:00"), run },
    ]);
  };

  for (const direction of ["from", "to"] as const) {
    it(`copies every stream ${direction} the provider, once however often it runs`, async () => {
      await declareAll(second);
      const [source, target] =
        direction === "from" ? [tested, second] : [second, tested];
      await seed(source);

      const copied = await tested.CopyEventStreams(source, target, {
        pageSize: PAGE_SIZE,
      });
      await tested.CopyEventStreams(source, target, { pageSize: PAGE_SIZE });
      const late = { at: at("05:00:00"), page: "late" };
      await appended(source.GetEventStream(Visit, tenants[0]), [late]);
      await tested.CopyEventStreams(source, target, { pageSize: PAGE_SIZE });

      const visits = target.GetEventStream(Visit, tenants[0]);
      await reaches(6, () => visits.count());
      assert.deepEqual(
        await contentsOf(target, run, tenants),
        await contentsOf(source, run, tenants),
      );
      assert.deepEqual(
        copied.filter(({ tenantId }) => tenantId === tenants[1]),
        [{ stream: "conformance_visits", tenantId: tenants[1], events: 5 }],
      );
    });
  }

  it("needs no declaration on the target, and leaves none", async () => {
    await seed(tested);

    await tested.CopyEventStreams(tested, second, { pageSize: PAGE_SIZE });

    assert.deepEqual(await second.internal.listStreams(), []);
    await declareAll(second);
    const visits = second.GetEventStream(Visit, tenants[1]);
    await reaches(5, () => visits.count());
  });

  it("copies from a provider the project no longer uses", async () => {
    await declareAll(second);
    await seed(second);
    for (const { name } of await second.internal.listStreams()) {
      second.internal.streams.unregister(name);
    }

    await tested.CopyEventStreams(second, tested, { pageSize: PAGE_SIZE });

    assert.deepEqual(await second.internal.listStreams(), []);
    const visits = tested.GetEventStream(Visit, tenants[1]);
    await reaches(5, () => visits.count());
  });

  it("copies the other streams when the target refuses one", async () => {
    await seed(tested);
    const definitions = await tested.internal.listStreams();
    const sends = definitions.find(({ name }) => name === "conformance_sends");
    assert.ok(sends);
    second.internal.streams.register(sends.name, {
      ...sends,
      fields: { ...sends.fields, bounced: { type: "date", filterable: false } },
    });
    second.internal.streams.register(sends.name, sends);

    await assert.rejects(
      tested.CopyEventStreams(tested, second),
      ({ errors }: AggregateError) =>
        errors.length === 1 && tested.IsIncompatibleStreamError(errors[0]),
    );

    await declareAll(second);
    const visits = second.GetEventStream(Visit, tenants[1]);
    await reaches(5, () => visits.count());
  });

  it("refuses a page of no events", async () => {
    await assert.rejects(
      tested.CopyEventStreams(tested, second, { pageSize: 0 }),
      RangeError,
    );
  });
});
