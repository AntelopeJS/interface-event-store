import assert from "node:assert/strict";

import * as tested from "../index";
import { appended, reaches } from "./helpers/appended";
import { openSecondBinding } from "./helpers/second-binding";
import { at, newWorkspace, Visit } from "./helpers/streams";

type Binding = typeof tested;

interface Refusal extends tested.EventPartition {
  eventId: string;
  cause?: unknown;
}

const PAGE_SIZE = 4;
const STREAM = "conformance_visits";
const PAGES = ["a", "b", "c", "d", "e", "f"];

const idOf = (tenantId: string, page: string) => `${tenantId} ${page}`;

function refusing(
  target: Binding,
  isRefused: (event: tested.StoredEvent) => boolean,
  cause: Error,
): tested.EventStoreBinding {
  const append: Binding["internal"]["append"] = async (partition, events) => {
    if (events.some(isRefused)) throw cause;
    await target.internal.append(partition, events);
  };
  return { internal: { ...target.internal, append } };
}

describe("copy to a provider that refuses events", () => {
  let second: Binding;
  let tenants: string[];

  beforeEach(async () => {
    second = await openSecondBinding();
    tenants = [newWorkspace(), newWorkspace()];
    for (const tenantId of tenants) {
      await appended(
        tested.GetEventStream(Visit, tenantId),
        PAGES.map((page, hour) => ({
          _id: idOf(tenantId, page),
          at: at(`0${hour}:00:00`),
          page,
        })),
      );
    }
  });

  it("copies every other event of every workspace, and names each refused one", async () => {
    const cause = new Error("the text is too long");
    const refused = tenants.flatMap((tenantId) =>
      ["b", "c"].map((page) => idOf(tenantId, page)),
    );
    const target = refusing(second, ({ _id }) => refused.includes(_id), cause);

    await assert.rejects(
      tested.CopyEventStreams(tested, target, { pageSize: PAGE_SIZE }),
      ({ errors }: AggregateError) => {
        const reported = errors.map(
          ({ stream, tenantId, eventId, cause: reason }: Refusal) => ({
            stream,
            tenantId,
            eventId,
            cause: reason,
          }),
        );
        const expected = tenants.flatMap((tenantId) =>
          ["b", "c"].map((page) => ({
            stream: STREAM,
            tenantId,
            eventId: idOf(tenantId, page),
            cause,
          })),
        );
        assert.equal(reported.length, expected.length);
        assert.deepEqual(new Set(reported), new Set(expected));
        return true;
      },
    );

    const definitions = await tested.internal.listStreams();
    const visits = definitions.find(({ name }) => name === STREAM);
    assert.ok(visits);
    second.internal.streams.register(STREAM, visits);
    for (const tenantId of tenants) {
      const copy = second.GetEventStream(Visit, tenantId);
      await reaches(4, () => copy.count());
      const { events } = await copy.read({
        sort: { direction: "asc" },
        limit: PAGES.length,
      });
      assert.deepEqual(
        events.map(({ page }) => page),
        ["a", "d", "e", "f"],
      );
    }
  });

  it("takes a target that answers no read for unreachable, and blames no event", async () => {
    const outage = new Error("the target is unreachable");
    const { internal } = refusing(second, () => true, outage);
    const read = () => Promise.reject(outage);

    await assert.rejects(
      tested.CopyEventStreams(tested, { internal: { ...internal, read } }),
      ({ errors }: AggregateError) =>
        errors.length > 0 && errors.every((error) => error === outage),
    );
  });
});
