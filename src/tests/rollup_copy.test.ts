import assert from "node:assert/strict";

import * as tested from "../index";
import { appended, assertBecomes, reaches } from "./helpers/appended";
import {
  Call,
  CallerDays,
  daysAgo,
  eventsKept,
  RouteDays,
} from "./helpers/calls";
import { openSecondBinding } from "./helpers/second-binding";
import { newWorkspace } from "./helpers/streams";

type Binding = typeof tested;

const PAGE_SIZE = 2;
const STREAM = "conformance_calls";

async function declareCalls(binding: Binding) {
  const definitions = await tested.internal.listStreams();
  const calls = definitions.find(({ name }) => name === STREAM);
  assert.ok(calls);
  binding.internal.streams.register(STREAM, calls);
}

const figuresIn = async (binding: Binding, tenantId: string) => ({
  routes: await binding.GetEventRollup(RouteDays, tenantId).read(),
  callers: await binding.GetEventRollup(CallerDays, tenantId).read(),
});

describe("copy of rollups", () => {
  let second: Binding;
  let expired: string;
  let recent: string;

  beforeEach(async () => {
    second = await openSecondBinding();
    await declareCalls(second);
    [expired, recent] = [newWorkspace(), newWorkspace()];
  });

  afterEach(() => {
    eventsKept.delete(expired);
    eventsKept.delete(recent);
  });

  const seedAndExpire = async (binding: Binding) => {
    const daysOf = [
      [expired, [60, 60, 60, 59, 58, 58]],
      [recent, [60, 5]],
    ] as const;
    for (const [tenantId, days] of daysOf) {
      const events = days.map((day, index) => ({
        at: daysAgo(day),
        route: `/${index % 3}`,
        ms: 10 ** index,
        caller: { id: "ada" },
      }));
      await appended(binding.GetEventStream(Call, tenantId), events);
      await reaches(events.length, async () => {
        const { routes } = await figuresIn(binding, tenantId);
        return routes.length;
      });
      eventsKept.set(tenantId, { days: 20 });
    }
    await binding.ApplyEventRetention();
    const calls = binding.GetEventStream(Call, expired);
    assert.equal(await calls.count(), 0);
    await calls.rewrite({
      filter: [{ field: "route", op: "eq", value: "/1" }],
      set: { route: "/0" },
    });
    await reaches(5, async () => {
      const { routes } = await figuresIn(binding, expired);
      return routes.length;
    });
  };

  for (const direction of ["from", "to"] as const) {
    it(`copies the rows whose events are gone ${direction} the provider, once however often it runs`, async () => {
      const [source, target] =
        direction === "from" ? [tested, second] : [second, tested];
      await seedAndExpire(source);
      const copy = () =>
        tested.CopyEventStreams(source, target, { pageSize: PAGE_SIZE });
      const assertCopied = async () => {
        for (const tenantId of [expired, recent]) {
          const figures = await figuresIn(source, tenantId);
          await assertBecomes(() => figuresIn(target, tenantId), figures);
        }
      };

      const copied = await copy();
      await assertCopied();
      assert.deepEqual(
        copied.filter(({ tenantId }) => tenantId === expired),
        [{ stream: STREAM, tenantId: expired, events: 0, keptRows: 13 }],
      );

      await target.ApplyEventRetention();
      await copy();
      await assertCopied();
    });
  }
});
