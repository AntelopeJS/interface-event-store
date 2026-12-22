import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";

import {
  ApplyEventRetention,
  EventField,
  type EventRetention,
  Filterable,
  GetEventStream,
  ProjectEvent,
  RegisterEventStream,
  TimeField,
  WorkspaceEvent,
} from "../index";
import { appended, reaches } from "./helpers/appended";
import { newWorkspace } from "./helpers/streams";

const MS_PER_DAY = 86_400_000;
const daysAgo = (days: number) => new Date(Date.now() - days * MS_PER_DAY);

@RegisterEventStream("conformance_kept_fixed", { retention: { days: 30 } })
class KeptFixed extends WorkspaceEvent {
  @TimeField() declare at: Date;
}

let settings: EventRetention = "forever";

@RegisterEventStream("conformance_kept_by_settings", {
  retention: async () => settings,
})
class KeptBySettings extends ProjectEvent {
  @TimeField() declare at: Date;
  @Filterable() @EventField("string") declare run: string;
}

const settingsByWorkspace = new Map<string, EventRetention>();

@RegisterEventStream("conformance_kept_by_workspace", {
  retention: (tenantId) => settingsByWorkspace.get(tenantId) ?? "forever",
})
class KeptByWorkspace extends WorkspaceEvent {
  @TimeField() declare at: Date;
}

describe("retention", () => {
  const countOf = (tenantId: string) =>
    GetEventStream(KeptByWorkspace, tenantId).count();

  it("purges what a fixed retention no longer keeps, in every workspace", async () => {
    const streams = [newWorkspace(), newWorkspace()].map((tenantId) =>
      GetEventStream(KeptFixed, tenantId),
    );
    for (const stream of streams) {
      await stream.append([{ at: daysAgo(31) }, { at: daysAgo(29) }]);
      await reaches(1, () => stream.count({ from: daysAgo(30) }));
    }

    await ApplyEventRetention();

    for (const stream of streams) {
      assert.equal(await stream.count({ to: daysAgo(30) }), 0);
      assert.equal(await stream.count(), 1);
    }
  });

  it("reads a retention again each time, forever included", async () => {
    const stream = GetEventStream(KeptBySettings);
    const run = randomUUID();
    const count = () =>
      stream.count({ filter: [{ field: "run", op: "eq", value: run }] });
    await appended(stream, [
      { at: daysAgo(3000), run },
      { at: daysAgo(8), run },
      { at: daysAgo(6), run },
    ]);

    await ApplyEventRetention();
    assert.equal(await count(), 3);

    settings = { days: 7 };
    await ApplyEventRetention().finally(() => {
      settings = "forever";
    });
    assert.equal(await count(), 1);
  });

  it("differs from one workspace to another", async () => {
    const [short, long, unset] = [
      newWorkspace(),
      newWorkspace(),
      newWorkspace(),
    ];
    for (const tenantId of [short, long, unset]) {
      await appended(GetEventStream(KeptByWorkspace, tenantId), [
        { at: daysAgo(100) },
        { at: daysAgo(10) },
        { at: daysAgo(0.25) },
      ]);
    }
    settingsByWorkspace.set(short, { days: 0.5 }).set(long, { days: 50 });

    await ApplyEventRetention();

    assert.deepEqual(
      [await countOf(short), await countOf(long), await countOf(unset)],
      [1, 2, 3],
    );
  });

  it("refuses a retention that is no number of days, and still applies the others", async () => {
    const [none, endless, sound] = [
      newWorkspace(),
      newWorkspace(),
      newWorkspace(),
    ];
    for (const tenantId of [none, endless, sound]) {
      await appended(GetEventStream(KeptByWorkspace, tenantId), [
        { at: daysAgo(10) },
        { at: daysAgo(1) },
      ]);
    }
    settingsByWorkspace
      .set(none, { days: 0 })
      .set(endless, { days: Number.POSITIVE_INFINITY })
      .set(sound, { days: 5 });

    await assert.rejects(ApplyEventRetention(), AggregateError).finally(() => {
      settingsByWorkspace.delete(none);
      settingsByWorkspace.delete(endless);
    });

    assert.deepEqual(
      [await countOf(none), await countOf(endless), await countOf(sound)],
      [2, 2, 1],
    );
  });
});
