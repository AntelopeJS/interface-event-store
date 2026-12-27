import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";

import {
  CheckStreamEvolution,
  EventField,
  type EventStreamSchema,
  Filterable,
  GetEventStream,
  IsIncompatibleStreamError,
  ProjectEvent,
  RegisterEventStream,
  TimeField,
  WorkspaceEvent,
} from "../index";
import { appended } from "./helpers/appended";
import { at, newWorkspace } from "./helpers/streams";

const options = { retention: "forever" } as const;

const newStreamName = () =>
  `conformance_evolved_${randomUUID().replaceAll("-", "")}`;

function declareFirst(name: string) {
  @RegisterEventStream(name, options)
  class First extends WorkspaceEvent {
    @TimeField() declare at: Date;
    @EventField("string") declare page: string;
    @EventField("number") declare duration: number;
  }
  return First;
}

const EVENT = { at: at("01:00:00"), page: "/a", duration: 3 };

describe("schema evolution", () => {
  it("adds a field, and makes one filterable, without touching stored events", async () => {
    const name = newStreamName();
    const tenantId = newWorkspace();
    const [oldId] = await appended(
      GetEventStream(declareFirst(name), tenantId),
      [EVENT],
    );

    @RegisterEventStream(name, options)
    class Second extends WorkspaceEvent {
      @TimeField() declare at: Date;
      @Filterable() @EventField("string") declare page: string;
      @EventField("number") declare duration: number;
      @Filterable() @EventField("json") declare actor?: { name: string };
    }
    const stream = GetEventStream(Second, tenantId);
    const added = { ...EVENT, at: at("02:00:00"), actor: { name: "Ada" } };
    const [newId] = await appended(stream, [added]);

    const { events } = await stream.read({
      filter: [{ field: "page", op: "eq", value: "/a" }],
      sort: { direction: "asc" },
      limit: 10,
    });
    assert.deepEqual(events, [
      { _id: oldId, ...EVENT },
      { _id: newId, ...added },
    ]);
    assert.equal(
      await stream.count({
        filter: [{ field: "actor.name", op: "ne", value: "Ada" }],
      }),
      1,
    );
  });

  it("refuses a removed or a retyped field, and keeps the stored events", async () => {
    const name = newStreamName();
    const tenantId = newWorkspace();
    const [_id] = await appended(GetEventStream(declareFirst(name), tenantId), [
      EVENT,
    ]);

    @RegisterEventStream(name, options)
    class Changed extends WorkspaceEvent {
      @TimeField() declare at: Date;
      @EventField("string") declare duration: string;
    }
    const changed = GetEventStream(Changed, tenantId);
    const calls = [
      () => changed.append([{ at: at("02:00:00"), duration: "3 s" }]),
      () => changed.read({ limit: 1 }),
      () => changed.purge({ to: at("23:00:00") }),
    ];
    for (const call of calls) {
      await assert.rejects(call(), (error) => {
        assert.ok(IsIncompatibleStreamError(error));
        assert.equal(error.stream, name);
        assert.deepEqual(error.changes, [
          "field page was removed",
          "field duration was number and is now string",
        ]);
        return true;
      });
    }

    const restored = GetEventStream(declareFirst(name), tenantId);
    assert.deepEqual(await restored.read({ limit: 10 }), {
      events: [{ _id, ...EVENT }],
    });
  });

  it("refuses another time field and another scope", () => {
    const stored: EventStreamSchema = {
      name: "moved",
      scope: "workspace",
      timeField: "at",
      fields: {
        at: { type: "date", filterable: true },
        endedAt: { type: "date", filterable: false },
      },
    };

    assert.doesNotThrow(() => CheckStreamEvolution(stored, { ...stored }));
    assert.throws(
      () =>
        CheckStreamEvolution(stored, {
          ...stored,
          scope: "project",
          timeField: "endedAt",
        }),
      {
        message:
          "Event stream moved cannot change: the time field was at and is now endedAt; the scope was workspace and is now project",
      },
    );
  });
});

describe("declaration", () => {
  it("refuses a class that makes no stream", () => {
    const name = newStreamName();
    abstract class Untimed extends WorkspaceEvent {
      @EventField("string") declare page: string;
    }
    class Timed extends Untimed {
      @TimeField() declare at: Date;
      @Filterable() declare stray: string;
    }
    class ProjectWide extends ProjectEvent {
      @TimeField() declare at: Date;
    }

    assert.throws(
      () => RegisterEventStream("no spaces", options)(ProjectWide),
      /cannot name an event stream/,
    );
    assert.throws(
      () => RegisterEventStream(name, options)(Timed),
      /stray is @Filterable but declares no @EventField/,
    );
    assert.throws(
      () =>
        RegisterEventStream(name, {
          retention: (tenantId) => ({ days: tenantId.length }),
        })(ProjectWide),
      /its retention cannot depend on a workspace/,
    );
    assert.throws(() => GetEventStream(ProjectWide), /is not an event stream/);
  });

  it("refuses a time field declared again as another type, in the class or a subclass", () => {
    class Retyped extends ProjectEvent {
      @EventField("string") @TimeField() declare at: Date;
    }
    class Timed extends ProjectEvent {
      @TimeField() declare at: Date;
    }
    class Subclass extends Timed {
      @EventField("number") declare at: Date;
    }

    for (const type of [Retyped, Subclass]) {
      assert.throws(() => RegisterEventStream(newStreamName(), options)(type), {
        name: "TypeError",
        message: new RegExp(`${type.name}.at is the time field`),
      });
    }
  });
});
