import { randomUUID } from "node:crypto";

import {
  EventField,
  Filterable,
  ProjectEvent,
  RegisterEventStream,
  TimeField,
  WorkspaceEvent,
} from "../../index";

/** Who a {@link Visit} is about. */
export interface Actor {
  kind: string;
  name?: string;
  age?: number | string;
  trusted?: boolean;
}

/** A workspace stream with a field of every type. */
@RegisterEventStream("conformance_visits", { retention: "forever" })
export class Visit extends WorkspaceEvent {
  @TimeField() declare at: Date;
  @Filterable() @EventField("string") declare page: string;
  @Filterable() @EventField("number") declare duration?: number;
  @Filterable() @EventField("date") declare leftAt?: Date;
  @Filterable() @EventField("json") declare actor?: Actor;
  @EventField("json") declare details?: unknown;
}

/** A second workspace stream, for what a call does beyond one stream. */
@RegisterEventStream("conformance_sends", { retention: "forever" })
export class Send extends WorkspaceEvent {
  @TimeField() declare at: Date;
  @EventField("string") declare email: string;
}

/**
 * A project-wide stream. Nothing empties it between two runs of the suite, so
 * a test finds its own events by their `run`.
 */
@RegisterEventStream("conformance_requests", { retention: "forever" })
export class RequestLog extends ProjectEvent {
  @TimeField() declare at: Date;
  @Filterable() @EventField("string") declare run: string;
  @EventField("string") declare uri?: string;
}

/** The id of a workspace no other test uses. */
export const newWorkspace = () => `workspace-${randomUUID()}`;

/** An instant of the day the suite's events are dated from. */
export const at = (time: string) => new Date(`2026-03-10T${time}Z`);
