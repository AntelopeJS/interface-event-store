import { randomUUID } from "node:crypto";

import {
  EventField,
  Filterable,
  ProjectEvent,
  RegisterEventStream,
  TimeField,
  WorkspaceEvent,
} from "../../index";

export interface Actor {
  kind: string;
  name?: string;
  age?: number | string;
  trusted?: boolean;
  tags?: unknown;
}

@RegisterEventStream("conformance_visits", { retention: "forever" })
export class Visit extends WorkspaceEvent {
  @TimeField() declare at: Date;
  @Filterable() @EventField("string") declare page: string;
  @Filterable() @EventField("number") declare duration?: number;
  @Filterable() @EventField("date") declare leftAt?: Date;
  @Filterable() @EventField("boolean") declare bounced?: boolean;
  @Filterable() @EventField("json") declare actor?: Actor;
  @EventField("json") declare details?: unknown;
}

@RegisterEventStream("conformance_sends", { retention: "forever" })
export class Send extends WorkspaceEvent {
  @TimeField() declare at: Date;
  @EventField("string") declare email: string;
}

@RegisterEventStream("conformance_requests", { retention: "forever" })
export class RequestLog extends ProjectEvent {
  @TimeField() declare at: Date;
  @Filterable() @EventField("string") declare run: string;
  @EventField("string") declare uri?: string;
}

export const newWorkspace = () => `workspace-${randomUUID()}`;

export const newStreamName = () =>
  `conformance_stream_${randomUUID().replaceAll("-", "")}`;

export const at = (time: string) => new Date(`2026-03-10T${time}Z`);
