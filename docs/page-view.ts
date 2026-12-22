import {
  EventField,
  Filterable,
  RegisterEventStream,
  TimeField,
  WorkspaceEvent,
} from "@antelopejs/interface-event-store";

/** The stream the examples of `1.events.md` declare, for their typecheck. */
@RegisterEventStream("page_views", { retention: { days: 90 } })
export class PageView extends WorkspaceEvent {
  @TimeField()
  declare viewedAt: Date;

  @Filterable()
  @EventField("string")
  declare path: string;

  @Filterable()
  @EventField("number")
  declare durationMs?: number;

  @Filterable()
  @EventField("json")
  declare visitor?: { kind: string; name?: string };
}
