import {
  EventField,
  type EventRetention,
  Filterable,
  GetEventRollup,
  GetEventStream,
  RegisterEventRollup,
  RegisterEventStream,
  TimeField,
  WorkspaceEvent,
} from "../../index";

const MS_PER_HOUR = 3_600_000;
const MS_PER_DAY = 24 * MS_PER_HOUR;
const TODAY = Math.floor(Date.now() / MS_PER_DAY) * MS_PER_DAY;

/** An instant `hours` after the midnight, in UTC, of `days` days ago. */
export const daysAgo = (days: number, hours = 0) =>
  new Date(TODAY - days * MS_PER_DAY + hours * MS_PER_HOUR);

/** How long each workspace keeps its events, and the rows of its rollups. */
export const eventsKept = new Map<string, EventRetention>();
export const figuresKept = new Map<string, EventRetention>();

@RegisterEventStream("conformance_calls", {
  retention: (tenantId) => eventsKept.get(tenantId) ?? "forever",
})
export class Call extends WorkspaceEvent {
  @TimeField() declare at: Date;
  @Filterable() @EventField("string") declare route: string;
  @EventField("number") declare status?: number;
  @EventField("number") declare ms?: number;
  @EventField("date") declare endedAt?: Date;
  @EventField("number") declare open?: number;
  @Filterable() @EventField("json") declare caller?: { id: string };
}

const kept = (tenantId: string) => figuresKept.get(tenantId) ?? "forever";

export const RouteDays = RegisterEventRollup(Call, "route_days", {
  every: "day",
  groupBy: { route: "route" },
  figures: {
    calls: "count",
    failures: {
      count: [
        { field: "status", op: "gte", value: 500 },
        { field: "status", op: "lt", value: 600 },
      ],
    },
    totalMs: { sum: "ms" },
    averageMs: { avg: "ms" },
    fastestMs: { min: "ms" },
    slowestMs: { max: "ms" },
    lastEnded: { max: "endedAt" },
    open: { sum: "open" },
  },
  retention: kept,
});

export const CallerDays = RegisterEventRollup(Call, "caller_days", {
  every: "day",
  groupBy: { caller: "caller.id", route: "route" },
  figures: { calls: "count" },
  retention: "forever",
});

export const CallHours = RegisterEventRollup(Call, "hours", {
  every: "hour",
  groupBy: {},
  figures: { calls: "count" },
  retention: "forever",
});

export const callsOf = (tenantId: string) => GetEventStream(Call, tenantId);
export const routeDaysOf = (tenantId: string) =>
  GetEventRollup(RouteDays, tenantId);
export const callerDaysOf = (tenantId: string) =>
  GetEventRollup(CallerDays, tenantId);

/** The calls each route had each day, as `<days ago> <route>: <calls>`. */
export async function callsByDay(tenantId: string): Promise<string[]> {
  const rows = await routeDaysOf(tenantId).read();
  return rows.map(({ start, route, calls }) => {
    const days = (TODAY - start.getTime()) / MS_PER_DAY;
    return `${days} ${route}: ${calls}`;
  });
}
