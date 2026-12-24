import { RegisterEventRollup } from "@antelopejs/interface-event-store";
import { PageView } from "./page-view";

export const PageDays = RegisterEventRollup(PageView, "page_days", {
  every: "day",
  groupBy: { path: "path" },
  figures: {
    views: "count",
    slowViews: { count: [{ field: "durationMs", op: "gte", value: 1000 }] },
    averageMs: { avg: "durationMs" },
  },
  retention: { days: 395 },
});
