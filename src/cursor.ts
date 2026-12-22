import { isValidDate } from "./kinds";
import type { EventCursor } from "./query";
import type { StoredEvent } from "./value";

/** Where a read in time order goes on after an event a provider returned. */
export function cursorAfter(
  event: StoredEvent,
  timeField: string,
): EventCursor {
  const time = Object.hasOwn(event, timeField) ? event[timeField] : undefined;
  if (!isValidDate(time)) {
    throw new TypeError(
      `The event store returned event ${event._id} without its ${timeField}`,
    );
  }
  return { time, id: event._id };
}
