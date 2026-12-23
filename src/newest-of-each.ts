import { AsyncProxy } from "@antelopejs/interface-core";

import { type EventSelection, internal } from "./provider";
import type { EventScalar, StoredEvent } from "./value";

/** Whose newest events to read, and how many of each. */
export interface EventNewestRequest {
  /** The time field, `_id`, or a filterable field that is not `json`. */
  field: string;
  /** At least one, each once. `null` stands for an empty field. */
  values: readonly (EventScalar | null)[];
  /** Most events to return of each value. */
  limit: number;
  /**
   * Paths to return besides `_id` and the time field, `field` among them. Every
   * field when absent.
   */
  fields?: readonly string[];
}

/**
 * Reads the newest events of each value, `limit` of each at most. The events of
 * one value come newest first, ties by `_id` in descending order. The values may
 * come in any order, and mixed.
 */
export type ReadNewestOfEach = (
  selection: EventSelection,
  request: EventNewestRequest,
) => Promise<StoredEvent[]>;

type AttachmentLease = ReturnType<AsyncProxy["onCall"]>;

class OptionalProxy extends AsyncProxy<ReadNewestOfEach> {
  private lease?: AttachmentLease;

  get isAttached(): boolean {
    return this.lease !== undefined;
  }

  override onCall(
    ...attachment: Parameters<AsyncProxy<ReadNewestOfEach>["onCall"]>
  ): AttachmentLease {
    this.lease = super.onCall(...attachment);
    return this.lease;
  }

  override detach(lease?: AttachmentLease): void {
    super.detach(lease);
    if (!lease || lease === this.lease) this.lease = undefined;
  }
}

const offered = new OptionalProxy("event-store.readNewestOfEach");

/**
 * Attaches what a provider may do besides `EventStoreProvider`: read the newest
 * events of several values at once. Without it, `EventStream.readNewestOfEach`
 * calls `EventStoreProvider.read` once per value and gives the same answer.
 */
export function OfferNewestOfEach(read: ReadNewestOfEach): void {
  offered.onCall(read);
}

export async function newestOfEach(
  selection: EventSelection,
  request: EventNewestRequest,
  timeField: string,
): Promise<StoredEvent[]> {
  if (offered.isAttached) return offered.call(selection, request);
  const { field, values, limit, fields } = request;
  const found = await Promise.all(
    values.map((value) =>
      internal.read(
        {
          ...selection,
          filter: [...selection.filter, { field, op: "eq", value }],
        },
        {
          sort: { field: timeField, direction: "desc" },
          offset: 0,
          limit,
          fields,
        },
      ),
    ),
  );
  return found.flat();
}
