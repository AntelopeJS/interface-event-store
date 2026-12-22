import {
  InterfaceFunction,
  RegisteringProxy,
} from "@antelopejs/interface-core";

import type { EventCondition, EventCursor, EventDirection } from "./query";
import type { EventStreamDefinition } from "./schema";
import type { EventScalar, EventValue, StoredEvent } from "./value";

/** The events of one stream that belong to one workspace, or to the project. */
export interface EventPartition {
  /** Name of the stream. */
  stream: string;
  /** Set for a workspace stream, absent for a project-wide one. */
  tenantId?: string;
}

/** The events of a partition a call is about. */
export interface EventSelection extends EventPartition {
  /** Included. */
  from?: Date;
  /** Excluded. */
  to?: Date;
  /** Every condition must hold. Empty, all events match. */
  filter: readonly EventCondition[];
}

/** The slice of a selection to read. */
export interface EventPageRequest {
  /** Ties follow the time field, then `_id`, in the same direction. */
  sort: {
    /** The time field, `_id`, or a filterable field that is not `json`. */
    field: string;
    /** Applies to the ties too. */
    direction: EventDirection;
  };
  /** Set only when the sort is on the time field, and `offset` is then 0. */
  after?: EventCursor;
  /** Events to skip from the start of the order. */
  offset: number;
  /** Most events to return. */
  limit: number;
  /** Paths to return besides `_id` and the time field. Every field when absent. */
  fields?: readonly string[];
}

/** A value that events are grouped by, and its name in a row. */
export type EventGroupRequest = {
  /** Name of the group in a row. */
  as: string;
} & (
  | {
      /** The field, or the path into a `json` field, to group by. */
      path: string;
    }
  | {
      /** Length of the time bucket in milliseconds. */
      everyMs: number;
      /** An instant at which a bucket starts. */
      origin: Date;
    }
);

/** A figure to compute, and its name in a row. */
export type EventMeasureRequest = {
  /** Name of the figure in a row. */
  as: string;
} & (
  | {
      /** Counts the events of the group. */
      op: "count";
    }
  | {
      /** Computed over the values at `path`. */
      op: "sum" | "avg" | "min" | "max";
      /** The field, or the path into a `json` field, to compute from. */
      path: string;
    }
);

/** How to aggregate a selection. */
export interface EventAggregateRequest {
  /** Empty, the whole selection is one group. */
  groups: readonly EventGroupRequest[];
  /** What to compute of each group. */
  measures: readonly EventMeasureRequest[];
}

/** One group, its values and figures by name. */
export type EventAggregateRow = Record<string, EventScalar | null>;

/**
 * What a provider implements, attached with
 * `ImplementInterface(eventStore, { internal: provider })`. The package checks
 * and normalizes what a module passes, so a provider receives declared fields,
 * valid dates and operands of the field's type.
 */
export interface EventStoreProvider {
  /** Receives the declared streams. */
  streams: {
    /**
     * Creates the stream's table or adds the new fields, after
     * {@link CheckStreamEvolution} against the schema stored before. The calls
     * that follow wait for it. While a declaration is refused, every call on
     * the stream rejects with the error.
     */
    register(name: string, definition: EventStreamDefinition): void;
    /** Forgets the declaration and keeps the events. */
    unregister(name: string): void;
  };
  /**
   * Stores a batch. An event sent again as it was, under an `_id` stored
   * already, is stored once. Sent again with another date, it may be stored
   * twice. Readable within a few seconds.
   */
  append(
    partition: EventPartition,
    events: readonly StoredEvent[],
  ): Promise<void>;
  /** Reads a page. A field or a path with nothing stored is left out of the event. */
  read(
    selection: EventSelection,
    page: EventPageRequest,
  ): Promise<StoredEvent[]>;
  /** Counts the selection, up to `limit` when given. */
  count(selection: EventSelection, limit?: number): Promise<number>;
  /**
   * Computes one row per group, in any order. Without groups, one row, even
   * when nothing matches.
   */
  aggregate(
    selection: EventSelection,
    request: EventAggregateRequest,
  ): Promise<EventAggregateRow[]>;
  /** Deletes the selection. Reads no longer return it once this resolves. */
  purge(selection: EventSelection): Promise<void>;
  /**
   * Replaces fields of the selection, `null` emptying one. Reads return the
   * new values once this resolves.
   */
  rewrite(
    selection: EventSelection,
    set: Readonly<Record<string, EventValue>>,
  ): Promise<void>;
  /**
   * The definitions registered now. A refused one is included, so a purge of
   * every stream reports it instead of skipping its events.
   */
  listStreams(): Promise<EventStreamDefinition[]>;
  /** The workspaces that hold events of a workspace stream. */
  listTenants(stream: string): Promise<string[]>;
}

type Call<Name extends Exclude<keyof EventStoreProvider, "streams">> =
  EventStoreProvider[Name];

/** The proxies a provider attaches to. Modules call the exported functions instead. */
export namespace internal {
  /** Proxy of `EventStoreProvider.streams`. */
  export const streams = new RegisteringProxy<
    EventStoreProvider["streams"]["register"]
  >("event-store.streams");
  /** Proxy of `EventStoreProvider.append`. */
  export const append = InterfaceFunction<Call<"append">>("event-store.append");
  /** Proxy of `EventStoreProvider.read`. */
  export const read = InterfaceFunction<Call<"read">>("event-store.read");
  /** Proxy of `EventStoreProvider.count`. */
  export const count = InterfaceFunction<Call<"count">>("event-store.count");
  /** Proxy of `EventStoreProvider.aggregate`. */
  export const aggregate = InterfaceFunction<Call<"aggregate">>(
    "event-store.aggregate",
  );
  /** Proxy of `EventStoreProvider.purge`. */
  export const purge = InterfaceFunction<Call<"purge">>("event-store.purge");
  /** Proxy of `EventStoreProvider.rewrite`. */
  export const rewrite = InterfaceFunction<Call<"rewrite">>(
    "event-store.rewrite",
  );
  /** Proxy of `EventStoreProvider.listStreams`. */
  export const listStreams = InterfaceFunction<Call<"listStreams">>(
    "event-store.listStreams",
  );
  /** Proxy of `EventStoreProvider.listTenants`. */
  export const listTenants = InterfaceFunction<Call<"listTenants">>(
    "event-store.listTenants",
  );
}
