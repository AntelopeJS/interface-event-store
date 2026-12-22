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
  sort: { field: string; direction: EventDirection };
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
export type EventGroupRequest = { as: string } & (
  | { path: string }
  | {
      /** Length of the time bucket in milliseconds. */
      everyMs: number;
      origin: Date;
    }
);

/** A figure to compute, and its name in a row. */
export type EventMeasureRequest = { as: string } & (
  | { op: "count" }
  | { op: "sum" | "avg" | "min" | "max"; path: string }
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
  /**
   * Receives the declared streams. `register` creates the stream's table or
   * adds the new fields, after {@link CheckStreamEvolution} against the schema
   * stored before. The calls that follow wait for it. While a declaration is
   * refused, every call on the stream rejects with the error. `unregister`
   * forgets the declaration and keeps the events.
   */
  streams: {
    register(name: string, definition: EventStreamDefinition): void;
    unregister(name: string): void;
  };
  /**
   * Stores a batch. An event whose `_id` is stored already is stored once.
   * Readable within a few seconds.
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
  export const streams = new RegisteringProxy<
    EventStoreProvider["streams"]["register"]
  >("event-store.streams");
  export const append = InterfaceFunction<Call<"append">>("event-store.append");
  export const read = InterfaceFunction<Call<"read">>("event-store.read");
  export const count = InterfaceFunction<Call<"count">>("event-store.count");
  export const aggregate = InterfaceFunction<Call<"aggregate">>(
    "event-store.aggregate",
  );
  export const purge = InterfaceFunction<Call<"purge">>("event-store.purge");
  export const rewrite = InterfaceFunction<Call<"rewrite">>(
    "event-store.rewrite",
  );
  export const listStreams = InterfaceFunction<Call<"listStreams">>(
    "event-store.listStreams",
  );
  export const listTenants = InterfaceFunction<Call<"listTenants">>(
    "event-store.listTenants",
  );
}
