import { GetMetadata } from "@antelopejs/interface-core";
import { MakePropertyDecorator } from "@antelopejs/interface-core/decorators";

import { isName, isString } from "./kinds";
import { internal } from "./provider";
import type {
  EventFieldSchema,
  EventFieldType,
  EventRetentionPolicy,
  EventRollupDefinition,
  EventStreamDefinition,
  EventStreamOptions,
  EventStreamScope,
  EventStreamSchema,
} from "./schema";

/** Base class of the events that belong to one workspace. */
export abstract class WorkspaceEvent {
  /** Tells the package that every call names a workspace. */
  static readonly eventScope = "workspace";
  /** Set by `append` unless the caller gives one. Unique in the stream, across workspaces. */
  declare _id: string;
}

/** Base class of the events that belong to the whole project. */
export abstract class ProjectEvent {
  /** Tells the package that no call names a workspace. */
  static readonly eventScope = "project";
  /** Set by `append` unless the caller gives one. Unique in the stream. */
  declare _id: string;
}

/** A class that extends {@link WorkspaceEvent} or {@link ProjectEvent}. */
export interface EventClass<
  E extends { _id: string } = { _id: string },
  Scope extends EventStreamScope = EventStreamScope,
> {
  new (): E;
  /** Names the class in errors. */
  readonly name: string;
  /** Who its events belong to. */
  readonly eventScope: Scope;
}

class EventMetadata {
  static readonly key = Symbol.for(
    "@antelopejs/interface-event-store/EventMetadata",
  );
  readonly fields = new Map<string, EventFieldType>();
  /** Each filterable field, and whether the provider may index it. */
  readonly filterable = new Map<string, boolean>();
  timeField?: string;
  definition?: EventStreamDefinition;

  inherit(parent: EventMetadata): void {
    for (const [name, type] of parent.fields) this.fields.set(name, type);
    for (const [name, indexed] of parent.filterable) {
      this.filterable.set(name, indexed);
    }
    this.timeField = parent.timeField;
  }
}

function declareField(
  type: { name: string },
  metadata: EventMetadata,
  key: PropertyKey,
  fieldType: EventFieldType,
): string {
  if (!isString(key) || key === "_id" || key.includes(".")) {
    throw new TypeError(
      `${type.name}.${String(key)} cannot be an event field: a field is named by a string without a dot, and _id is set by the event store`,
    );
  }
  metadata.fields.set(key, fieldType);
  return key;
}

/** Declares a stored field and its type. */
export const EventField = MakePropertyDecorator(
  (target, key, type: EventFieldType) => {
    const metadata = GetMetadata(target.constructor, EventMetadata);
    declareField(target.constructor, metadata, key, type);
  },
);

/**
 * Declares the field that dates an event. A stream has exactly one: ranges,
 * paging and retention read it.
 */
export const TimeField = MakePropertyDecorator((target, key) => {
  const metadata = GetMetadata(target.constructor, EventMetadata);
  if (metadata.timeField !== undefined && metadata.timeField !== key) {
    throw new TypeError(
      `${target.constructor.name} already has the time field ${metadata.timeField}`,
    );
  }
  metadata.timeField = declareField(target.constructor, metadata, key, "date");
  if (!metadata.filterable.has(metadata.timeField)) {
    metadata.filterable.set(metadata.timeField, true);
  }
});

/**
 * Lets reads filter and sort on a declared field, which a provider may index.
 * On a `json` field, filters reach nested values by path, such as `actor.name`.
 * `_id` and the time field need no `@Filterable`.
 *
 * `@Filterable({ index: false })` allows the same filters and sorts, and tells
 * the provider to build no index for the field. Use it for free text of any
 * length, which an index may refuse to hold. Such a field cannot be in a group
 * of `indexes`. Adding or removing the mark later keeps the stored events.
 */
export const Filterable = MakePropertyDecorator(
  (target, key, options?: { index: false }) => {
    const { filterable } = GetMetadata(target.constructor, EventMetadata);
    filterable.set(String(key), options?.index ?? true);
  },
);

function schemaOf(
  type: EventClass,
  name: string,
  metadata: EventMetadata,
): Omit<EventStreamSchema, "rollups"> {
  if (!isName(name)) {
    throw new TypeError(
      `"${name}" cannot name an event stream: use letters, digits and underscores, starting with a letter`,
    );
  }
  const { timeField } = metadata;
  if (timeField === undefined) {
    throw new TypeError(`${type.name} needs a @TimeField()`);
  }
  const timeType = metadata.fields.get(timeField);
  if (timeType !== "date") {
    throw new TypeError(
      `${type.name}.${timeField} is the time field, it cannot be declared again as a ${timeType}`,
    );
  }
  for (const field of metadata.filterable.keys()) {
    if (!metadata.fields.has(field)) {
      throw new TypeError(
        `${type.name}.${field} is @Filterable but declares no @EventField`,
      );
    }
  }
  const fields = Object.fromEntries(
    [...metadata.fields].map(([field, fieldType]) => {
      const indexed = metadata.filterable.get(field);
      const declared: EventFieldSchema = {
        type: fieldType,
        filterable: indexed !== undefined,
      };
      if (indexed === false) declared.index = false;
      return [field, declared];
    }),
  );
  return { name, scope: type.eventScope, timeField, fields };
}

function checkIndexes(
  type: EventClass,
  { fields }: EventStreamSchema,
  indexes: readonly (readonly string[])[] = [],
): void {
  const declared = new Map(Object.entries(fields));
  for (const group of indexes) {
    if (group.length < 2 || new Set(group).size < group.length) {
      throw new TypeError(
        `${type.name} cannot index [${group.join(", ")}]: an index names two or more different fields`,
      );
    }
    for (const name of group) {
      const field = declared.get(name);
      if (!field) {
        throw new TypeError(
          `${type.name}.${name} is in an index but declares no @EventField`,
        );
      }
      if (!field.filterable) {
        throw new TypeError(
          `${type.name}.${name} is in an index but is not @Filterable`,
        );
      }
      if (field.index === false) {
        throw new TypeError(
          `${type.name}.${name} is in an index but is @Filterable({ index: false })`,
        );
      }
      if (field.type === "json") {
        throw new TypeError(
          `${type.name}.${name} cannot be in an index: it is json`,
        );
      }
    }
  }
}

type Retained<Args extends unknown[]> = {
  retention: EventRetentionPolicy<Args>;
};

function takesNoWorkspace<Options extends Retained<[tenantId: string]>>(
  options: Options,
): options is Options & Retained<[]> {
  return (
    typeof options.retention !== "function" || options.retention.length === 0
  );
}

function definitionOf(
  schema: Omit<EventStreamSchema, "rollups">,
  options: EventStreamOptions<[tenantId: string]>,
): EventStreamDefinition {
  if (schema.scope === "workspace") {
    return { ...schema, scope: schema.scope, ...options };
  }
  if (!takesNoWorkspace(options)) {
    throw new TypeError(
      `${schema.name} is project-wide: its retention cannot depend on a workspace`,
    );
  }
  return { ...schema, scope: schema.scope, ...options };
}

/**
 * Declares an event stream and registers it with the provider the module is
 * bound to, which creates or extends its table.
 *
 * A later declaration may add fields. One that removes a field, changes the
 * type of one, moves the time field or changes the scope is refused: every
 * call on the stream then rejects with an {@link IncompatibleStreamError} and
 * the stored events stay as they are.
 *
 * @param name Name of the stream and of its table
 * @param options Retention, where existing rows are and compound indexes. The
 * retention of a {@link WorkspaceEvent} may be a function of the workspace's id
 * @throws {TypeError} When the class or `options` cannot make a stream
 */
export function RegisterEventStream(
  name: string,
  options: EventStreamOptions<[tenantId: string]>,
): (type: EventClass) => void {
  return (type) => {
    const metadata = GetMetadata(type, EventMetadata);
    const schema = schemaOf(type, name, metadata);
    checkIndexes(type, schema, options.indexes);
    metadata.definition = definitionOf(schema, options);
    internal.streams.register(name, metadata.definition);
  };
}

export function streamDefinitionOf(type: EventClass): EventStreamDefinition {
  const { definition } = GetMetadata(type, EventMetadata);
  if (!definition) {
    throw new TypeError(
      `${type.name} is not an event stream: decorate it with @RegisterEventStream`,
    );
  }
  return definition;
}

export function addRollup(
  type: EventClass,
  name: string,
  rollup: EventRollupDefinition<[tenantId: string]>,
): void {
  const definition = streamDefinitionOf(type);
  if (!isName(name) || Object.hasOwn(definition.rollups ?? {}, name)) {
    throw new TypeError(
      `"${name}" cannot name a rollup of ${definition.name}: use letters, digits and underscores, starting with a letter, and a name the stream does not have yet`,
    );
  }
  const metadata = GetMetadata(type, EventMetadata);
  if (definition.scope === "workspace") {
    const rollups = { ...definition.rollups, [name]: rollup };
    metadata.definition = { ...definition, rollups };
  } else {
    if (!takesNoWorkspace(rollup)) {
      throw new TypeError(
        `${definition.name} is project-wide: the retention of its rollup ${name} cannot depend on a workspace`,
      );
    }
    const rollups = { ...definition.rollups, [name]: rollup };
    metadata.definition = { ...definition, rollups };
  }
  internal.streams.register(definition.name, metadata.definition);
}
