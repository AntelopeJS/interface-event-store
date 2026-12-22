/** A value JSON can write. */
export type JsonValue =
  | string
  | number
  | boolean
  | null
  | JsonValue[]
  | { [key: string]: JsonValue | undefined };

/** A value a condition or a group compares. */
export type EventScalar = string | number | boolean | Date;

/** A value a field holds. */
export type EventValue = JsonValue | Date;

/** An event as it crosses to a provider: its `_id` and its non-empty fields. */
export interface StoredEvent {
  /** Unique in the stream. */
  _id: string;
  [field: string]: EventValue;
}
