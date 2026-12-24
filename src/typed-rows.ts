import type { EventAggregateRow } from "./provider";
import type { StoredEvent } from "./value";

export function typedRows<Row>(
  rows: readonly (StoredEvent | EventAggregateRow)[],
): Row[] {
  // SAFETY: a provider cannot know the types of a stream. The package checks written values against the declared field types, and the provider names what it computes after the groups and the figures it was asked for.
  return rows as Row[];
}
