import type { EventValue } from "../../index";

/**
 * `typed` with values its type refuses, as a caller without types can pass them.
 */
export const unchecked = <T extends object>(
  typed: T,
  values: Record<string, EventValue>,
): T => Object.assign(typed, values);
