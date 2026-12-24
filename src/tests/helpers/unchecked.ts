import type { EventValue } from "../../index";

export const unchecked = <T extends object>(
  typed: T,
  values: Record<string, EventValue>,
): T => Object.assign(typed, values);
