import { ImplementInterface } from "@antelopejs/interface-core";

import * as eventStore from "../../index";
import { CreateMemoryProvider } from "./memory-provider";

/** Attaches the reference provider, as a provider module does. */
export function construct(): void {
  ImplementInterface(eventStore, { internal: CreateMemoryProvider() });
}
