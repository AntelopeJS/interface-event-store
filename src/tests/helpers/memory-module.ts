import { ImplementInterface } from "@antelopejs/interface-core";

import * as eventStore from "../../index";
import { CreateMemoryProvider } from "./memory-provider";

export function construct(): void {
  ImplementInterface(eventStore, { internal: CreateMemoryProvider() });
}
