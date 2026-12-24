import { ImplementInterface } from "@antelopejs/interface-core";

import * as eventStore from "../../index";
import { CreateMemoryProvider } from "./memory-provider";

export function construct(): void {
  const provider = CreateMemoryProvider();
  ImplementInterface(eventStore, { internal: provider });
  eventStore.OfferNewestOfEach(provider.readNewestOfEach);
}
