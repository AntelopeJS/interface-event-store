import { ImplementInterface } from "@antelopejs/interface-core";
import path from "node:path";

import type * as eventStore from "../../index";
import { CreateMemoryProvider } from "./memory-provider";

const TESTS_ROOT = path.resolve(__dirname, "..") + path.sep;
const PACKAGE_ROOT = path.resolve(__dirname, "../..") + path.sep;

/**
 * A second copy of this package bound to a reference provider of its own, as
 * the core gives a module for each provider it connects to.
 */
export async function openSecondBinding(): Promise<typeof eventStore> {
  const loaded = Object.entries(require.cache).filter(
    ([file]) => file.startsWith(PACKAGE_ROOT) && !file.startsWith(TESTS_ROOT),
  );
  for (const [file] of loaded) delete require.cache[file];
  try {
    const copy = await import("../../index");
    ImplementInterface(copy, { internal: CreateMemoryProvider() });
    return copy;
  } finally {
    for (const [file, module] of loaded) require.cache[file] = module;
  }
}
