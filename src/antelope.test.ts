import { defineConfig } from "@antelopejs/interface-core/config";

export default defineConfig({
  name: "interface-event-store-test",
  cacheFolder: ".antelope/cache",
  modules: {
    memory: {
      source: { type: "local", path: "test/memory-provider" },
    },
  },
  test: {
    folder: "dist/tests",
  },
});
