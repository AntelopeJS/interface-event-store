import { antelopeKnipConfig } from "@antelopejs/tooling-configs/knip";

/**
 * `ajs module test` runs the compiled suites and builds its test project from
 * `src/antelope.test.ts`, which loads `test/memory-provider`, whose entry is the
 * compiled `memory-module.ts`. The compiled tree ships in the package, and the
 * modules implementing this interface run it as their conformance suite.
 */
export default antelopeKnipConfig({
  entry: [
    "src/tests/**/*.test.ts",
    "src/tests/helpers/memory-module.ts",
    "src/antelope.test.ts",
  ],
});
