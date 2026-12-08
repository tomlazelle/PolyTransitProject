import { defineConfig } from "vitest/config";

export default defineConfig({
  // The integration suites share one broker and some tests restart or freeze it, so test files must not overlap.
  test: { fileParallelism: false },
});
