import { defineConfig } from "@playwright/test";

// Needs a registry started with Catalog__Enabled=true and authentication disabled (the Compose stack is): docker compose up -d --wait contract-registry
export default defineConfig({
  testDir: ".",
  testMatch: "*.spec.mjs",
  timeout: 30_000,
  retries: 0,
  reporter: [["list"]],
  use: { baseURL: process.env.POLYTRANSIT_REGISTRY_URL ?? "http://localhost:5050", browserName: "chromium", headless: true },
});
