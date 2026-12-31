import { fileURLToPath } from 'node:url';
import tailwindcss from '@tailwindcss/vite';
import react from '@vitejs/plugin-react';
import { defineConfig } from 'vitest/config';

// The host serves the build from its web root, same origin as the API (no CORS, the session cookie stays host-only).
const webRoot = fileURLToPath(new URL('../../dotnet/src/PolyTransit.Dashboard.Api/wwwroot', import.meta.url));

export default defineConfig({
  plugins: [react(), tailwindcss()],
  build: {
    outDir: webRoot,
    emptyOutDir: true,
    sourcemap: false,
    // No inline assets: the host's content-security policy allows only its own files (and data: images).
    assetsInlineLimit: 0,
  },
  server: {
    // Development only: the API host (run with its own settings) answers /api and /auth. Nothing here reaches the bundle.
    proxy: {
      '/api': { target: process.env['DASHBOARD_API_URL'] ?? 'https://localhost:5001', secure: false },
      '/auth': { target: process.env['DASHBOARD_API_URL'] ?? 'https://localhost:5001', secure: false },
    },
  },
  test: {
    environment: 'jsdom',
    globals: true,
    setupFiles: ['src/test/setup.ts'],
    include: ['src/**/*.test.{ts,tsx}'],   // scripts/*.test.mjs belong to node's own runner (npm run test:scan)
    css: false,
  },
});
