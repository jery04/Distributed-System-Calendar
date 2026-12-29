/**
 * Vite.config script.
 * Provides implementation and supporting behavior for the project.
 */
import { defineConfig, type ProxyOptions } from "vite";  // Imports implementation dependencies
import react from "@vitejs/plugin-react";  // Imports implementation dependencies

// Each stateless API gets its own same-origin prefix so the UI can fail over
// when one of the three reference APIs is down (see src/lib/api.ts).
const apiProxy: Record<string, ProxyOptions> = {
  "/api/1": { target: "http://localhost:8081", rewrite: (path) => path.replace(/^\/api\/1/, "") },
  "/api/2": { target: "http://localhost:8082", rewrite: (path) => path.replace(/^\/api\/2/, "") },
  "/api/3": { target: "http://localhost:8083", rewrite: (path) => path.replace(/^\/api\/3/, "") },
  "/v1": { target: "http://localhost:8081" },
  "/health": { target: "http://localhost:8081" }
};

export default defineConfig({
  plugins: [react()],
  server: {
    port: 5173,
    proxy: apiProxy
  },
  preview: {
    port: 4173,
    proxy: apiProxy
  }
});
