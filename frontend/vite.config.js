import { defineConfig } from "vite";

export default defineConfig({
  server: { host: "127.0.0.1", proxy: { "/api": process.env.LC_DEV_API || "http://127.0.0.1:8080" } }
});
