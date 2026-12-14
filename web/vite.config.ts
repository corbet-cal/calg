import { defineConfig } from "vite";
import { svelte } from "@sveltejs/vite-plugin-svelte";

// `npm run dev` proxies the API to the fixture server (`npm run fixture`).
const target = `http://127.0.0.1:${process.env.FIXTURE_PORT ?? 8787}`;

export default defineConfig({
  plugins: [svelte()],
  server: { proxy: { "/api": target, "/auth": target } },
  build: { target: "es2022", sourcemap: false },
});
