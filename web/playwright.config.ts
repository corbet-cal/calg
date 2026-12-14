import { defineConfig } from "@playwright/test";

const port = Number(process.env.FIXTURE_PORT ?? 8799);

// Chromium is the system one (override with CHROMIUM_PATH); Firefox is Playwright's own build
// (`npx playwright install firefox`, set PLAYWRIGHT_BROWSERS_PATH to keep it out of the home directory).
// In a container without nested user namespaces Firefox's content sandbox crashes the tab:
// run with FIREFOX_NO_SANDBOX=1 (test browser against the fixture only).
const firefoxOptions = process.env.FIREFOX_NO_SANDBOX
  ? { env: { ...process.env, MOZ_DISABLE_CONTENT_SANDBOX: "1", MOZ_DISABLE_GMP_SANDBOX: "1", MOZ_DISABLE_RDD_SANDBOX: "1", MOZ_DISABLE_SOCKET_PROCESS_SANDBOX: "1" } as Record<string, string>, firefoxUserPrefs: { "security.sandbox.content.level": 0 } }
  : {};

export default defineConfig({
  testDir: "tests",
  workers: 1, // the fixture holds one state
  reporter: "list",
  use: { baseURL: `http://127.0.0.1:${port}` },
  webServer: {
    command: "bun fixture/server.ts",
    url: `http://127.0.0.1:${port}/api/me`,
    env: { FIXTURE_PORT: String(port) },
    reuseExistingServer: false,
  },
  projects: [
    { name: "chromium", use: { browserName: "chromium", launchOptions: { executablePath: process.env.CHROMIUM_PATH ?? "/usr/bin/chromium" } } },
    { name: "firefox", use: { browserName: "firefox", launchOptions: firefoxOptions } },
  ],
});
