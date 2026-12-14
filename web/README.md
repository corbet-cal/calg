# calg page

Svelte 5 + Vite, no framework beyond Svelte. The API is `../openapi.yaml`.

```
npm install
npm run build            # writes dist/ (not committed)
npm run check            # svelte-check
npm run fixture          # fixture server on :8787, serves dist and canned data (bun)
npm run dev              # vite on :5173, proxies /api to the fixture
npm test                 # builds, then Playwright in Chromium and Firefox against the fixture
```

Test environment notes:

- Chromium is `/usr/bin/chromium` (`CHROMIUM_PATH` overrides). Firefox is Playwright's own build:
  `npx playwright install firefox` (set `PLAYWRIGHT_BROWSERS_PATH` to keep it out of the home directory).
- In a container without nested user namespaces run with `FIREFOX_NO_SANDBOX=1`.
- `SHOT_DIR=<dir>` makes two tests save screenshots (the grid and the preview).
- Fixture helpers outside the API: `POST /__reset`, `POST /__emit {title}` or `{update:true}`, `POST /__stale`.
