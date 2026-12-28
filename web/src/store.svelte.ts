import { api, Problem, type Activity, type Me, type Preview } from "./api";

const KEEP = 500;

/** The one reactive state of the page. */
export const app = $state({
  me: null as Me | null,
  rows: [] as Activity[], // newest first
  streaming: false,
  error: "",
  preview: null as Preview | null,
  stale: false, // the shown preview replaced an older one
  now: Date.now(),
});

export function fail(e: unknown) {
  app.error = e instanceof Problem || e instanceof Error ? e.message : String(e);
}

export async function reload() {
  try {
    app.me = await api<Me>("GET", "/api/me");
  } catch (e) {
    fail(e);
  }
}

/** Run an action, then show the fresh record. Errors land in the banner. */
export async function act<T>(f: () => Promise<T>): Promise<T | undefined> {
  app.error = "";
  try {
    const r = await f();
    await reload();
    return r;
  } catch (e) {
    fail(e);
    await reload();
  }
}

function upsert(row: Activity) {
  const i = app.rows.findIndex((r) => r.id === row.id);
  if (i >= 0) app.rows[i] = row;
  else {
    app.rows.push(row);
    app.rows.sort((a, b) => (a.at < b.at ? 1 : a.at > b.at ? -1 : a.id < b.id ? 1 : -1));
    if (app.rows.length > KEEP) app.rows.length = KEEP;
  }
}

/** Start: load the record and the recent traffic, then follow the stream. No polling. */
export async function start() {
  setInterval(() => (app.now = Date.now()), 30_000); // only re-renders "3 min ago"
  await reload();
  try {
    (await api<Activity[]>("GET", "/api/activity?limit=100")).forEach(upsert);
  } catch (e) {
    fail(e);
  }
  const es = new EventSource("/api/stream");
  es.onopen = () => (app.streaming = true);
  es.onerror = () => (app.streaming = false); // the browser reconnects and replays by Last-Event-ID
  es.onmessage = (ev) => {
    const row: Activity = JSON.parse(ev.data);
    const prev = app.rows.find((r) => r.id === row.id);
    const resolved = !!prev && !prev.ok && prev.op === "error" && row.ok;
    upsert(row);
    if (row.op === "state" || row.op === "error" || resolved) reload();
  };
}

export const preview = {
  async open(path: string) {
    await act(async () => {
      app.preview = await api<Preview>("POST", path);
      app.stale = false;
    });
  },
  close() {
    app.preview = null;
  },
  async execute(winner?: "ours" | "theirs") {
    const p = app.preview;
    if (!p) return;
    app.error = "";
    try {
      await api("POST", `/api/previews/${p.id}/execute`, winner ? { winner } : {});
      app.preview = null;
    } catch (e) {
      if (e instanceof Problem && e.preview) {
        app.preview = e.preview; // the plan moved: read it again
        app.stale = true;
      } else {
        fail(e);
        app.preview = null;
      }
    }
    await reload();
  },
};
