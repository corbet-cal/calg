// Fixture server for developing and testing the page: serves the routes of ../../openapi.yaml with
// canned data for the owner's 15 calendars, and the built page from ../dist.
//   bun fixture/server.ts            (port FIXTURE_PORT, default 8787)
// Test helpers (not part of the API): POST /__reset, POST /__emit {title?|update:true}, POST /__stale, POST /__signin
// (the person has to sign in again until /auth/login is visited).
import type { Activity, Calendar, Connection, Counts, Pair, Preview, PairPreview } from "../src/api";

const port = Number(process.env.FIXTURE_PORT ?? 8787);
const dist = new URL("../dist/", import.meta.url).pathname;

let seq = 0;
const rid = () => `00000000-0000-7000-8000-${(++seq).toString(16).padStart(12, "0")}`;
const uid = () => crypto.randomUUID();
const ago = (min: number) => new Date(Date.now() - min * 60_000).toISOString();

const OWN = ["main", "networking", "interviews", "coffee chats", "social events", "focus"];
const SHARED = ["acct", "real", "admin", "career", "mail", "social", "med", "order", "org"];
const THEIRS_NAME: Record<string, string> = { focus: "Blocks" }; // iCloud still says Blocks
const TITLES = ["Dentist check-up", "Interview with Acme", "Coffee with Sam", "Invoice 2026-114 due", "Focus: write plan", "Meetup: Rust Zurich"];

let failId = "";
let cals: Calendar[], conns: Connection[], pairs: Pair[], rows: Activity[], previews: Map<string, Preview>, staleOnce: boolean;
const clients = new Set<ReadableStreamDefaultController<string>>();

let signinReason: string | null = null;

function seed() {
  signinReason = null;
  seq = 0;
  staleOnce = false;
  previews = new Map();
  cals = [];
  pairs = [];
  rows = [];
  const mk = (side: Calendar["side"], name: string, kind: Calendar["kind"], connection: string | null = null, planned = false) => {
    const c: Calendar = { id: uid(), side, connection, name, kind, planned };
    cals.push(c);
    return c;
  };
  const icloud: Connection = { id: uid(), provider: "icloud", login: "owner@icloud.example", state: "live", state_at: ago(600), state_by: "alice", last_run_at: ago(3) };
  const fastmail: Connection = { id: uid(), provider: "fastmail", login: "owner@fastmail.example", state: "proposed", state_at: ago(60), state_by: null };
  conns = [icloud, fastmail];
  const ours = [...OWN.map((n) => mk("ours", n, "own")), ...SHARED.map((n) => mk("ours", n, "shared"))];
  const pair = (o: Calendar, c: Connection, theirs: string | null, p: Partial<Pair>) =>
    pairs.push({ id: uid(), connection: c.id, ours: o.id, theirs, direction: "both", origin: "ticked", state: "live", ...p });
  for (const o of ours) {
    const t = mk("theirs", THEIRS_NAME[o.name] ?? o.name.replace(/\b\w/g, (m) => m.toUpperCase()), "external", icloud.id);
    if (o.name === "med") pair(o, icloud, t.id, { origin: "declared", why: "Medical appointments must always show on your phone." });
    else if (o.name === "social") pair(o, icloud, t.id, { origin: "declared", state: "off", why: "Social media events stay on our server and are never copied out." });
    else if (o.name === "order") pair(o, icloud, t.id, { state: "held", reason: "This would remove 14 events on our server, more than your limit of 10, so it waits for you to look." });
    else pair(o, icloud, t.id, {});
  }
  const personal = mk("theirs", "Personal", "external", fastmail.id), work = mk("theirs", "Work", "external", fastmail.id);
  OWN.forEach((n, i) => pair(ours[i], fastmail, i === 0 ? personal.id : i === 1 ? work.id : null, { origin: "proposed", state: "proposed" }));
  const row = (r: Partial<Activity>) => {
    const a: Activity = { id: rid(), at: ago(1), connection: icloud.id, direction: "out", op: "add", title: "", ok: true, ...r };
    rows.push(a);
    return a;
  };
  row({ at: ago(600), op: "summary", direction: null, title: "First import", counts: { add: 412, change: 0, remove: 0 }, from: "icloud", to: "our server" });
  TITLES.forEach((t, i) => row({ at: ago(30 - i * 4), direction: i % 2 ? "in" : "out", op: i === 4 ? "change" : "add", title: t, from: i % 2 ? "Networking" : "networking", to: i % 2 ? "networking" : "Networking", uid: uid() }));
  failId = row({ at: ago(9), direction: "out", op: "error", ok: false, title: "Quarterly review", from: "admin", to: "Admin", detail: "iCloud refused the change (403, the calendar is read-only).", uid: uid() }).id;
}
seed();

function send(r: Activity) {
  for (const c of clients) c.enqueue(`id: ${r.id}\ndata: ${JSON.stringify(r)}\n\n`);
}
function emit(r: Partial<Activity>) {
  const a: Activity = { id: rid(), at: new Date().toISOString(), connection: conns[0].id, direction: "in", op: "add", title: "", ok: true, ...r };
  rows.push(a);
  send(a);
  return a;
}
const stateRow = (c: Connection, title: string) => emit({ connection: c.id, op: "state", direction: null, title });

const problem = (status: number, type: string, title: string, detail?: string, extra: object = {}) =>
  Response.json({ type, title, status, detail, ...extra }, { status, headers: { "Content-Type": "application/problem+json" } });

const nameOf = (id: string | null) => cals.find((c) => c.id === id)?.name ?? "(to be created)";
const zero = (): Counts => ({ add: 0, change: 0, remove: 0 });

function makePreview(conn: Connection, intent: Preview["intent"], only?: Pair): Preview {
  const first = !conn.last_run_at;
  const list = only ? [only] : pairs.filter((p) => p.connection === conn.id && p.state !== "off");
  const pp: PairPreview[] = list.map((p, i) => {
    const held = p.state === "held";
    const x: PairPreview = {
      pair: p.id,
      ours_name: nameOf(p.ours),
      theirs_name: p.theirs ? nameOf(p.theirs) : `${nameOf(p.ours)} (new)`,
      held,
      held_reason: held ? p.reason : null,
      in: first ? { add: i % 3 ? 2 + i : 0, change: 0, remove: 0 } : held ? { add: 0, change: 1, remove: 14 } : { add: 0, change: i % 4 === 0 ? 1 : 0, remove: 0 },
      out: first ? { add: 5 + i, change: 0, remove: 0 } : zero(),
      items: [{ direction: held ? "in" : "out", op: held ? "remove" : "add", title: TITLES[i % TITLES.length] }],
    };
    if (i === 1 && first) x.conflicts = [{ title: "Interview with Acme", loser: "theirs", loser_text: "Interview, 10:00" }];
    return x;
  });
  const pv: Preview = { id: uid(), connection: conn.id, intent, first_run: first, expires_at: new Date(Date.now() + 600_000).toISOString(), pairs: pp };
  previews.set(pv.id, pv);
  return pv;
}

const connOf = (id: string) => conns.find((c) => c.id === id);
const live = (c: Connection) => (c.state === "live" ? "live" : "proposed");

async function route(req: Request, url: URL): Promise<Response> {
  const m = req.method, p = url.pathname;
  let hit: RegExpMatchArray | null;

  if (p === "/auth/login") return ((signinReason = null), new Response(null, { status: 302, headers: { Location: "/", "Set-Cookie": "calg_session=fixture; Path=/; HttpOnly" } }));
  if (p === "/auth/logout") return new Response(null, { status: 204 });
  if (p === "/api/me") return Response.json({ person: "alice", signin: signinReason, connections: conns, calendars: cals, pairs, hold_rule: { max_removals: 10, max_percent: 10 } });
  if (p === "/api/activity") {
    const after = url.searchParams.get("after") ?? "", limit = Number(url.searchParams.get("limit") ?? 100);
    return Response.json(rows.filter((r) => r.id > after).slice(-limit));
  }
  if (p === "/api/stream") {
    const last = req.headers.get("Last-Event-ID") ?? "";
    let ctl!: ReadableStreamDefaultController<string>;
    const body = new ReadableStream<string>({
      start(c) {
        ctl = c;
        clients.add(c);
        c.enqueue(": open\n\n");
        for (const r of rows.filter((r) => r.id > last && last)) c.enqueue(`id: ${r.id}\ndata: ${JSON.stringify(r)}\n\n`);
      },
      cancel() {
        clients.delete(ctl);
      },
    });
    return new Response(body.pipeThrough(new TextEncoderStream()), { headers: { "Content-Type": "text/event-stream", "Cache-Control": "no-cache" } });
  }
  if (m === "POST" && p === "/api/stop") {
    for (const c of conns.filter((c) => c.state !== "stopped")) stop(c);
    return Response.json(conns);
  }
  if (m === "POST" && (hit = p.match(/^\/api\/connections\/([^/]+)\/(confirm|resume|stop)$/))) {
    const c = connOf(hit[1]);
    if (!c) return problem(404, "not-found", "No such account");
    if (hit[2] === "stop") return Response.json(stop(c));
    if (hit[2] === "confirm" && c.state !== "proposed") return problem(409, "wrong-state", "Not waiting", "This account is already switched on or stopped; it is not waiting for you.");
    if (hit[2] === "resume" && c.state !== "stopped") return problem(409, "wrong-state", "Not stopped", "Only a stopped account can be switched on again.");
    return Response.json(makePreview(c, hit[2] as "confirm" | "resume"));
  }
  if (m === "POST" && (hit = p.match(/^\/api\/pairs\/([^/]+)\/review$/))) {
    const pr = pairs.find((x) => x.id === hit![1]);
    if (!pr || pr.state !== "held") return problem(409, "wrong-state", "Not paused");
    return Response.json(makePreview(connOf(pr.connection)!, "review", pr));
  }
  if (m === "POST" && (hit = p.match(/^\/api\/previews\/([^/]+)\/execute$/))) {
    const pv = previews.get(hit[1]);
    if (!pv) return problem(404, "not-found", "No such preview");
    const body = await req.json().catch(() => ({}));
    if (pv.first_run && !["ours", "theirs"].includes(body.winner)) return problem(400, "winner-required", "Choose the winner", "The first time needs a side to keep when the same event differs.");
    if (staleOnce) {
      staleOnce = false;
      previews.delete(pv.id);
      const fresh = makePreview(connOf(pv.connection)!, pv.intent);
      fresh.pairs[0].in.add += 1;
      return problem(409, "preview-changed", "Something changed", "Please read the new preview.", { preview: fresh });
    }
    previews.delete(pv.id);
    return Response.json(execute(pv));
  }
  if (m === "POST" && p === "/api/pairs") {
    const b = await req.json(), c = connOf(b.connection), o = cals.find((x) => x.id === b.ours);
    if (!c || !o) return problem(404, "not-found", "No such account or calendar");
    const np: Pair = { id: uid(), connection: c.id, ours: o.id, theirs: null, direction: "both", origin: "ticked", state: live(c) };
    pairs.push(np);
    return Response.json(np, { status: 201 });
  }
  if (m === "PUT" && (hit = p.match(/^\/api\/pairs\/([^/]+)$/))) {
    const pr = pairs.find((x) => x.id === hit![1]);
    if (!pr) return problem(404, "not-found", "No such calendar setup");
    if (pr.origin === "declared") return problem(409, "declared-pair", "Set up for you", pr.why ?? undefined);
    const { enabled } = await req.json();
    pr.state = enabled ? live(connOf(pr.connection)!) : "off";
    pr.origin = "ticked";
    return Response.json(pr);
  }
  // test helpers
  if (m === "POST" && p === "/__reset") return seed(), new Response(null, { status: 204 });
  if (m === "POST" && p === "/__signin") return ((signinReason = "Your sign-in has run out"), new Response(null, { status: 204 }));
  if (m === "POST" && p === "/__stale") return (staleOnce = true), new Response(null, { status: 204 });
  if (m === "POST" && p === "/__emit") {
    const b = await req.json().catch(() => ({}));
    if (b.update) {
      const r = rows.find((x) => x.id === failId);
      if (r) Object.assign(r, { ok: true, op: "change", detail: null, updated_at: new Date().toISOString() }), send(r);
      return new Response(null, { status: 204 });
    }
    return Response.json(emit({ title: b.title ?? `Fixture event ${seq}`, from: "main", to: "Main", direction: "in", uid: uid() }));
  }
  // the built page
  const file = Bun.file(dist + (p === "/" ? "index.html" : p.slice(1)));
  return (await file.exists()) ? new Response(file) : new Response(Bun.file(dist + "index.html"));
}

function stop(c: Connection) {
  if (c.state !== "stopped") {
    c.state = "stopped";
    c.state_at = new Date().toISOString();
    c.state_by = "alice";
    for (const p of pairs) if (p.connection === c.id && p.state === "live") p.state = "stopped";
    stateRow(c, `${c.provider} stopped`);
  }
  return c;
}

function execute(pv: Preview) {
  const c = connOf(pv.connection)!;
  const now = new Date().toISOString();
  if (pv.intent === "review") {
    const pr = pairs.find((x) => x.id === pv.pairs[0].pair)!;
    pr.state = live(c);
    pr.reason = null;
    emit({ connection: c.id, op: "state", direction: null, title: `${nameOf(pr.ours)} is no longer paused` });
    return c;
  }
  const tot = pv.pairs.reduce((n, x) => n + x.in.add + x.out.add, 0);
  for (const p of pairs.filter((x) => x.connection === c.id)) if (p.state === "proposed" || p.state === "stopped") p.state = "live";
  c.state = "live";
  c.state_at = c.last_run_at = now;
  c.state_by = "alice";
  stateRow(c, `${c.provider} is on`);
  if (pv.first_run) emit({ connection: c.id, op: "summary", direction: null, title: "First import", counts: { add: tot, change: 0, remove: 0 }, from: c.provider, to: "our server" });
  return c;
}

Bun.serve({
  port,
  hostname: "127.0.0.1",
  idleTimeout: 255,
  fetch: (req) => route(req, new URL(req.url)),
});
console.log(`fixture on http://127.0.0.1:${port}`);
