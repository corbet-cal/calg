// Types follow openapi.yaml at the repository root; keep the two in step.
export type Side = "ours" | "theirs";
export type ConnState = "proposed" | "live" | "stopped";
export type PairState = "proposed" | "live" | "stopped" | "held" | "off";

export interface Connection {
  id: string;
  provider: string;
  login: string;
  state: ConnState;
  state_at: string;
  state_by?: string | null;
  reason?: string | null;
  last_run_at?: string | null;
  last_run_error?: string | null;
}
export interface Calendar {
  id: string;
  side: Side;
  connection?: string | null;
  name: string;
  kind: "own" | "shared" | "external";
  planned?: boolean;
}
export interface Pair {
  id: string;
  connection: string;
  ours: string;
  theirs: string | null;
  direction: "both";
  origin: "proposed" | "ticked" | "declared";
  state: PairState;
  why?: string | null;
  reason?: string | null;
  held_events?: { uid: string; title: string; reason: string }[];
}
export interface Me {
  person: string;
  /** Why the person has to sign in again before anything syncs (null: nothing to do). */
  signin: string | null;
  connections: Connection[];
  calendars: Calendar[];
  pairs: Pair[];
  hold_rule: { max_removals: number; max_percent: number };
}
export interface Counts {
  add: number;
  change: number;
  remove: number;
}
export interface PreviewItem {
  direction: "in" | "out";
  op: "add" | "change" | "remove";
  title: string;
}
export interface PairPreview {
  pair: string;
  ours_name: string;
  theirs_name: string;
  held?: boolean;
  held_reason?: string | null;
  blocked?: boolean;
  stopped?: boolean;
  in: Counts;
  out: Counts;
  items?: PreviewItem[];
  truncated?: boolean;
  conflicts?: { title: string; loser: Side; loser_text?: string }[];
}
export interface Preview {
  id: string;
  connection: string;
  intent: "confirm" | "resume" | "review";
  first_run: boolean;
  expires_at: string;
  pairs: PairPreview[];
}
export interface Activity {
  id: string;
  at: string;
  updated_at?: string;
  connection: string;
  pair?: string | null;
  direction?: "in" | "out" | null;
  op: "add" | "change" | "remove" | "conflict" | "error" | "summary" | "state";
  title: string;
  from?: string | null;
  to?: string | null;
  ok: boolean;
  detail?: string | null;
  uid?: string | null;
  run?: string | null;
  counts?: Counts | null;
}

/** An RFC 9457 problem; `preview` is set when a preview went stale. */
export class Problem extends Error {
  constructor(
    public status: number,
    public type: string,
    title: string,
    public detail?: string,
    public preview?: Preview,
  ) {
    super(detail ? `${title}: ${detail}` : title);
  }
}

export async function api<T>(method: string, path: string, body?: unknown): Promise<T> {
  const res = await fetch(path, {
    method,
    credentials: "same-origin",
    headers: body === undefined ? {} : { "Content-Type": "application/json" },
    body: body === undefined ? undefined : JSON.stringify(body),
  });
  if (res.status === 401) {
    location.assign("/auth/login");
    throw new Problem(401, "unauthorized", "Signing in");
  }
  if (!res.ok) {
    const p = await res.json().catch(() => ({}));
    throw new Problem(res.status, p.type ?? "error", p.title ?? res.statusText, p.detail, p.preview);
  }
  return res.status === 204 ? (undefined as T) : res.json();
}
