export function ago(iso: string | null | undefined, now: number): string {
  if (!iso) return "never";
  const s = Math.max(0, Math.round((now - Date.parse(iso)) / 1000));
  if (s < 60) return "just now";
  if (s < 3600) return `${Math.floor(s / 60)} min ago`;
  if (s < 86400) return `${Math.floor(s / 3600)} h ago`;
  return new Date(iso).toLocaleDateString();
}

export const clock = (iso: string) => new Date(iso).toLocaleTimeString([], { hour12: false });

export const providerName: Record<string, string> = {
  icloud: "iCloud",
  fastmail: "Fastmail",
  caldav: "CalDAV",
  google: "Google",
  microsoft: "Microsoft",
};

/** The provider's name for a person; an unknown key is shown as it is. */
export const nameOfProvider = (key: string | undefined | null): string => (key ? (providerName[key] ?? key) : "the other account");

/** The account state in words. The API values stay `proposed`, `live`, `stopped`. */
export const stateWord: Record<string, string> = {
  proposed: "waiting for you",
  live: "on",
  stopped: "stopped",
};

/** What happened, in words. The API values stay `add`, `change`, ... */
export const opWord: Record<string, string> = {
  add: "new",
  change: "changed",
  remove: "removed",
  conflict: "changed on both sides",
  error: "failed",
  summary: "summary",
  state: "status",
};

/** "3 new, 1 changed, 0 removed" */
export const countWords = (c: { add: number; change: number; remove: number }) =>
  `${c.add} new, ${c.change} changed, ${c.remove} removed`;
