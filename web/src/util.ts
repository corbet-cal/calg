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
