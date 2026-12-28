<script lang="ts">
  import { api, type Calendar, type Pair } from "./api";
  import { act, app, preview } from "./store.svelte";
  import { providerName } from "./util";

  const me = $derived(app.me!);
  const ours = $derived(me.calendars.filter((c) => c.side === "ours"));
  const groups = $derived([
    { title: "Your calendars", rows: ours.filter((c) => c.kind === "own") },
    { title: "Calendars others share with you", rows: ours.filter((c) => c.kind === "shared") },
  ]);
  const byId = $derived(new Map(me.calendars.map((c) => [c.id, c])));
  const pairOf = (cal: Calendar, conn: string) => me.pairs.find((p) => p.ours === cal.id && p.connection === conn);
  const label = (cal: Calendar, conn: string) => {
    const c = me.connections.find((x) => x.id === conn)!;
    return `${cal.name} with ${providerName[c.provider] ?? c.provider}`;
  };
  const declared = $derived(me.pairs.filter((p) => p.origin === "declared"));
  const connName = (id: string) => {
    const c = me.connections.find((x) => x.id === id);
    return c ? (providerName[c.provider] ?? c.provider) : "";
  };

  function tick(cal: Calendar, conn: string, p: Pair | undefined, on: boolean) {
    return act(() =>
      p ? api("PUT", `/api/pairs/${p.id}`, { enabled: on }) : api("POST", "/api/pairs", { connection: conn, ours: cal.id }),
    );
  }
</script>

<p class="muted">
  A tick means this calendar is kept the same at that account, in both directions. <span class="star">*</span> means
  suggested: nothing happens until you switch the account on. A lock means it was set up for you and cannot be changed
  here.
</p>

<table class="grid">
  <thead>
    <tr>
      <th>Calendar on our server</th>
      {#each me.connections as c (c.id)}
        <th><span class="dot {c.state}" aria-hidden="true"></span> {providerName[c.provider] ?? c.provider}</th>
      {/each}
    </tr>
  </thead>
  {#each groups as g}
    <tbody>
      <tr class="group"><th colspan={me.connections.length + 1}>{g.title}</th></tr>
      {#each g.rows as cal (cal.id)}
        <tr data-cal={cal.name}>
          <th scope="row">{cal.name}{#if cal.planned} <span class="tag">new</span>{/if}</th>
          {#each me.connections as c (c.id)}
            {@const p = pairOf(cal, c.id)}
            {@const stopped = p?.state === "stopped" && (c.state === "live" || !!p.reason)}
            {@const on = !!p && p.state !== "off" && !stopped}
            {@const theirs = p?.theirs ? byId.get(p.theirs)?.name : null}
            <td class:off={!on} class:held={p?.state === "held" || stopped || !!p?.held_events?.length}>
              <label>
                <input
                  type="checkbox"
                  checked={on}
                  disabled={p?.origin === "declared" || stopped}
                  aria-label={label(cal, c.id)}
                  onchange={(e) => tick(cal, c.id, p, e.currentTarget.checked)}
                />
                {#if p?.origin === "proposed" && on}<span class="star" title="Suggested, not on yet">*</span>{/if}
              </label>
              {#if p?.origin === "declared"}
                <svg class="lock" viewBox="0 0 12 12" role="img" aria-label="set up for you: {p.why ?? ''}">
                  <title>{p.why}</title>
                  <rect x="2" y="5" width="8" height="6" rx="1" /><path d="M4 5V3.5a2 2 0 0 1 4 0V5" />
                </svg>
              {/if}
              {#if on && p?.theirs === null}<div class="muted small">will be created there</div>
              {:else if on && theirs && theirs.toLowerCase() !== cal.name}<div class="muted small">{theirs}</div>{/if}
              {#if p?.state === "held"}
                <div class="warn small">paused: {p.reason}</div>
                <button class="small" onclick={() => preview.open(`/api/pairs/${p.id}/review`)}>Look at it</button>
              {:else if stopped && p}
                <div class="warn small">stopped: {p.reason ?? "not running"}</div>
                {#if c.state === "live"}
                  <button class="small" onclick={() => preview.open(`/api/pairs/${p.id}/resume`)}>Check and switch on again</button>
                {/if}
                {#if p.origin !== "declared"}
                  <button class="small" onclick={() => tick(cal, c.id, p, false)}>Switch off</button>
                {/if}
              {/if}
              {#if p?.held_events?.length}
                {#each p.held_events as he (he.uid)}
                  <div class="warn small">held event: {he.title} — {he.reason}</div>
                {/each}
              {/if}
            </td>
          {/each}
        </tr>
      {/each}
    </tbody>
  {/each}
</table>

{#if declared.length}
  <h2>Set up for you</h2>
  <ul class="why">
    {#each declared as p (p.id)}
      <li><strong>{byId.get(p.ours)?.name} with {connName(p.connection)}</strong>: {p.why}</li>
    {/each}
  </ul>
{/if}
