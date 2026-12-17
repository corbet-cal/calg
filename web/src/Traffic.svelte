<script lang="ts">
  import { app } from "./store.svelte";
  import { clock, countWords, opWord, providerName } from "./util";

  const conn = (id: string) => {
    const c = app.me?.connections.find((x) => x.id === id);
    return c ? (providerName[c.provider] ?? c.provider) : "";
  };
  /** A provider key ("icloud") shown as its name ("iCloud"); anything else as it is. */
  const place = (v?: string | null) => (v ? (providerName[v] ?? v) : "");
  const way = (d: string | null | undefined, id: string) =>
    d === "in" ? "onto our server" : d === "out" ? `onto ${conn(id) || "the other account"}` : "";
</script>

<p class="muted">
  Every change, newest first.
  <span class="pill" class:ok={app.streaming}>{app.streaming ? "up to date" : "reconnecting"}</span>
</p>

<table class="list traffic">
  <thead>
    <tr><th>Time</th><th>Account</th><th>Way</th><th>What</th><th>Event</th><th>Calendar</th><th>Result</th></tr>
  </thead>
  <tbody>
    {#each app.rows as r (r.id)}
      <tr class="row-{r.op}" data-op={r.op}>
        <td>{clock(r.updated_at ?? r.at)}</td>
        <td>{conn(r.connection)}</td>
        <td>{way(r.direction, r.connection)}</td>
        <td><span class="op {r.op}">{opWord[r.op] ?? r.op}</span></td>
        <td>
          {r.title}
          {#if r.counts}
            <span class="muted">({countWords(r.counts)})</span>
          {/if}
        </td>
        <td>{#if r.from || r.to}{place(r.from)} <span aria-label="to">&rarr;</span> {place(r.to)}{/if}</td>
        <td>
          {#if r.ok}<span class="okmark">ok</span>{:else}<span class="fail">failed</span>
            {#if r.detail}<div class="muted">{r.detail}</div>{/if}{/if}
          {#if r.ok && r.op === "conflict" && r.detail}<div class="muted">kept the other version; replaced: {r.detail}</div>{/if}
        </td>
      </tr>
    {:else}
      <tr><td colspan="7" class="muted">Nothing has happened yet.</td></tr>
    {/each}
  </tbody>
</table>
