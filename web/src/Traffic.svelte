<script lang="ts">
  import { app } from "./store.svelte";
  import { clock, providerName } from "./util";

  const conn = (id: string) => {
    const c = app.me?.connections.find((x) => x.id === id);
    return c ? (providerName[c.provider] ?? c.provider) : "";
  };
  const way = (d?: string | null) => (d === "in" ? "to us" : d === "out" ? "to them" : "");
</script>

<p class="muted">
  What goes through, newest first.
  <span class="pill" class:ok={app.streaming}>{app.streaming ? "live" : "reconnecting"}</span>
</p>

<table class="list traffic">
  <thead>
    <tr><th>Time</th><th>Connection</th><th>Direction</th><th>Op</th><th>Title</th><th>Calendar</th><th>Result</th></tr>
  </thead>
  <tbody>
    {#each app.rows as r (r.id)}
      <tr class="row-{r.op}" data-op={r.op}>
        <td>{clock(r.updated_at ?? r.at)}</td>
        <td>{conn(r.connection)}</td>
        <td>{way(r.direction)}</td>
        <td><span class="op {r.op}">{r.op}</span></td>
        <td>
          {r.title}
          {#if r.counts}
            <span class="muted">({r.counts.add} added, {r.counts.change} changed, {r.counts.remove} removed)</span>
          {/if}
        </td>
        <td>{#if r.from || r.to}{r.from ?? ""} <span aria-label="to">&rarr;</span> {r.to ?? ""}{/if}</td>
        <td>
          {#if r.ok}<span class="okmark">ok</span>{:else}<span class="fail">FAIL</span>
            {#if r.detail}<div class="muted">{r.detail}</div>{/if}{/if}
          {#if r.ok && r.op === "conflict" && r.detail}<div class="muted">kept the other; lost: {r.detail}</div>{/if}
        </td>
      </tr>
    {:else}
      <tr><td colspan="7" class="muted">Nothing has gone through yet.</td></tr>
    {/each}
  </tbody>
</table>
