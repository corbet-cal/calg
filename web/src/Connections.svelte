<script lang="ts">
  import { api } from "./api";
  import { act, app, preview } from "./store.svelte";
  import { ago, providerName } from "./util";

  const me = $derived(app.me!);
  const count = (id: string, f: (s: string) => boolean) => me.pairs.filter((p) => p.connection === id && f(p.state)).length;
  const stop = (id: string) => act(() => api("POST", `/api/connections/${id}/stop`));
</script>

<p class="muted">
  Nothing is copied until you confirm a connection and read what will happen. Stop refuses every further change at
  once; a change already being sent completes; nothing is deleted; Resume shows a preview first. Changes on the outside account arrive within five minutes.
</p>

<table class="list">
  <thead>
    <tr><th>Connection</th><th>State</th><th>Pairs</th><th>Last run</th><th></th></tr>
  </thead>
  <tbody>
    {#each me.connections as c (c.id)}
      {@const held = count(c.id, (s) => s === "held")}
      <tr data-conn={c.provider}>
        <td>
          <strong>{providerName[c.provider] ?? c.provider}</strong>
          <div class="muted">{c.login}</div>
        </td>
        <td>
          <span class="dot {c.state}" aria-hidden="true"></span>
          <span data-testid="state-{c.provider}">{c.state}</span>
          {#if c.reason}<div class="muted">{c.reason}</div>{/if}
        </td>
        <td>
          {count(c.id, (s) => s === "live" || s === "held")} live,
          {count(c.id, (s) => s === "proposed")} proposed{#if held}, <span class="warn">{held} held</span>{/if}
        </td>
        <td>
          {#if c.last_run_error}<span class="fail">failed: {c.last_run_error}</span>
          {:else}{ago(c.last_run_at, app.now)}{/if}
        </td>
        <td class="actions">
          {#if c.state === "proposed"}
            <button class="primary" onclick={() => preview.open(`/api/connections/${c.id}/confirm`)}>Confirm</button>
          {:else if c.state === "live"}
            <button class="danger" onclick={() => stop(c.id)}>Stop</button>
          {:else}
            <button class="primary" onclick={() => preview.open(`/api/connections/${c.id}/resume`)}>Resume</button>
          {/if}
        </td>
      </tr>
    {:else}
      <tr><td colspan="5" class="muted">No connections declared yet.</td></tr>
    {/each}
  </tbody>
</table>
