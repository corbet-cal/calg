<script lang="ts">
  import { api } from "./api";
  import { act, app, preview } from "./store.svelte";
  import { ago, providerName, stateWord } from "./util";

  const me = $derived(app.me!);
  const count = (id: string, f: (s: string) => boolean) => me.pairs.filter((p) => p.connection === id && f(p.state)).length;
  const stop = (id: string) => act(() => api("POST", `/api/connections/${id}/stop`));
</script>

<p class="muted">
  Your calendars on our server and at your other account are kept the same in both directions: a change on one side
  appears on the other. Nothing happens until you press Check and switch on and agree to what you see. Stop halts it
  at once; nothing is deleted. Changes made at the other account arrive within five minutes.
</p>

<table class="list">
  <thead>
    <tr><th>Account</th><th>Status</th><th>Calendars</th><th>Last checked</th><th></th></tr>
  </thead>
  <tbody>
    {#each me.connections as c (c.id)}
      {@const held = count(c.id, (s) => s === "held")}
      {@const stopped = count(c.id, (s) => s === "stopped")}
      <tr data-conn={c.provider}>
        <td>
          <strong>{providerName[c.provider] ?? c.provider}</strong>
          <div class="muted">{c.login}</div>
        </td>
        <td>
          <span class="dot {c.state}" aria-hidden="true"></span>
          <span data-testid="state-{c.provider}">{stateWord[c.state] ?? c.state}</span>
          {#if c.reason}<div class="muted">{c.reason}</div>{/if}
        </td>
        <td>
          {count(c.id, (s) => s === "live" || s === "held")} kept the same,
          {count(c.id, (s) => s === "proposed")} suggested{#if held}, <span class="warn">{held} paused</span>{/if}{#if c.state === "live" && stopped}, <span class="warn">{stopped} stopped</span>{/if}
        </td>
        <td>
          {#if c.last_run_error}<span class="fail">problem: {c.last_run_error}</span>
          {:else}{ago(c.last_run_at, app.now)}{/if}
        </td>
        <td class="actions">
          {#if c.state === "proposed"}
            <button class="primary" onclick={() => preview.open(`/api/connections/${c.id}/confirm`)}>Check and switch on</button>
          {:else if c.state === "live"}
            <button class="danger" onclick={() => stop(c.id)}>Stop</button>
          {:else}
            <button class="primary" onclick={() => preview.open(`/api/connections/${c.id}/resume`)}>Check and switch on again</button>
          {/if}
        </td>
      </tr>
    {:else}
      <tr><td colspan="5" class="muted">No account is set up yet.</td></tr>
    {/each}
  </tbody>
</table>
