<script lang="ts">
  import type { PairPreview, Side } from "./api";
  import { app, preview } from "./store.svelte";
  import { countWords, nameOfProvider } from "./util";

  let dlg: HTMLDialogElement;
  let winner = $state<"ours" | "theirs" | "">("");
  let busy = $state(false);

  const p = $derived(app.preview);
  const conn = $derived(app.me?.connections.find((c) => c.id === p?.connection));
  const isFirst = $derived(!!p?.first_run && (p.intent === "confirm" || !conn?.last_run_at));
  // a calendar that cannot run is left out; only when none is left is there nothing to do
  const allBlocked = $derived(!!p?.pairs.length && p.pairs.every((x) => x.blocked));
  const total = (f: (x: PairPreview) => number) => p?.pairs.reduce((n, x) => n + f(x), 0) ?? 0;
  const provider = $derived(nameOfProvider(conn?.provider));
  const heading = $derived(
    p?.intent === "review"
      ? `Paused calendar: ${provider} ${conn?.login ?? ""}`
      : `Before anything changes: ${provider} ${conn?.login ?? ""}`,
  );
  // whose copy is kept, and which version is replaced, in words
  const keepOf = (s: Side) => (s === "ours" ? "our server's" : `${provider}'s`);
  const versionOf = (s: Side) => (s === "ours" ? "the version on our server" : `the ${provider} version`);
  const upper = (t: string) => t.charAt(0).toUpperCase() + t.slice(1);
  const opWord = { add: "new", change: "changed", remove: "removed" };

  $effect(() => {
    void p?.id; // a new plan asks again
    winner = "";
    if (p && !dlg.open) dlg.showModal();
    if (!p && dlg.open) dlg.close();
  });

  async function run() {
    busy = true;
    await preview.execute(winner || undefined);
    busy = false;
  }
  const counts = countWords;
</script>

<dialog bind:this={dlg} onclose={() => preview.close()} aria-labelledby="pv-title">
  {#if p}
    <h2 id="pv-title">{heading}</h2>
    <p class="muted">Nothing has changed yet. This is what will happen:</p>
    {#if p.intent === "review"}<p class="muted">This calendar is paused and waiting for you. Read the reason and what will happen below before you press Do it.</p>{/if}
    {#if app.stale}<p class="banner">Something changed while you were reading. Please read it again before you press Do it.</p>{/if}

    <table class="list">
      <thead><tr><th>Calendar</th><th>Onto our server</th><th>Onto {provider}</th></tr></thead>
      <tbody>
        {#each p.pairs as x (x.pair)}
          <tr class:held={x.held}>
            <td>
              {x.ours_name} &harr; {x.theirs_name}
              {#if x.held}<div class="warn">{x.stopped ? "stopped:" : "paused:"} {x.held_reason}</div>{/if}
              {#if x.blocked && !allBlocked}<div class="warn small">This calendar is left out and stays off. The others are switched on.</div>{/if}
              {#if x.items?.length}
                <details>
                  <summary>show the events</summary>
                  <ul class="items">
                    {#each x.items as i}<li>{i.direction === "in" ? "onto our server" : `onto ${provider}`}: {opWord[i.op] ?? i.op} {i.title}</li>{/each}
                    {#if x.truncated}<li class="muted">and more</li>{/if}
                  </ul>
                </details>
              {/if}
              {#each x.conflicts ?? [] as c}
                {@const known = c.loser === "ours" ? "theirs" : "ours"}
                {@const other = c.loser}
                <div class="warn small" data-testid="conflict">
                  Changed on both sides: {c.title}.
                  {#if p.first_run && !winner}
                    If you keep {keepOf(known)}, {versionOf(other)} is replaced.{c.loser_text ? ` It said: ${c.loser_text}.` : ""}
                    If you keep {keepOf(other)}, {versionOf(known)} is replaced.
                  {:else if p.first_run && winner !== known}
                    {upper(versionOf(winner === "ours" ? "theirs" : "ours"))} is replaced.
                  {:else}
                    {upper(versionOf(other))} is replaced.{c.loser_text ? ` It said: ${c.loser_text}.` : ""}
                  {/if}
                </div>
              {/each}
            </td>
            <td class="nowrap">{counts(x.in)}</td>
            <td class="nowrap">{counts(x.out)}</td>
          </tr>
        {/each}
      </tbody>
      <tfoot>
        <tr>
          <th>Total</th>
          <th class="nowrap">{counts({ add: total((x) => x.in.add), change: total((x) => x.in.change), remove: total((x) => x.in.remove) })}</th>
          <th class="nowrap">{counts({ add: total((x) => x.out.add), change: total((x) => x.out.change), remove: total((x) => x.out.remove) })}</th>
        </tr>
      </tfoot>
    </table>

    {#if p.first_run}
      <fieldset>
        <legend>{isFirst ? "The first time: if the same event looks different on both sides, which one should be kept?" : "Changed on both sides: which version should be kept?"}</legend>
        <label><input type="radio" name="winner" value="ours" bind:group={winner} /> Keep our server's</label>
        <label><input type="radio" name="winner" value="theirs" bind:group={winner} /> Keep {provider}'s</label>
      </fieldset>
    {/if}

    <div class="actions">
      <button onclick={() => dlg.close()}>Cancel</button>
      <button
        class="primary"
        disabled={busy || allBlocked || (p.first_run && !winner)}
        onclick={run}
      >
        Do it
      </button>
    </div>
  {/if}
</dialog>
