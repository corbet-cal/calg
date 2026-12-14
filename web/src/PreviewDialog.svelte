<script lang="ts">
  import type { Counts, PairPreview } from "./api";
  import { app, preview } from "./store.svelte";

  let dlg: HTMLDialogElement;
  let winner = $state<"ours" | "theirs" | "">("");
  let busy = $state(false);

  const p = $derived(app.preview);
  const conn = $derived(app.me?.connections.find((c) => c.id === p?.connection));
  const total = (f: (x: PairPreview) => number) => p?.pairs.reduce((n, x) => n + f(x), 0) ?? 0;
  const verb = { confirm: "Confirm", resume: "Resume", review: "Release held pair" };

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
  const counts = (c: Counts) => `+${c.add} ~${c.change} -${c.remove}`;
</script>

<dialog bind:this={dlg} onclose={() => preview.close()} aria-labelledby="pv-title">
  {#if p}
    <h2 id="pv-title">{verb[p.intent]}: {conn?.provider} {conn?.login}</h2>
    <p class="muted">Nothing has been written yet. +added ~changed -removed, per direction.</p>
    {#if app.stale}<p class="banner">The plan changed while you were reading. Read it again before you execute.</p>{/if}

    <table class="list">
      <thead><tr><th>Pair</th><th>To us</th><th>To them</th></tr></thead>
      <tbody>
        {#each p.pairs as x (x.pair)}
          <tr class:held={x.held}>
            <td>
              {x.ours_name} &harr; {x.theirs_name}
              {#if x.held}<div class="warn">held: {x.held_reason}</div>{/if}
              {#if x.items?.length}
                <details>
                  <summary>titles</summary>
                  <ul class="items">
                    {#each x.items as i}<li>{i.direction === "in" ? "to us" : "to them"}: {i.op} {i.title}</li>{/each}
                    {#if x.truncated}<li class="muted">and more</li>{/if}
                  </ul>
                </details>
              {/if}
              {#each x.conflicts ?? [] as c}
                {@const sideName = { ours: "our server", theirs: "the outside account" }}
                {@const copyName = { ours: "server's", theirs: "outside" }}
                {@const known = c.loser === "ours" ? "theirs" : "ours"}
                {@const other = c.loser}
                <div class="warn small" data-testid="conflict">
                  conflict: {c.title}.
                  {#if p.first_run && !winner}
                    If {sideName[known]} wins, the {copyName[other]} copy loses.{c.loser_text ? ` It said: ${c.loser_text}` : ""}
                    If {sideName[other]} wins, the {copyName[known]} copy loses.
                  {:else if p.first_run && winner !== known}
                    The {copyName[winner === "ours" ? "theirs" : "ours"]} copy loses.
                  {:else}
                    The {copyName[other]} copy loses.{c.loser_text ? ` It said: ${c.loser_text}` : ""}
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
        <legend>First run: if both sides hold the same event differently, which one wins?</legend>
        <label><input type="radio" name="winner" value="ours" bind:group={winner} /> Our server wins</label>
        <label><input type="radio" name="winner" value="theirs" bind:group={winner} /> The outside account wins</label>
      </fieldset>
    {/if}

    <div class="actions">
      <button onclick={() => dlg.close()}>Cancel</button>
      <button
        class="primary"
        disabled={busy || (p.first_run && !winner)}
        onclick={run}
      >
        Execute
      </button>
    </div>
  {/if}
</dialog>
