<script lang="ts">
  import { onMount } from "svelte";
  import { api } from "./api";
  import { act, app, start } from "./store.svelte";
  import Connections from "./Connections.svelte";
  import Grid from "./Grid.svelte";
  import Traffic from "./Traffic.svelte";
  import PreviewDialog from "./PreviewDialog.svelte";

  const tabs = ["Accounts", "Which calendars", "What happened"] as const;
  let tab = $state<(typeof tabs)[number]>("Accounts");
  const running = $derived(app.me?.connections.some((c) => c.state !== "stopped") ?? false);

  onMount(start);

  const stopAll = () => act(() => api("POST", "/api/stop"));
  const logout = async () => {
    await api("POST", "/auth/logout");
    location.assign("/auth/login");
  };
</script>

<header>
  <h1>Your calendars, the same everywhere</h1>
  <div class="tabs" role="tablist">
    {#each tabs as t}
      <button role="tab" aria-selected={tab === t} class:active={tab === t} onclick={() => (tab = t)}>{t}</button>
    {/each}
  </div>
  <span class="spacer"></span>
  <button class="danger" onclick={stopAll} disabled={!running} title="Stop every account now. Nothing is deleted.">
    STOP EVERYTHING
  </button>
  {#if app.me}<span class="who">{app.me.person} <button class="link" onclick={logout}>sign out</button></span>{/if}
</header>

{#if app.me?.signin}
  <div class="banner signin" role="alert" data-testid="signin">
    <strong>Sign in again.</strong> {app.me.signin}. Nothing is deleted, and nothing is kept the same until you do.
    <a href="/auth/login">Sign in again</a>
  </div>
{/if}

{#if app.error}
  <div class="banner" role="alert">{app.error} <button class="link" onclick={() => (app.error = "")}>dismiss</button></div>
{/if}

<main>
  {#if !app.me}
    <p class="muted">Loading</p>
  {:else if tab === "Accounts"}
    <Connections />
  {:else if tab === "Which calendars"}
    <Grid />
  {:else}
    <Traffic />
  {/if}
</main>

<PreviewDialog />
