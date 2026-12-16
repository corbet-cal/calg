# calg

<!-- ccid:security:begin (rendered by ccid render; do not edit by hand) -->
**Security and dependencies:** watched by Renovate (with OSV vulnerability alerts); an update is merged only when its tests pass. See the [security policy](SECURITY.md).
<!-- ccid:security:end -->

Gateway tool of the calendar family. It makes the [Keeper](https://keeper.sh) sync app (the calendar bridge to outside calendars such as iCloud) hold a **declaration** of which calendars are copied into which, and reports drift.

Keeper keeps its accounts, calendars and copy rules in its own database and offers them to people in a web interface. The same rules are reachable with a personal API token (`/api/v1`, written against Keeper 2.34.5). `calg` uses only that interface, so what it makes and what a person makes in the web interface are the same rows.

```
calg check --url https://sync.example.org --token-file token --declaration cal.json --set-file NAME=PATH ...   # list the drift, change nothing (exit 3 when there is drift)
calg apply --url https://sync.example.org --token-file token --declaration cal.json --set-file NAME=PATH ...   # make Keeper hold it
```

What it manages, and what it leaves alone:

* It manages **only what the declaration names**: copy rules between named calendars, and the Keeper settings of the calendars a settings block selects (only the keys named, for example whether a copy carries the event title).
* It **never deletes**. A rule that exists but is not declared (made by a person in the web interface) is printed as `notice:` and left alone. Keeper replaces a source's whole destination list when it is set; `calg` therefore always sends the union of what exists and what is declared.
* A declared rule or setting that somebody changed in the web interface is reported by `check` (`drift:`) and stays that way until `apply` runs again.
* A **pair** is one calendar of our server and the calendar of a provider that has the same purpose, synced both ways: `calg` makes the two rules A to B and B to A. Keeper never copies a copy (every copy it writes carries an event id that its own ingest skips), so a pair is safe. On top of that `calg` keeps a structural guard: a calendar belongs to ONE pair, the two sides are in two different accounts, a pair calendar is in no one-way rule, and in the one-way `mappings` a calendar may still not be both a source and a destination.
* It cannot create what Keeper only creates in its interface: the sign-in (account) of an outside calendar, and the API token itself. A declared account that is not connected yet is an error that names the accounts Keeper has.
* The token is read from the first line of a file (never from the command line). The token belongs to one person, so `calg` only ever sees that person's calendars: it cannot touch other people's.
* Idempotent: a second `apply` sends no write. Placeholders `@NAME@` in the declaration (a login that is private) are filled from `--set-file NAME=PATH`; an unfilled one is an error.

`--only NAME` limits a run to ONE declared pair: only its two calendars are looked up and changed, so a first live test needs only that pair to exist. Without it the whole declaration is resolved first, and one missing calendar stops everything before the first write.

Exit codes: 0 holds (or applied), 3 drift (check only), 1 error (unknown account or calendar, a wrong token, Keeper refused).

The declaration is JSON and belongs to ONE Keeper user (the API token is that person's; a second person gets a second file and a second token): `user` (a label, optional), `accounts` (a key, the provider and the login as Keeper shows it), `pairs` (a unique `name`, a `server` side and a `provider` side, each an account key and a calendar name, and optional `set`: Keeper settings written on BOTH calendars, because settings belong to the source calendar and in a pair each calendar is a source), `settings` (a selector and the keys to set) and `mappings` (one-way rules: a source selector and destination selectors). A selector names an account and either one calendar or, without `calendar`, every calendar of the account minus `except`. `tests/common/mod.rs` holds a complete example (`DECL`).

## calg serve: the sync page and the engine

`calg serve` keeps a person's calendars the same as the calendars of outside accounts (iCloud, Fastmail, any CalDAV server), both ways, and serves the sync page. Nothing syncs before the person confirms it in the page. `openapi.yaml` is the page's API.

```
calg serve --database "host=/run/postgresql user=calg dbname=calg" --declaration people.json \
  --status-dir /var/lib/calg/status --credentials /run/secrets/calg \
  --ours-url "https://mail.example.org/dav/cal/{account}/" --public-url https://sync.example.org \
  --oidc-issuer https://id.example.org --oidc-client calg-page
```

* **Record** (PostgreSQL, migrations embedded and run at start): people, connections, calendars, pairs, traffic, sessions and open previews (a restart keeps both). With `--database-ca <pem>` the connection uses TLS, trusts only that CA and checks the server name (what libpq calls `verify-full`); without it the connection is plain, and a `sslmode=require` without a CA is refused. Connections arrive `proposed` from the declaration (`people.<name>.external.<key>`); pairs are proposed from discovery; declared pairs are locked and carry their `why`. The declaration is read at start and again whenever the file changes (the kernel tells, nothing polls).
* **Engine** (vstorage, pimsync's core): one pair and one status file (`--status-dir/<pair id>.status`) per calendar pair; a live pair whose status file is gone stops with a reason and returns through a preview. Our side wins conflicts, the losing text is kept in the traffic row. A calendar emptied on one side holds the pair; more removals on our side than the person's rule allows (default more than 10 events, or more than 10 % of a calendar that holds at least 20 events) hold it too.
* **Mail rule**: no invitation or cancellation ever leaves our server because of a sync. Every event written to either side carries `SCHEDULE-AGENT=CLIENT` on every ATTENDEE and ORGANIZER, every delete carries `Schedule-Reply: F`. `tests/e2e.rs` proves it against Stalwart 1.2.4 with a mail sink.
* **Sign-in**: OpenID Connect authorization code with PKCE, public client (no secret), no password route. The session cookie is HttpOnly, Secure, SameSite=Strict; every write needs an `Origin` equal to `--public-url`.
* **Secrets**: only files under `--credentials` (`ours/<person>` for the account on our server, one file named by the connection's reference for each outside account), read when a run needs them, never logged, never stored in the record.
* **Discovery** lists only event calendars: one PROPFIND of `supported-calendar-component-set` per collection; a collection that names a component set without VEVENT (Reminders, a task list) is skipped. A collection whose answer is unclear is kept.
* **Page**: build `web/` (`npm ci && npm run build`) and compile with `--features page` to embed it; without the feature the binary serves the API only and `cargo test` needs no Node.

## Release

A pushed tag `vX.Y.Z` (it must equal the version in `Cargo.toml` and point at a commit of `main`) starts `.forgejo/workflows/release.yml` on a `linux` runner. It runs `scripts/release.sh`, which builds inside the `Dockerfile` (the page with Node, then the binary with `--features page`, then a `debian:bookworm-slim` image that carries only the binary and `libsqlite3`), and publishes to the Forgejo of `corbet-cal`: the container image `forge.corbet.ch/corbet-cal/calg:X.Y.Z` in the registry, and the binary `calg-x86_64-linux-gnu` with its `SHA256SUMS` as a generic package `calg/X.Y.Z`. A version that is already published is refused. `scripts/release.sh --build` builds both without publishing (a rehearsal). Nothing else triggers a release, and nothing here deploys: the deployment declares the image by version and digest.

## Tests

`cargo test` runs the Keeper tests below and, on a PostgreSQL it starts itself (`initdb` and `pg_ctl` on `PATH` or in `CALG_PG_BIN`): the record, the contract test of the gateway slot (`call::contract::gateway`), the service rules, the HTTP API with a sign-in through a small identity provider. `tests/e2e/run.sh` runs the end-to-end tests (`#[ignore]`d otherwise) against a local Stalwart 1.2.4 and a local Radicale inside an unprivileged network namespace, with a mail sink; its header lists the environment it needs.

`cargo test`: a fake Keeper that mirrors the semantics read from Keeper's source (bearer token, replacing destination list, partial settings patch, writable destinations only) records every request. The tests prove: check writes nothing; apply converges; a second apply writes nothing; only differing declared keys are sent; things made in the web interface survive; a deleted declared rule is restored without losing the interface's rule; the one-way echo guard; unknown names change nothing; real process exit codes 0, 3 and 1; for pairs: both rules of a pair are made and kept, settings land on both calendars, `--only` touches only its pair, a pair that lost one direction is reported and restored, one partner per calendar, a setting declared twice with different values is refused before any write.

Licence: LGPL-3.0-or-later.
