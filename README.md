# calg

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
* The **echo guard** refuses a declaration in which one calendar is both a source and a destination, so a copy can never be copied on.
* It cannot create what Keeper only creates in its interface: the sign-in (account) of an outside calendar, and the API token itself. A declared account that is not connected yet is an error that names the accounts Keeper has.
* The token is read from the first line of a file (never from the command line). The token belongs to one person, so `calg` only ever sees that person's calendars: it cannot touch other people's.
* Idempotent: a second `apply` sends no write. Placeholders `@NAME@` in the declaration (a login that is private) are filled from `--set-file NAME=PATH`; an unfilled one is an error.

Exit codes: 0 holds (or applied), 3 drift (check only), 1 error (unknown account or calendar, a wrong token, Keeper refused).

The declaration is JSON: `accounts` (a key, the provider and the login as Keeper shows it), `settings` (a selector and the keys to set) and `mappings` (a source selector and destination selectors). A selector names an account and either one calendar or, without `calendar`, every calendar of the account minus `except`. `tests/common/mod.rs` holds a complete example (`DECL`).

## Tests

`cargo test`: a fake Keeper that mirrors the semantics read from Keeper's source (bearer token, replacing destination list, partial settings patch, writable destinations only) records every request. The tests prove: check writes nothing; apply converges; a second apply writes nothing; only differing declared keys are sent; things made in the web interface survive; a deleted declared rule is restored without losing the interface's rule; the echo guard; unknown names change nothing; real process exit codes 0, 3 and 1.

Licence: LGPL-3.0-or-later.
