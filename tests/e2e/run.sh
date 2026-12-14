#!/usr/bin/env bash
# The end-to-end proof, entirely local: Stalwart 1.2.4 (our side) and Radicale (their side) and a mail sink
# run inside an unprivileged user+network namespace (`unshare -rn`: own loopback, invisible from the LAN, no
# host root involved); PostgreSQL runs outside on a unix socket (a socket file crosses the namespace, PostgreSQL
# refuses to run as the namespace's "root"). Nothing live is touched; every process started here is stopped
# by its PID at the end.
#
#   CALG_E2E_STALWART   the Stalwart 1.2.4 release binary
#   CALG_E2E_TEMPLATE   a Stalwart data directory with the account alice@test.local (password swalice-pw), the
#                       outbound route to the sink (127.0.0.1:2525) and the strategy that uses it
#   CALG_E2E_VENV       a Python venv with radicale and aiosmtpd
#   CALG_PG_BIN         the directory of initdb and pg_ctl
#   tests/e2e/run.sh [cargo test arguments after --]
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../.." && pwd)
: "${CALG_E2E_STALWART:?}" "${CALG_E2E_TEMPLATE:?}" "${CALG_E2E_VENV:?}" "${CALG_PG_BIN:?}"
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$root/target}"
W=$(mktemp -d /tmp/calge2e.XXXXXX)
pgpid=
cleanup() {
  [ -n "$pgpid" ] && "$CALG_PG_BIN/pg_ctl" -D "$W/pgdata" -m immediate -w stop >/dev/null 2>&1 || true
}
trap cleanup EXIT

# the tests are built first, outside the namespace (it has no network)
cd "$root"
export CALG_T="${CALG_E2E_TEST:-e2e}"
bin=$(cargo test --test "${CALG_E2E_TEST:-e2e}" --no-run --message-format=json 2>/dev/null | python3 -c '
import json, os, sys
for l in sys.stdin:
    m = json.loads(l)
    if m.get("reason") == "compiler-artifact" and m.get("target", {}).get("name") == os.environ["CALG_T"] and m.get("executable"):
        print(m["executable"])')
[ -x "$bin" ] || { echo "no e2e test binary"; exit 2; }

"$CALG_PG_BIN/initdb" -D "$W/pgdata" -A trust -U calg --no-sync -E UTF8 --locale=C >/dev/null
mkdir "$W/pg"
"$CALG_PG_BIN/pg_ctl" -D "$W/pgdata" -o "-c listen_addresses= -c unix_socket_directories=$W/pg -c fsync=off -c synchronous_commit=off -c full_page_writes=off" -l "$W/pg.log" -w start >/dev/null
pgpid=1
export CALG_TEST_PG_SOCKET="$W/pg"

export W
unshare -rn bash "$here/inner.sh" "$bin" "$@"
