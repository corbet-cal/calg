#!/usr/bin/env bash
# Runs inside `unshare -rn` (see run.sh): starts the servers, runs the test binary, stops what it started.
set -uo pipefail
bin=$1; shift
here=$(cd "$(dirname "$0")" && pwd)
ip link set lo up
pids=()
stop_all() { for p in "${pids[@]}"; do kill "$p" 2>/dev/null; done; wait 2>/dev/null; }
trap stop_all EXIT

# their side: Radicale, user alice
mkdir -p "$W/rad/data"
echo 'alice:pwb-secret' > "$W/rad/users"
cat > "$W/rad/config" <<CFG
[server]
hosts = 127.0.0.1:5312
[auth]
type = htpasswd
htpasswd_filename = $W/rad/users
htpasswd_encryption = plain
[storage]
filesystem_folder = $W/rad/data
[logging]
level = warning
CFG
"$CALG_E2E_VENV/bin/radicale" --config "$W/rad/config" > "$W/rad.log" 2>&1 &
pids+=($!)

# the mail sink
"$CALG_E2E_VENV/bin/python" "$here/sink.py" "$W/mails" > "$W/sink.log" 2>&1 &
pids+=($!)

# our side: Stalwart 1.2.4 from a copy of the template
cp -r "$CALG_E2E_TEMPLATE" "$W/sw-data"
echo "{\"@type\":\"RocksDb\",\"path\":\"$W/sw-data\"}" > "$W/sw.json"
STALWART_RECOVERY_ADMIN=admin:adminpw "$CALG_E2E_STALWART" -c "$W/sw.json" > "$W/sw.log" 2>&1 &
pids+=($!)

curl -s --retry 40 --retry-connrefused --retry-delay 1 -o /dev/null http://127.0.0.1:5312/ || { echo "radicale did not start"; exit 3; }
curl -s --retry 40 --retry-connrefused --retry-delay 1 -o /dev/null http://127.0.0.1:8080/ || { echo "stalwart did not start"; cat "$W/sw.log" | tail; exit 3; }

export CALG_E2E_OURS=http://127.0.0.1:8080/dav/cal/alice%40test.local/
export CALG_E2E_OURS_USER=alice@test.local
export CALG_E2E_OURS_PASS=swalice-pw
export CALG_E2E_THEIRS=http://127.0.0.1:5312/alice/
export CALG_E2E_THEIRS_USER=alice
export CALG_E2E_THEIRS_PASS=pwb-secret
export CALG_E2E_MAILS="$W/mails"
export CALG_E2E_WORK="$W"
"$bin" --ignored --test-threads=1 "$@"
rc=$?
echo "e2e rc=$rc"
exit $rc
