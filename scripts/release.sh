#!/usr/bin/env bash
# The release of calg: runs on a pushed version tag (see .forgejo/workflows/release.yml), nowhere else.
#
#   scripts/release.sh            build, then publish (needs the tag in GITHUB_REF_NAME and a job token)
#   scripts/release.sh --build    build only (what a rehearsal runs; publishes nothing)
#
# Steps: gates (the tag is vX.Y.Z[-pre], equals the version in Cargo.toml, the commit is on main, the version is
# not published yet), then the Dockerfile builds the page and the binary (`--features page`) in one place, the
# binary is taken out of the build, then the container image and the binary are published to the Forgejo
# registry of the organisation. Every publication is immutable: a version that exists is never overwritten.
#
# The registry credential is the job's own token (GITHUB_TOKEN of the run); it is read from the environment into
# a header file and never appears in an argument list. Nothing here reads a secret of ours.
set -euo pipefail
mode=${1:-publish}

tag=${GITHUB_REF_NAME:?the tag that started the run}
server=${GITHUB_SERVER_URL:?}
repo=${GITHUB_REPOSITORY:?}               # corbet-cal/calg
owner=${repo%%/*}
name=${repo##*/}
host=${server#*://}
image="$host/$owner/$name"
out=${RELEASE_OUT:-$PWD/release-out}

# ---- gates --------------------------------------------------------------------------------------------------
[[ $tag =~ ^v[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.]+)?$ ]] || { echo "the tag $tag is not vX.Y.Z[-pre]" >&2; exit 2; }
version=${tag#v}
manifest=$(sed -n 's/^version *= *"\(.*\)"/\1/p' Cargo.toml | head -n1)
[[ $manifest == "$version" ]] || { echo "Cargo.toml says $manifest, the tag says $version" >&2; exit 2; }
if [[ $mode != --build ]]; then
  git fetch --quiet --no-tags origin main
  git merge-base --is-ancestor HEAD FETCH_HEAD || { echo "the tagged commit is not on main" >&2; exit 2; }
fi

# the tools: the runner's own, else the prebuilt ones from the public Nix cache (nothing of ours is compiled with Nix)
if ! command -v buildah >/dev/null 2>&1; then
  exec nix shell nixpkgs#buildah nixpkgs#skopeo --command bash "$0" "$@"
fi
# rootless, no daemon: chroot isolation and the vfs store need no privileges beyond a user namespace
export BUILDAH_ISOLATION=${BUILDAH_ISOLATION:-chroot}
export STORAGE_DRIVER=${STORAGE_DRIVER:-vfs}

# ---- not twice ----------------------------------------------------------------------------------------------
hdr=$(mktemp)
trap 'rm -f "$hdr"' EXIT
umask 077
if [[ $mode != --build ]]; then
  printf 'Authorization: token %s\n' "${GITHUB_TOKEN:?the job token}" > "$hdr"
  code=$(curl -sS -o /dev/null -w '%{http_code}' -H @"$hdr" -X GET \
    "$server/api/packages/$owner/generic/$name/$version/calg-x86_64-linux-gnu" || true)
  [[ $code == 404 ]] || { echo "version $version is already published or unreadable (HTTP $code): refusing" >&2; exit 2; }
fi

# ---- build: the page, then the binary, in the Dockerfile ----------------------------------------------------
rm -rf "$out" && mkdir -p "$out"
buildah build --layers --target binary --output "type=local,dest=$out/bin" -f Dockerfile .
test -x "$out/bin/calg"
cp "$out/bin/calg" "$out/calg-x86_64-linux-gnu"
(cd "$out" && sha256sum calg-x86_64-linux-gnu > SHA256SUMS)
buildah build --layers -t "$image:$version" -f Dockerfile .
echo "built $version: $(cut -c1-16 "$out/SHA256SUMS")"
[[ $mode == --build ]] && exit 0

# ---- publish: the container image, then the binary and its checksum ----------------------------------------
# the registry login reads the token from standard input (never argv)
printf '%s' "$GITHUB_TOKEN" | buildah login --username "${GITHUB_ACTOR:-ci}" --password-stdin "$host"
buildah push "$image:$version" "docker://$image:$version"
for f in calg-x86_64-linux-gnu SHA256SUMS; do
  curl -sS --fail -H @"$hdr" -X PUT --upload-file "$out/$f" \
    "$server/api/packages/$owner/generic/$name/$version/$f"
done
echo "published $image:$version and $server/api/packages/$owner/generic/$name/$version/"
