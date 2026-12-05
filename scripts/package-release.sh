#!/usr/bin/env bash
set -euo pipefail

if [[ $# -ne 4 ]]; then
  echo "Usage: scripts/package-release.sh TAG TARGET BINARY DIST" >&2
  exit 2
fi

tag=$1
target=$2
binary=$3
dist=$4
if [[ ! "$tag" =~ ^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$ ]]; then
  echo "Expected a stable release tag vMAJOR.MINOR.PATCH." >&2
  exit 2
fi
case "$target" in
  aarch64-apple-darwin|x86_64-apple-darwin|aarch64-unknown-linux-gnu|x86_64-unknown-linux-gnu) ;;
  *) echo "Unsupported release target." >&2; exit 2 ;;
esac

root="$(cd "$(dirname "$0")/.." && pwd)"
mkdir -p "$dist"
dist="$(cd "$dist" && pwd)"
stage="$(mktemp -d)"
trap 'rm -f -- "$stage/asrv" "$stage/LICENSE"; rmdir -- "$stage"' EXIT
install -m 0755 "$binary" "$stage/asrv"
install -m 0644 "$root/LICENSE" "$stage/LICENSE"
"$stage/asrv" --json version | jq -e --arg version "${tag#v}" '.version == $version' >/dev/null

stem="asrv-$tag-$target"
# Exclude local macOS metadata from installable archives.
COPYFILE_DISABLE=1 tar -C "$stage" -czf "$dist/$stem.tar.gz" asrv LICENSE
(
  cd "$dist"
  shasum -a 256 "$stem.tar.gz" > "$stem.sha256"
)
