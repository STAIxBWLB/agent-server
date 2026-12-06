#!/usr/bin/env bash
set -euo pipefail

if [[ $# -ne 2 ]]; then
  echo "Usage: scripts/check-release-assets.sh TAG DIST" >&2
  exit 2
fi

tag=$1
cd "$2"
for target in aarch64-apple-darwin x86_64-apple-darwin aarch64-unknown-linux-gnu x86_64-unknown-linux-gnu; do
  stem="asrv-$tag-$target"
  [[ "$(wc -l < "$stem.sha256")" -eq 1 ]]
  read -r digest filename < "$stem.sha256"
  [[ "$digest" =~ ^[[:xdigit:]]{64}$ && "$filename" == "$stem.tar.gz" ]]
  shasum -a 256 --check "$stem.sha256"
  [[ "$(tar -tzf "$stem.tar.gz" | LC_ALL=C sort)" == $'LICENSE\nasrv\nconsole/plugin.ts\nskills/asrv/SKILL.md' ]]
done
