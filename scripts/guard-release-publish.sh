#!/usr/bin/env bash
set -euo pipefail

if [[ $# -ne 2 ]]; then
  echo "Usage: scripts/guard-release-publish.sh REPO TAG" >&2
  exit 2
fi
repo=$1
tag=$2
if [[ ! "$tag" =~ ^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$ ]]; then
  echo "Publishing requires a stable release tag vMAJOR.MINOR.PATCH." >&2
  exit 2
fi

# Treat only a definitive 404 as absence. A failed API request is not permission to overwrite.
if headers=$(gh api "repos/$repo/releases/tags/$tag" --include --silent 2>/dev/null); then
  echo "Release $tag already exists. Prepare a fresh version before publishing." >&2
  exit 1
fi
status=${headers%%$'\n'*}
if [[ ! "$status" =~ ^HTTP/[0-9.]+[[:space:]]404([[:space:]]|$) ]]; then
  echo "Could not verify whether release $tag exists. Check GitHub access and re-run." >&2
  exit 1
fi

sha=$(git rev-parse --verify 'HEAD^{commit}')
if ! git merge-base --is-ancestor "$sha" refs/remotes/origin/main; then
  echo "Tag $tag does not point to a commit on origin/main. Tag a verified main commit." >&2
  exit 1
fi

if ! runs=$(gh run list --repo "$repo" --workflow ci.yml --branch main --event push \
    --commit "$sha" --status success --limit 1 --json headSha,conclusion); then
  echo "Could not read main CI for $sha. Check workflow API access and re-run." >&2
  exit 1
fi
if ! jq -e --arg sha "$sha" 'any(.[]; .headSha == $sha and .conclusion == "success")' <<< "$runs" >/dev/null; then
  echo "No successful main CI run for $sha. Wait for CI to pass on the tagged commit." >&2
  exit 1
fi
