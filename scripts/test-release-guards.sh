#!/usr/bin/env bash
set -euo pipefail

root="$(cd "$(dirname "$0")/.." && pwd)"
python="${RELEASE_PYTHON:-python3}"
work="$(mktemp -d)"
trap 'python3 -c "import shutil, sys; shutil.rmtree(sys.argv[1])" "$work"' EXIT

expect_refusal() {
  local expected=$1 output
  shift
  if output=$("$@" 2>&1); then
    echo "Guard unexpectedly succeeded: $*" >&2
    exit 1
  fi
  if ! grep -Fq "$expected" <<< "$output"; then
    echo "Expected refusal mentioning $expected, got: $output" >&2
    exit 1
  fi
  printf 'Refusal verified: %s\n' "$output"
}

version=$("$python" "$root/scripts/check-release-version.py" "$root")
mkdir -p "$work/version" "$work/bin" "$work/commits"
cp "$root/Cargo.toml" "$root/README.md" "$root/compose.yaml" "$work/version"
printf 'x-asrv:\n  image: ${ASRV_IMAGE:-ghcr.io/staixbwlb/agent-server:wrong}\n' > "$work/version/compose.yaml"
expect_refusal "compose.yaml must default ASRV_IMAGE to ghcr.io/staixbwlb/agent-server:$version" \
  "$python" "$root/scripts/check-release-version.py" "$work/version"
cp "$root/compose.yaml" "$work/version/compose.yaml"
printf 'Status: `wrong`.\n' > "$work/version/README.md"
expect_refusal "README.md status must name workspace version $version" \
  "$python" "$root/scripts/check-release-version.py" "$work/version"

cat > "$work/bin/gh" <<'MOCK'
#!/usr/bin/env bash
set -euo pipefail
case "$*" in
  api*)
    case "$ARTIFACT_TEST" in
      exists) printf 'HTTP/2.0 200 OK\n'; exit 0 ;;
      api-error) printf 'HTTP/2.0 403 Forbidden\n'; exit 1 ;;
      *) printf 'HTTP/2.0 404 Not Found\n'; exit 1 ;;
    esac ;;
  'run list'*)
    case "$ARTIFACT_TEST" in
      no-ci) echo '[]' ;;
      wrong-ci) echo '[{"headSha":"old","conclusion":"success"}]' ;;
      success) printf '[{"headSha":"%s","conclusion":"success"}]\n' "$(git rev-parse HEAD)" ;;
      *) exit 1 ;;
    esac ;;
  *) exit 1 ;;
esac
MOCK
chmod +x "$work/bin/gh"
export PATH="$work/bin:$PATH"
cd "$work/commits"
git init -q
git -c user.name=Fixture -c user.email=fixture@example.test commit -q --allow-empty -m 'Fixture main'
git update-ref refs/remotes/origin/main HEAD
guard="$root/scripts/guard-release-publish.sh"
tag="v$version"
export ARTIFACT_TEST=exists
expect_refusal "Release $tag already exists" "$guard" fixture/repo "$tag"
export ARTIFACT_TEST=api-error
expect_refusal "Could not verify whether release $tag exists" "$guard" fixture/repo "$tag"
export ARTIFACT_TEST=no-ci
expect_refusal 'No successful main CI run' "$guard" fixture/repo "$tag"
export ARTIFACT_TEST=wrong-ci
expect_refusal 'No successful main CI run' "$guard" fixture/repo "$tag"
export ARTIFACT_TEST=success
"$guard" fixture/repo "$tag"
git -c user.name=Fixture -c user.email=fixture@example.test commit -q --allow-empty -m 'Fixture off main'
expect_refusal "Tag $tag does not point to a commit on origin/main" "$guard" fixture/repo "$tag"
