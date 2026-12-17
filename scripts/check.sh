#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
export CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-2}"
cargo fmt --all --check
scripts/check-crate-edges.sh
# A dev dependency can mask a different decimal parser in the shipped CLI.
json_features() {
    cargo tree --locked -p asrv-cli --edges "$1" -i serde_json --depth 0 --prefix none --format '{f}'
}
production=$(json_features normal,build)
tests=$(json_features normal,build,dev)
if [[ "$production" != "$tests" || ",$production," != *,float_roundtrip,* ]]; then
    printf 'serde_json requires float_roundtrip and identical features (production=%s, tests=%s). Check the workspace dependency.\n' "$production" "$tests" >&2
    exit 1
fi
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked --workspace -- --test-threads=2
