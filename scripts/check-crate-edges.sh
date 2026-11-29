#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
metadata="$(cargo metadata --locked --format-version 1)"
python3 scripts/check-crate-edges.py <<< "$metadata"
