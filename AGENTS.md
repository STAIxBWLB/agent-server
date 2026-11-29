# agent-server

## Workflow and structure

- Plan of record: issue #1. Implement only an accepted phase spec (`S1`..`S5`) on a branch `<type>/<N>-<slug>` inside `.worktrees/` with a draft PR. Update the spec issue first when code must diverge.
- Workspace layout: Rust workspace (`edition = "2024"`, `rust-version = "1.93"`) under `crates/`:
  - CLI Output Standard v1: the shared Rust crate of `STAIxBWLB/cli-output` (issue 41 there), pinned by git tag. No renderer lives in this repository.
  - `crates/asrv-index`: embeddable SQLite WAL (`rusqlite` bundled + FTS5), Float32 vector namespaces, RRF hybrid search, and secret/deny screening (`0` HTTP/server dependencies; shared with local family tools).
  - `crates/asrv-storage`: `StorageBackend` trait + `SqliteStorageBackend` (and optional `PostgresStorageBackend` in `S5`).
  - `crates/asrv-providers`: `EmbeddingProvider`, `LlmProvider`, `DeciderAdapter` with `onPrem` hard fences.
  - `crates/asrv-server`: HTTP/UDS server, bearer + Access JWT auth, background job worker, lineage/insight engines, optional broker (`S5`).
  - `crates/asrv-cli`: `asrv` binary (`clap` command definitions are the single source checked against `README.md`; keep unimplemented phases out of both).
  - `console/plugin.ts` (`S5`): thin zero-dependency TypeScript bridge for `@staix/agent-console` API 1.
- Verification scripts live in `scripts/`, container assets in `compose.yaml` and `Dockerfile`.

## Verification

- Limit local build/test concurrency on developer workstations: `CARGO_BUILD_JOBS=2` and `-- --test-threads=2`, and never copy `target/` across `.worktrees/`.
- Before reporting completion, run `CARGO_BUILD_JOBS=2 scripts/check.sh` (`cargo fmt --all --check`, `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test --workspace -- --test-threads=2`, crate-edge boundary check and `README.md` command check); report the command output.
- When editing `Dockerfile` or `compose.yaml`, also validate `docker compose --env-file .env.example config -q`.
- Tests never touch external networks or real user homes: bind fake embedding/LLM servers on `127.0.0.1:0` and isolate `/data` and `$ASRV_HOME` in temporary directories.

## Architectural invariants

- Never mutate canonical client stores (`ahub` boards, `amem` segments, `vmem` Markdown vaults, `ares` registries). Every LLM post-processing output is either a content-hash-bound proposal (`expectedSha` / `entryId`) or a derived record carrying `origin: "model-derived"` and `producer: { provider, model, version, promptSha256 }`.
- Enforce the `onPrem` hard fence: `pii` or `private` inputs never build a request to a provider with `onPrem: false`. Reject moving model aliases (`latest`, `*-latest`), disable implicit off-prem gateway bridges, and record the upstream response's model identifier.
- Keep `crates/asrv-index` free of HTTP, server, or async-daemon crates so local services (`agent-suite`) can embed it directly. Keep ingest, search, queue, and lineage handlers against the `StorageBackend` trait (`crates/asrv-storage`), never raw `rusqlite` calls outside `asrv-index` and `asrv-storage::sqlite`, so the `PostgreSQL + pgvector` adapter stays drop-in.
- Do not write a CLI output renderer here. If the shared crate has no release when `S1` starts, vendor `tokens/v1.json` and `fixtures/v1/` from an exact `STAIxBWLB/cli-output` tag with SHA-256 verification as the temporary fallback (#1 decision 9).
- Do not write host configs or receipts here. Host registration belongs to `asuite sync`; `asrv setup` only prints (#1 decision 9).
- Keep this public repository free of internal hostnames, private IPs, tunnel/account IDs, person names, and credentials across code, fixtures, `compose.yaml`, commits, issues, and PRs.
- Conventional English commits referencing the issue; do not add `Co-authored-by` trailers unless explicitly requested.

## Things agents get wrong

- Never write `close`, `closes`, `closed`, `fix`, `fixes`, `fixed`, `resolve`, `resolves`, or `resolved` directly before `#N` or `owner/repo#N` in a PR title, body, or commit message unless merging that PR should close the issue, negations included (observed 2026-10-24 in `agent-mem` PR #36; recheck when changing closing-reference gates).
- Never ingest bare observation rows without `machineId`, `sessionId`, `projectId`, and content hash attribution, or share vectors across incompatible `(model, version, dimensions)` namespaces (observed 2026-10-28 during `claude-mem` sync retirement; recheck when changing ingest or vector schemas).
- Never assume an on-prem gateway keeps traffic local when modality bridges or provider fallbacks are left on by default (observed 2026-09-20 on gateway bridge routing; recheck when adding provider adapters).
