# agent-server

## Workflow and structure

- Plan of record: issue #1. Implement only an accepted phase spec (`S1`..`S5`) on a branch `<type>/<N>-<slug>` inside `.worktrees/` with a draft PR. Update the spec issue first when code must diverge.
- Source lives in `src/`, CLI bootstrap in `bin/`, verification scripts in `scripts/`, container assets in `compose.yaml` and `Dockerfile`, tests and synthetic fixtures in `test/`.
- Runtime stack: Bun >= 1.4.4, strict TypeScript (`noUncheckedIndexedAccess`), explicit `.ts` relative import extensions. `src/commands-table.ts` is the single CLI command table; keep unimplemented phases out of it and out of `README.md`.
- Runtime imports: relative files under `src/` or `bin/`, Node builtins, `bun:` (`bun:sqlite`), and exact-pinned `@staix/*` packages approved in the active phase spec (`scripts/check-boundary.ts`).

## Verification

- Before reporting completion, run `bun install --frozen-lockfile && bun run check` (typecheck, import boundary, README/docs check, unit/integration tests, and `npm pack --dry-run`); report the command output.
- When editing `Dockerfile` or `compose.yaml`, also validate `docker compose config -q` with synthetic env values.
- Tests never touch external networks or real user homes: bind fake embedding/LLM servers on `127.0.0.1:0` with `Bun.serve` and isolate `/data` and `$ASRV_HOME` in temporary directories.

## Architectural invariants

- Never mutate canonical client stores (`ahub` boards, `amem` segments, `vmem` Markdown vaults, `ares` registries). Every LLM post-processing output is either a content-hash-bound proposal (`expectedSha` / `entryId`) or a derived record carrying `origin: "model-derived"` and `producer: { model, version, promptSha256 }`.
- Enforce the `onPrem` hard fence: `pii` or `private` inputs never build a request to a provider with `onPrem: false`. Reject moving model aliases (`latest`, `*-latest`), disable implicit off-prem gateway bridges, and record the upstream response's model identifier.
- Keep ingest, search, queue, and lineage handlers against the `StorageBackend` interface (`src/storage/contract.ts`), never raw `bun:sqlite` calls outside `src/storage/sqlite/`, so the PostgreSQL + `pgvector` adapter stays drop-in.
- Keep this public repository free of internal hostnames, private IPs, tunnel/account IDs, person names, and credentials across code, fixtures, `compose.yaml`, commits, issues, and PRs.
- Conventional English commits referencing the issue; do not add `Co-authored-by` trailers unless explicitly requested.

## Things agents get wrong

- Never write `close`, `closes`, `closed`, `fix`, `fixes`, `fixed`, `resolve`, `resolves`, or `resolved` directly before `#N` or `owner/repo#N` in a PR title, body, or commit message unless merging that PR should close the issue, negations included (observed 2026-10-24 in `agent-mem` PR #36; recheck when changing closing-reference gates).
- Never ingest bare observation rows without `machineId`, `sessionId`, `projectId`, and content hash attribution, or share vectors across incompatible `(model, version, dimensions)` namespaces (observed 2026-10-28 during `claude-mem` sync retirement; recheck when changing ingest or vector schemas).
- Never assume an on-prem gateway keeps traffic local when modality bridges or provider fallbacks are left on by default (observed 2026-09-20 on gateway bridge routing; recheck when adding provider adapters).
