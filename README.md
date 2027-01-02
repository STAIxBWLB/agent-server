# agent-server (`asrv`)

Optional container-first central archive, hybrid vector recall, asynchronous enrichment, and cross-project insight server for the agent tool family (`ahub`, `amem`, `vmem`, `acon`, `ares`, `adec`, `arev`), built as a Rust workspace whose core indexing crate (`crates/asrv-index`) can support local shared indexing.

Status: `0.7.9` ships screened amem and vmem ingest, agent-review, agent-decide, agent-research and agent-hub collectors, capture session distillation, hybrid search with CJK lexical matching, lineage, an owner-only activity digest, optional skill candidate drafts, reviewed amem and vmem export, agent-decide route outcome export, server-side amem hygiene proposals, MCP and Agent Console integration, a separable background worker with dead-letter and usage APIs, controls for indexed data, credentials and backups, one owning machine per vault and per study, an optional agent-hub encrypted room relay, and an optional PostgreSQL backend with verified migration from SQLite. The plan of record and delivery phases live in issue #1.

## Install and release

Choose one CLI installation method. Server deployment and endpoint configuration are separate.

### Standalone install

Download the `.tar.gz` and matching `.sha256` from the [latest release](https://github.com/STAIxBWLB/agent-server/releases/latest) into an empty directory. Pick the same tag and target for both files. Use `aarch64` for Arm64 or `x86_64` for Intel/AMD, followed by `-apple-darwin` on macOS or `-unknown-linux-gnu` on Linux.

Run this in that directory with `shasum` available. It stops on a checksum failure and leaves an existing executable or symlink in place. To upgrade a standalone copy, move the old executable to a backup outside `PATH` and rerun this block with the new archive. If the command is a Suite launcher, use `asuite update asrv` instead.

```sh
sh <<'SH'
  set -eu
  set -- asrv-v*.tar.gz
  if [ "$#" -ne 1 ] || [ ! -f "$1" ]; then
    echo "Download exactly one asrv-v*.tar.gz archive and its .sha256 file into this directory" >&2
    exit 1
  fi
  stem=${1%.tar.gz}
  shasum -a 256 -c "$stem.sha256" || exit 1
  tar -xzf "$1" asrv
  mkdir -p "$HOME/.local/bin"
  dest="$HOME/.local/bin/asrv"
  if [ -e "$dest" ] || [ -L "$dest" ]; then
    echo "Check the existing $dest before installing" >&2
    exit 1
  fi
  install -m 755 asrv "$dest"
  export PATH="$HOME/.local/bin:$PATH"
  asrv --help
SH
```

Add `$HOME/.local/bin` to `PATH` in your shell profile. In the current shell, run `export PATH="$HOME/.local/bin:$PATH"`.

### Install with asuite

With [Agent Suite](https://github.com/STAIxBWLB/agent-suite#install) on macOS or Linux, preview the selection, then install and check which executable your shell finds.

```sh
export PATH="$HOME/.local/bin:$PATH"
asuite install asrv --dry-run
asuite install asrv
command -v asrv
asrv version
```

Keep `$HOME/.local/bin` on `PATH`. Compare `asrv version` with the active version in `asuite list`. Suite preserves an existing standalone executable even if it has the same path as the intended launcher. If the installer reports that it kept your file, back up that standalone file outside PATH and rerun `asuite install asrv` with the destination free. Verify the version again. Use `asuite update asrv` for the managed copy.

### Release contents

Releases contain `asrv-vVERSION-TARGET.tar.gz` and the matching `asrv-vVERSION-TARGET.sha256` for Linux and macOS on Arm64 and x86-64. The archives contain `asrv` and `LICENSE` at their root. The packaging workflow also includes the MCP skill at `skills/asrv/SKILL.md` and the Agent Console plugin at `console/plugin.ts`. Linux archives use the Debian Bookworm glibc baseline. Compose uses the matching multi-architecture version of `ghcr.io/staixbwlb/agent-server`.

For a release, update the workspace version, Compose default image tag, README status and [CHANGELOG.md](CHANGELOG.md) together. The Release workflow's manual dispatch rehearses packaging and OCI assembly without publishing. A matching stable version tag pushed to the canonical repository publishes the checked assets.

## Scope and boundaries

- **Local-first and fail-open**: every family tool continues to run standalone when `asrv` is unconfigured or unreachable. `asrv` never sits on the synchronous `amem hook` capture path; clients push screened bundles asynchronously.
- **Reusable Rust index core**: `crates/asrv-index` encapsulates bundled SQLite WAL + FTS5 + namespaced Float32 vector search + RRF fusion + deterministic secret/deny screening with zero HTTP/server dependencies so `agent-suite` and local family services can embed the exact same index engine over local files/UDS. Local adoption is deferred until after `S2` ships and a local indexing bottleneck is measured.
- **Proposal-only writeback**: canonical task boards (`ahub`), memory segments (`amem`), vault Markdown files (`vmem`), and research records (`ares`) remain single-writer on the client. `asrv` serves derived indexes (hybrid BM25 + Float32 vector search, cross-store lineage, operational metrics) and emits content-hash-bound proposals (`vmem` proposals and enrichment intakes, `amem` review candidates) with explicit `model-derived` provenance.
- **Single-owner multi-machine baseline**: one owner can use separately revocable bearer keys with optional machine binding and Cloudflare Access JWT verification. Multi-tenant RBAC is out of scope for v0.x.
- **On-prem default + optional BYOK**: model and embedding providers use OpenAI-compatible HTTP endpoints (self-hosted `vLLM`, `SGLang`, `TEI`, `Ollama`, or an on-prem gateway by default; external APIs optional). Records flagged `pii` or `private` are hard-fenced to `onPrem: true` providers before request construction.
- **Single-container Compose start**: ships as one minimal non-root OCI image (`asrv` Rust binary + bundled SQLite WAL + embedded vector index + persistent SQLite job queue) with a single `/data` volume and a generic `compose.yaml`, isolated behind a `StorageBackend` trait for a `PostgreSQL + pgvector` adapter (`S5`).

## Embedding rebuilds

Configure named OpenAI-compatible embedding providers in the data directory's `config.json`. Each `embeddingProviders` entry specifies a base `endpoint`, pinned `model` and `version`, `dimensions`, and explicit `onPrem`. Set `dimensions` to the vector size the configured endpoint actually returns. Set `keyFile` when the endpoint requires a bearer credential. Relative paths resolve from the server data directory. Choose a new `version` if the upstream model identifier changes. A gateway marked on-prem must keep all embedding requests on-prem, including its routing and fallback policy. `ASRV_EMBEDDING_PROVIDERS` can override the provider map with a JSON object.

With the server worker running, use `asrv index rebuild --provider NAME` to queue a staging rebuild for a namespace other than the active one. Check progress with `asrv index status`. Run `asrv index switch --namespace ID --confirm` once the worker has processed all current revisions and stored at least one current vector. Rebuild and switch reports include written, failed and skipped counts and the observed upstream model. Individual inputs the provider rejects are recorded as failed and omitted from vector coverage. Queue another rebuild after correcting a provider issue to retry those failed inputs. The worker records off-prem skips for private and PII content without reading credentials for those items.

PostgreSQL indexes the first 64 KiB of each item at a UTF-8 character boundary for both Latin and CJK lexical search. SQLite searches the full body, so a match occurring only beyond that prefix can appear on SQLite alone. PostgreSQL retains the full body for embedding and rescreening.

## Vault ingest and search

Authenticated clients can send up to 500 notes and 4 MiB per request to `POST /v1/ingest/amem`. Each request groups notes under one `machineId`, `projectId`, and `sessionId`. Each object in `items` carries `entryId`, `contentSha256`, `privacyTier` (`standard`, `private`, or `pii`), and the original authored note as `entry`. The note follows [agent-mem v0.46.0](https://github.com/STAIxBWLB/agent-mem/blob/v0.46.0/docs/contracts.md#note-session-attribution-722). Its `machine`, `project`, and 16-character lowercase hexadecimal `session` must match the request envelope. Hash the compact, key-sorted authored payload excluding `id` as SHA-256. The full hex digest is `contentSha256`, and its first 32 characters must match both `entryId` and the authored `id`. The server screens the note again, indexes the title and text, and queues eligible entries for embedding. Identical entries can be re-sent safely. Resubmitting an entry with a stricter privacy tier replaces its stored tier, invalidates its vectors, and queues it for embedding under the stricter tier. A request to loosen the tier receives HTTP 409.

Use `asrv push --amem-home DIR --amem-project KEY --token-file FILE` to push curated notes from a project. Install agent-mem v0.49.0 or later and put `amem` on PATH. The client checks the version and runs `amem project export KEY --format jsonl --read-only` with `AMEM_HOME=DIR`, using the [v0.49.0 export contract](https://github.com/STAIxBWLB/agent-mem/blob/v0.49.0/docs/cli.md). An incomplete export or a missing completion trailer prevents upload. The client preserves each note's authored machine, project and session, skips sessionless notes, and reports `skippedSessionless` and `withheldAmem`. It screens the notes locally and uploads them as private. An identical retry is safe and deduplicated by the server. `--dry-run` checks the export and local screening without contacting asrv. `--fail-open` defers delivery when asrv is unreachable.

To distill a finished session, run `asrv push --amem-home DIR --amem-project KEY --capture-session HASH` from the project checkout. The command uses the read-only finished-session export from agent-mem v0.52.0 or v0.53.0. The person's `captureExportProjects` setting governs access. Each upload contains one complete, screened session capped at 1,000 rows and 4 MiB. Configure `activeDistillSession` to select the LLM provider. The CLI keeps sessions containing PII local and refuses the whole upload. Private sessions and any PII submitted through the authenticated ingest API stay behind the on-prem provider fence. The worker stores up to five source-bound proposals. For sessions larger than the model input budget, it samples across the session and keeps the strictest source tier. Export proposals for review with the amem proposals command below using agent-mem v0.53.0.

Use `asrv push --arev --arev-project ID --machine-id MACHINE --token-file FILE` to push review records from [agent-review v0.20.1](https://github.com/STAIxBWLB/agent-review/tree/v0.20.1). Put `arev` on PATH. The client accepts only version 0.20.1 and reads the ledger through `arev export --to jsonl --project ID --cursor C`, never from the ledger files. It never passes `--with-text`, so finding text and resolve rationales stay local, and the server refuses rows that carry them. Rows are sent to `POST /v1/ingest/arev` with the machine and project stamped by the client. The server keeps each record by project, packet, head commit and record ID, and each resolve by project, finding, head and time, with a content hash. It also stores attested lineage edges from `review:<packetId>` to `commit:<headSha>` and, when the record names one, to `<projectId>#<pr>`, all in the `project:ID` scope. The upstream cursor is stored per machine and project, read from `GET /v1/ingest/arev/cursor`, and advances only after a complete trailer. A trailer with `incomplete`, skipped rows or `unread` ledgers is a gap: the client still sends the rows, keeps the old cursor so the next push reads that range again, reports `arevGap`, and exits 0.

Use `asrv push --adec --adec-project ID --machine-id MACHINE --token-file FILE` to push agent-decide shadow rows from [agent-decide v0.3.1](https://github.com/STAIxBWLB/agent-decide/tree/v0.3.1). Put `adec` on PATH. The client accepts only version 0.3.1, as reported by `adec manifest --json`, and reads the log only through `adec shadow export --format jsonl --cursor C`, never from the monthly shadow files. Rows go to `POST /v1/ingest/adec` with the machine and project stamped by the client. Each row kind is typed and unknown keys are refused, so prompts, state and other text never reach the server. The server keeps one row per machine and shadow ID with its content-free decision or route fields (question or policy ID, choice or alias, effort, margin, abstain, fallbackApplied) and the latest outcome label. `pii` is kept exactly as exported, and `null` stays unknown, never public. The cursor is stored per machine and project, read from `GET /v1/ingest/adec/cursor`, and moves to the trailer's `nextCursor` after every row was accepted. agent-decide moves `nextCursor` past invalid rows and committed torn lines, which are permanent, and never past a trailing unterminated line, so the client still advances when `tornLines` or `invalidRows` is non-zero and reports them as `adecGap`. One adec home holds one shadow log, so push each home with exactly one `--adec-project`. Rows go to the `adec_shadow_rows` table. The legacy `adec_shadows` table, which `asrv storage migrate` does not copy, is untouched.

Use `asrv push --ares DIR --machine-id MACHINE --token-file FILE` to push one study from [agent-research v0.10.0](https://github.com/STAIxBWLB/agent-research/tree/v0.10.0). Put `ares` on PATH. The client accepts only version 0.10.0, as reported by `ares manifest --json`, and reads the study only through `ares study stream DIR --format jsonl --read-only --cursor C`. It strips the free-text study `question` before upload, and the server refuses any other unknown key, so claim text never leaves the machine (claims travel as `claimSha256`). A complete stream is one snapshot sent to `POST /v1/ingest/ares` (at most 500 rows). The server replaces every stored row of that study, keeps each row's `private` marker, and rewrites the lineage edges from `claim:STUDY:CLAIM` to the `card:`, `attempt:`, `ev:` and `ref:` nodes it names, all in the `study` scope, deleting edges of removed claims. The cursor is stored per machine and `ares-dir:` plus the SHA-256 of the canonical study path, read from `GET /v1/ingest/ares/cursor`, and moves only with a complete snapshot. An `unchanged` trailer sends nothing. After editing study stream settings (including `[stream] private`), add `--ares-refresh` to the push command. This requests a full snapshot even when the ledger cursor is unchanged. Each study belongs to the first collector (machine ID and source) to push it, and each collector source is bound to one study. An owner can transfer the study with `asrv study takeover --study UUID --machine NEW` using the owner bearer token. The server records both machine IDs and the transfer time, clears the old source and cursor, and reserves the study for the new machine. Its next push uploads a full snapshot and binds its source. The cursor endpoint returns a snapshot revision, which advances on every accepted upload, including refreshes. Uploads must match both the previous cursor and revision. If they conflict, rerun the push to read current state. An incomplete stream or a missing trailer also sends nothing, keeps the cursor and is reported as `aresGap`, so a partial read never deletes rows. Rows go to the `ares_links` table.

Use `asrv push --ahub DIR --machine-id MACHINE --token-file FILE` to push the hub event log of the project at DIR from [agent-hub v0.58.0](https://github.com/STAIxBWLB/agent-hub/tree/v0.58.0) or later. Asrv releases containing this collector support the five optional task and usage fields introduced in agent-hub v0.62.0: `event`, `state`, `class`, `provider` and `servedModel`; asrv v0.5.1 and earlier reject them. Upgrade the asrv server to a release with this support first, then the asrv CLI collector, then agent-hub. Move the hub to v0.62.0 after both asrv components support these fields. Asrv 0.7.0 and later also accept the optional `route` fields `adecId` (the ADEc row id, 32 lowercase hex characters) and `adecApplied` (a boolean, sent only with `adecId`) from the first agent-hub release after v0.63.0; asrv 0.6.0 and earlier reject every page that holds them. Upgrade in the same order: the asrv server, then the asrv CLI collector, then agent-hub. An explicit `null` for either route key means the key is omitted: the row is stored and hashed as if the key were absent, and `adecApplied` without a non-null `adecId` is refused. Put `ahub` on PATH and run the push as the person, outside agent sessions: the export is person-only. The client checks `ahub --version` and reads the log only through `ahub export --format jsonl --read-only --cursor C`, run in DIR, so the hub board, database and raw event files are never opened or written. agent-hub derives the project ID (a SHA-256 of the canonical origin URL, or `local:` plus the hub ID). Each row is typed and unknown keys are refused, so only the event kind, time, task and turn IDs, token counters, the five listed fields, the two ADEc route fields, the read receipts described below and the `pii` and `private` flags reach `POST /v1/ingest/ahub`. The export has no session field, so the event-log `epoch` (32 lowercase hex characters, never empty) serves as the `sessionId` attribution: one epoch is one uninterrupted event stream of the project. The server keys rows by project, event-log epoch and byte offset, stamps the machine ID and a SHA-256 of the canonical row, and permits a replay to add the v0.62.0 fields, the ADEc route fields, `specsCovering` or `specsFreshness` when every other field is unchanged. It keeps the fuller stored row for replays from an older hub; other same-key changes return `entry_conflict`. One exception: a receipt whose ratio asrv 0.7.4 or earlier rounded counts as already stored and stays as it is, so a replay does not add `specsCovering` or `specsFreshness` to it. The cursor is stored per machine and project, read from `GET /v1/ingest/ahub/cursor`, and moves with a complete page. A rotated, replaced or unparsed range is gone upstream, so its rows are sent, the cursor moves past it and the gap is reported as `ahubGap` with `kept: false`. A log without an epoch yet, an unreadable file or an unstable read sends nothing, keeps the cursor and is reported with `kept: true`. Rows go to the `ahub_events` table.

Upgrade the server before the collector. The collector sends permanent gaps in the optional `losses` array on the same request as the retained events and cursor. The server stores each range in `ahub_losses` for the bundle's project and machine. Each range gives the log `epoch`, the first lost byte `from` and the exclusive end `to`. A replacement covers the old stream from its last cursor to the maximum stored offset. For unparsed lines the hub reports one range spanning the first through the last unreadable line. Retrying a page does not duplicate a range. Older collectors can omit `losses`.

When screening drops a task row, the collector or server records only its position as a loss from `offset` to `offset + 1`. The range marks the first byte of the missing row. It contains no task ID or row content. If the epoch itself fails screening or the range cannot be stored, the page is refused and the cursor stays in place.

[Agent-hub v0.65.0](https://github.com/STAIxBWLB/agent-hub/blob/v0.65.0/docs/events.md) adds `skill_read` and `spec_read` receipts to `agent-hub.events-export/v1`. Asrv 0.7.2 and later accept them; asrv 0.7.1 and earlier reject every page containing these fields. Upgrade the asrv server first, then the asrv CLI collector, then agent-hub. If the hub already exports receipts, upgrade both asrv components and retry the push from the stored cursor.

Agent-hub v0.66.0 adds `specsCovering`, the hashed IDs of the covering specs, to public `spec_read` rows. Asrv 0.7.6 and later accept it; asrv 0.7.5 and earlier reject every page containing it and keep the cursor. Upgrade the server, then the CLI, then agent-hub. If the hub is already on v0.66.0 or later, upgrade both asrv components and rerun the push; it resumes from the stored cursor.

The first agent-hub release that records spec freshness adds `specsFreshness` to public `spec_read` rows: one `{id, state}` object for each covering spec whose freshness was measured when the task was first given it. `state` is `fresh`, `stale`, `unverified`, `nonancestor` or `unknown`. A covering spec without an entry was not measured, which does not mean it was fresh. Asrv 0.7.8 and later accept the field; asrv 0.7.7 and earlier reject every page containing it and keep the cursor. Upgrade the server, then the CLI, then agent-hub. If the hub already exports the field, upgrade both asrv components and rerun the push; it resumes from the stored cursor. Asrv stores the entries in the order sent. The [spec report](#spec-and-skill-insights) counts them.

Public receipts retain counts, read ratios, hashed IDs and content digests. A spec notice can have no turn and zero reads. A read outside the covering set is valid and does not increase the ratio. Rows with `specsCovering` are checked against the exact set and must carry the exact ratio; older rows carry only its count. `specsFreshness` needs `specsCovering` on the same row and names only its IDs, each once. Skill counts of `unobserved` mean there was no usable signal. An observed empty inventory has two zero counts. Both cases have a null ratio. Private and PII receipts retain counts and a null ratio and omit IDs, digests, freshness and the turn. Each cumulative snapshot keeps its own epoch and offset.

The collector requests up to 128 rows per page to fit large skill inventories within the 4 MiB upload limit. A malformed or screened-out receipt stops the page before its cursor advances. Earlier accepted pages stay committed.

Asrv 0.7.7 and later can also store execution evidence: one content-free row per attempt at a task, with its outcome. Collection is off by default. Set `"ahubExecution": "asrv.ahub-execution/v1"` in the server's `config.json` to turn it on; no restart is needed. No agent-hub release emits these rows yet, the `asrv` CLI does not collect them and no report reads them, so the setting is only useful for developing a producer.

- `POST /v1/ingest/ahub/execution` takes `schema`, `machineId`, `projectId`, up to 500 `rows` and an optional `cursor` with `expected` and `next`. `projectId` and the cursor may only hold letters, digits and `. _ : = -`, which rules out paths; the ids that agent-hub exports fit. `GET /v1/ingest/ahub/execution/cursor?machineId=MACHINE&projectId=PROJECT` returns the stored cursor and the `schema` the server accepts.
- Every row carries exactly these fields: `epoch` and `offset` as in the event export; `task`, `goal`, `owner`, `attempt`, `head`, `verifier` and `environment` as integers from 1 to 2147483648; `mode` (`single`, `slice`, `race` or `mixed`); `state` (`pass`, `fail`, `lost` or `deferred`); `ms` and `tokens` as integers in the same range, or `null` when not measured; and `privacy`, which must be `public`.
- A project holds one row per epoch and offset, and one row per combination of task, goal, owner, attempt and verifier. An identical replay counts as `deduped`. Anything else that reuses either identity returns `entry_conflict`.
- A request is stored as a whole, cursor included, or not at all. A bad row returns `invalid_execution_bundle` without repeating the value. While collection is off, both routes return `execution_evidence_disabled`.

Rows go to the `ahub_executions` table. The event route and its rows are unaffected.

Use `asrv push --machine-id MACHINE --vmem-vault VAULT:DIR --token-file FILE` to screen the physical Markdown files in `DIR/notes` and send changed snapshots. `--dry-run` previews screening without network access. `--fail-open` reports a deferred push when the server cannot be reached. Run pushes explicitly or from a background scheduler. The command reads the vault and sends notes as private by default. Use `--policy-file` for local deny and PII literals. The ingest body carries the original Markdown bytes as a UTF-8 string, and its digest must match `contentSha256`. A push that sends an older revision or reuses the current revision with a different bundle receives HTTP 409 and can be retried. The server independently applies its default rules and the `denyPaths` and `piiPatterns` arrays in its data directory's `config.json`.

Use `asrv setup --json` to print a stdio MCP entry, or register it with `asuite sync --tools asrv`. Configure `ASRV_ENDPOINT` and `ASRV_TOKEN_FILE` in the host environment. `asrv mcp` speaks newline-delimited MCP 2025-06-18. Remote MCP clients can send JSON-RPC POST requests to authenticated `/v1/mcp`; the endpoint uses stateless JSON responses. The tools read status, search, lineage and proposals, and can acknowledge a proposal as pulled or rejected. `asrv manifest --json` lists the available tools and their read-only flags.

`asrv lineage 'vault:example:note'` uses the authenticated `GET /v1/lineage?ref=...` route. The graph follows attested edges in either direction, up to four hops and 200 nodes. JSON edges are pairs of zero-based indexes into the node list. It reports `truncated` when a traversal limit cuts off the graph and `boundary` when an edge leaves the allowed scopes.

The start node's scope is always allowed. To include related scopes, set `"insightGroups": [["project:example/repo", "vault:example", "study:example"]]` in the server's `config.json`. Only groups containing the start scope contribute to the traversal. Owner bearer keys can add scopes for one lookup with repeated `--scope` flags (the route accepts a `scopes` parameter containing a JSON array). Note nodes are indexed during ingest. Proposal nodes use `proposal:<id>` and link to their hash-bound sources.

`asrv search QUERY --vault VAULT --mode hybrid` uses the active namespace when its configured embedding provider is available. Queries default to private. Use `--standard` to permit screened queries to use an off-prem provider. If the query cannot be embedded, the server returns lexical hits with `degraded: "embedding_unavailable"`.

`asrv vmem-sync VAULT --namespace ID --since CURSOR` prints a JSON page with `nextCursor` and each stem, expected note SHA-256 and base64-encoded little-endian Float32 vector. Decode the vector and verify the note SHA before passing it to vmem enrichment intake. The command leaves the vault files untouched.

Set `activeAmemHygiene` to a pinned provider from `llmProviders` in the server's `config.json` to enable amem hygiene. It compares up to eight nearest amem neighbors per entry in the active embedding namespace and the same project, at cosine similarity 0.90 or higher. The stricter source privacy tier governs dispatch. Results are reviewable consolidate, supersedes or contradicts proposals, with both source hashes and authored times. A contradicts proposal preserves both entries. Re-push older entries to backfill their authored times. The worker counts neighbor checks skipped for missing times. Input, configuration, credential and response-model mismatch failures dead-letter on the first attempt. An invalid model response retries with backoff within the job's attempts and then dead-letters as `retry_exhausted`. Transient and credential dead letters can retry the same pair after a five-minute cooldown; the others stay dead-lettered for that revision. Check `amemHygiene` in `GET /v1/status` for scan health. List candidates with `asrv proposals list --target amem --scope PROJECT`. Export candidates with the amem export command below.

### LLM provider configuration

The Rust provider API reads `llmProviders` from the data directory's `config.json`. Each named provider sets an OpenAI-compatible `endpoint` (base URL ending in `/v1`), a pinned `model` and `version`, `onPrem`, and a nonempty `acceptedResponseModels` allowlist. Set `allowGatewayFallback` explicitly to `false` for on-premises providers. Optional `timeoutSeconds` (default 30, 1 to 600) and `maxTokens` (default 2048, 1 to 32768) tune slow models; the job lease follows the timeouts of the provider pair plus a 15 s margin and is never below 75 s. Setting `maxTokens` changes the enrichment recipe, so revisions truncated at a lower limit are queued again. Retryable enrichment and hygiene failures stop after 30 total attempts per revision and recipe and then stay dead-lettered; `GET /v1/status` counts them as `jobs.retryExhausted`, and `jobs.deadLetterReasons` counts every dead letter by reason. An optional `keyFile` is resolved relative to the data directory, and off-premises HTTP is limited to loopback. `ASRV_LLM_PROVIDERS` can replace the JSON map.

Restricted inputs abstain at an off-premises provider before prompt assembly. Structured generation validates cited source IDs and only returns output from an allowed response model. The usage ledger records job, provider, accepted model (or requested model if the response could not be attributed), token counts when available, latency, and status. Pair triage uses adec-compatible single-token logits with a configurable minimum margin.

Set the optional top-level `batchProvider` to a named provider with `onPrem: false` and a positive integer `monthlyTokenCap`. The active enrichment, hygiene, distillation and skill miner providers must then be on-premises. Configure the batch gateway route to use local capacity and API credits. A call tries its primary provider first. A transport or HTTP 5xx failure permits a batch attempt only when every input is standard tier and the current UTC month's recorded prompt and completion tokens are below the cap. The stop is checked before dispatch, so the final allowed request can bring the total above the cap. Every attempt is recorded separately and proposals identify the provider that served them. `GET /v1/status` reports `batch.state` (`active` or `stopped` when configured), `usedTokens` and `cap`. Legacy ledger rows have no recorded month.

Skill candidate drafting is disabled by default. Set `activeSkillMiner` to a provider in `llmProviders` to enable it. The worker mines only supported clusters inside configured `insightGroups`, uses the strictest source privacy tier for provider eligibility, and keeps one draft per group, cluster seed and prompt/model recipe. Private or PII clusters require an on-prem provider. Review candidates through owner-authenticated `GET /v1/insights/skill-candidates` and record a decision with `POST /v1/insights/skill-candidates/{id}` and `{"status":"accepted"}` or `{"status":"rejected"}`. The list reports `stale: true` when a cited source is missing or its hash changed. A decision only updates the candidate status; it does not edit a `SKILL.md`, an `AGENTS.md`, or a proposal.

Use `asrv digest [--window 7d]` with an owner bearer key to summarize each configured project insight group. The window accepts hours, days or weeks up to 365 days. Default output uses the shared CLI report format; add `--json` for the structured response. Throughput counts task transitions into `approved` or `cancelled`; task history without an event or state is unknown. Missing v0.62.0 metadata stays `null` or `unknown`, never zero. The digest lists supported T4a failure clusters, pending amem consolidation proposals and stalled tasks whose latest state is `in_progress` and whose last task event predates the window. Task IDs are scoped by project and collector machine; the export does not link the same task across machines, so each machine's tasks are reported independently with its machine ID. Unparseable task and usage timestamps are counted as unknown and are not assigned to the requested window. Agent-hub exports token counts but no billed currency, so `spendUsd` is unknown. Consolidation proposal records do not persist a margin, so their margin is also reported as unknown.

### Spec and skill insights

`GET /v1/insights/specs?projectId=PROJECT` reports, for one project and an owner token, how often its tasks read the specs and skills they were given and what followed when they did not. It reads stored hub rows only and makes no model calls. The collector needs agent-hub v0.66.0 or later, which exports the covering spec IDs. IDs are SHA-256 hashes, so names are not available.

`specs` and `skills` are measured separately. For each ID, `readRate` is the share of exposed tasks that read it. `unreadFailureRate` covers the tasks that reached a result before reading it, and gives the share whose result was a rework. The result is the first rework after the exposure: a change request, a reopening, a failed check or a repeated review round. It is the approval only when no rework followed, so a task that is approved, reopened and approved again counts as a rework. A task has no result, and is left out of this rate, until it is approved, and again while it is reopened. A rate with nothing to divide by is `null`. This is an association, not proof that reading would have prevented the rework.

Each `specs` item also says how many of its `exposedCount` tasks were given an outdated spec. `staleSpecRefs` counts the tasks whose state for that ID was `stale`: by agent-hub's own definition, the spec was behind its source when the task was first given it. `unmeasuredSpecRefs` counts the tasks whose state was `unverified`, `nonancestor` or `unknown`, or was never recorded. The rest were `fresh`. So a `staleSpecRefs` of 0 means "none were stale" only when `unmeasuredSpecRefs` is 0 too. States come from `specsFreshness` in any of the task's `spec_read` rows, and the one with the lowest offset counts. No agent-hub release records that field yet, and the rows of older releases stay unmeasured. See [hub log collection](#vault-ingest-and-search) for the upgrade order. `skills` items have neither count.

A task is counted in `excludedTaskCount` instead when its history or receipts cannot be measured: no collected `proposed` or `backlogged` event, a recorded loss that ends after its start, private or PII rows, an unobserved skill inventory, or receipts without covering IDs. `withoutReceiptTaskCount` counts complete tasks that have no receipt of that kind. Review ledger findings have no task ID, so they are not joined (`reviewFindingsStatus: "not_joined"`).

A long report continues with a cursor, as described under [Continuing a report](#continuing-a-report). Rows that arrive before the last request can already be counted. A loss recorded in the meantime excludes its tasks.

### Routing insights

`GET /v1/insights/routing?projectId=PROJECT` reports, for one project and an owner token, what became of each routing choice. It counts the outcomes that `asrv export adec-dataset` writes (next section), grouped by policy, alias and effort. `unlabelledRoutes` counts the route IDs in collected hub route events that the export leaves out; a decision that no hub route event names is not counted. It makes no model calls.

Tokens come from the `usage` rows of the turn each route selected. A turn without such a row, or one that several routes share, has unknown tokens. `sum` is `null` while any route in the group is unknown, `knownSum` adds up the others, and `unknownRoutes` says how many are missing. Token counts are as the hub recorded them, and providers differ in whether input tokens include cached ones. Spend is not recorded, so `spendUsd` is `null`.

Outcomes come from one snapshot. Routes and usage that arrive before the last request can already appear in the other figures. If the snapshot expires before all outcomes are read, the server returns HTTP 409 (`dataset_changed`): start again without a cursor.

### Continuing a report

The spec and routing reports read stored rows for a few seconds per request at most, then hand over. A report that is ready comes back whole with HTTP 200. Otherwise the server returns HTTP 202 with only `projectId` and `nextCursor`: repeat the request with `&cursor=NEXT_CURSOR` until it returns 200. The server closes the connection after a 202, so the next request opens a new one. A cursor works once, expires after five minutes and belongs to one kind of report; an export cursor is not one. The server keeps eight unfinished reports of each kind and drops the oldest. For an unknown cursor (HTTP 400, `invalid_insights_cursor`), start again without one. HEAD requests are refused with HTTP 405.

### Route outcomes for agent-decide

Use an owner token and the project ID shared by the hub and decision collectors. The command writes one JSON object per line to stdout. When the export succeeds, an empty file means no route both had enough evidence and passed the server's screening policy. A failed export, such as an older server or a rejected token, exits nonzero and can leave the file empty, so run the evaluation only after a successful export.

```sh
asrv export adec-dataset --project example/demo --token-file FILE > routes.jsonl \
  && adec eval --policy coding --set routes.jsonl --json
```

The collector needs [agent-hub v0.64.0](https://github.com/STAIxBWLB/agent-hub/blob/v0.64.0/docs/events.md) or later for route attribution. The server reads one project at a time through `GET /v1/export/adec-dataset?projectId=PROJECT`. It matches an explicitly applied route (`adecApplied: true`) by `adecId` to a route shadow on the same machine and project. Missing IDs and omitted flags remain unknown. Unapplied proposals, decision rows such as `ahub.task-model`, ambiguous IDs, private or sensitive evidence and shadows with unknown privacy are excluded. The export makes no model calls and writes nothing to client stores.

Task IDs are scoped to the same project, machine and log epoch. Log offsets establish event order. Timestamps and PR numbers never serve as join keys. Explicit `failed` and `retried` shadow labels describe the route itself. Cancellation alone supplies neither label. For completion, the hub must record an approval after the route. A change request, reopening, failed check or second review round yields `completed_after_rework`. Other approvals yield `completed_first_pass`. A bare `completed` shadow label cannot establish review history. Incomplete task history and approvals superseded by a reopening cannot establish completion.

Labels assume gap-free collection unless the collector or server records a loss. Every route needs a collected `proposed` or `backlogged` event for its task before the route. The export omits all routes for that task if any loss in the same project, machine and epoch ends after the task's start. This includes explicit outcomes and losses after approval. Even a later approved state cannot rule out a missed review cycle.

A task starting at or beyond the exclusive end of the last loss remains eligible. Sparse byte offsets alone do not establish a gap. Upgrading does not reconstruct losses missed by older collectors.

The CLI emits `agent-decide.route-outcome-set/v1` in ID order, with only the schema, shadow ID, policy ID, alias, optional effort, margin, outcome label and privacy flag. Use the policy ID from your routes in the evaluation command.

The CLI follows pages automatically, including empty pages while the server checks a long task history. It validates the full export before writing to stdout and uses temporary storage for large results. Back up the database and upgrade the server first (SQLite schema 30 or later, PostgreSQL schema 22 or later), then the CLI. Older clients can only read exports that fit in one response.

HTTP clients can add `limit=1` through `limit=256` to request a page with `rows` and `nextCursor`. The limit counts route events in decision ID, epoch and byte offset order. The server also bounds task history reads, so a short or empty page can have a continuation. Pass each non-null `nextCursor` as `cursor` with the same project on the same server instance. Stop at `nextCursor: null`. Each cursor works once and expires after five minutes. The server keeps up to 128 pending cursors across projects. At capacity, it expires the oldest cursor to make room for the next one. Restart from the beginning if the cursor expires or the screening policy changes. The server closes the connection after a page with a `nextCursor` and refuses HEAD requests with HTTP 405. Without either parameter the server returns the original JSON array for a complete single page and the paged response otherwise.

Collection can continue during an export. The first page pins the project's committed revision. Every page uses the routes, task history, loss ranges, proposal fields and outcomes visible at that revision. Start a new export to see later evidence, including fields added to earlier events.

The server keeps up to 128 previous outcome labels per route shadow. If an export predates the oldest revision the project can reproduce, the server returns HTTP 409 (`dataset_changed`). Discard earlier pages and restart from the first page to get a new snapshot. The CLI leaves stdout empty on this error.

### Model-derived proposals

Use `asrv proposals list --target vmem --scope VAULT --token-file FILE` to list pending proposals. For amem, set `--target amem` and pass the project ID as `--scope`. Add `--json` for the complete proposal records. Each page defaults to 20 items and can contain up to 50. Pass the returned `nextAfterId` as `--after-id` for the next page.

Authenticated operators can list dead letters at `GET /v1/jobs?state=dead_letter` (optional `limit`, up to 200) and requeue one at `POST /v1/jobs/{id}/retry`. `GET /v1/usage/summary` groups the LLM usage ledger by provider, model, task class and status since `since` (Unix seconds, default the start of the current UTC month).

Authenticated clients can list proposals at `GET /v1/proposals` using `target`, `scope`, and optional `status`, `limit`, and `afterId`. The pending page excludes stale proposals. Query `status=stale` to inspect drafts whose source binding failed or whose 30-day review window expired. Acknowledge a proposal at `POST /v1/proposals/{id}/ack` with `status` set to `pulled`, `applied`, `rejected`, or `stale` and an optional `localReceiptId`. Acknowledgement updates the proposal record only. For a stale proposal, the server accepts only a stale acknowledgement. To acknowledge all stale drafts in a scope, post `target` and `scope` to `/v1/proposals/stale-all/ack`. Terminal acknowledgements are preserved.

Set `activeVmemEnrichment` in `config.json` to a named LLM provider to enable vmem enrichment. The worker queues current note revisions for that prompt and model configuration. It produces bounded summaries, inferred links to existing notes in the same vault, and assertion candidates with a literal source quote. A restricted note routed to an off-premises provider produces a usage-ledger abstention. `asrv status` reports invalid enrichment configuration and how to correct it. Input, configuration, credential and response-model mismatch failures dead-letter on the first attempt. An invalid model response retries with backoff within the job's attempts and then dead-letters as `retry_exhausted`. Transient and credential dead letters can retry after a five-minute cooldown using the existing job record; the others stay in the dead-letter queue for that revision and recipe. New note revisions take precedence over retried ones.

`asrv proposals export --target vmem --vault VAULT --out DIR` writes separate JSON files for pending proposals. Use the infer-link files with `vmem proposal submit` and the summary files with `vmem_enrichment_intake` from [vault-mem v0.22.0](https://github.com/STAIxBWLB/vault-mem/blob/v0.22.0/docs/reference/mcp-and-setup.md#enrichment-intake). `--out -` emits a JSON bundle with `operations`, `intake`, and skip counts. Review assertion candidates with `asrv proposals list --target vmem --scope VAULT --json`. Export only the reviewed candidates using `asrv proposals export --target vmem --vault VAULT --out DIR --assertion ID --evidence-prefix VAULT_DIR`. Repeat `--assertion` for additional candidates. `VAULT_DIR` is the vault directory relative to the workspace containing the vault registry. Use a literal path without dot segments or the leading `work/` source alias. Unnamed assertions are skipped. Add `--declare s:SUBJECT` only if that subject is missing from the vault journal. If multiple files share a new subject, import the file containing its declaration first.

Pass each `proposal-ID-fact.json` to `vmem_enrichment_intake` with `kind: fact` from [vault-mem v0.22.1](https://github.com/STAIxBWLB/vault-mem/blob/v0.22.1/docs/reference/mcp-and-setup.md#enrichment-intake). Its preflight checks the current note hash and requires the quote to occur exactly once. After verifying the intake receipt, run `asrv proposals ack ID --status applied --receipt RECEIPT` or `asrv proposals ack ID --status rejected` for a rejected candidate. Choose a new or empty export directory on each run. The export does not acknowledge proposals. Summary records identify the producing skill as `asrv-vmem-enrich`.

From the amem project checkout, run `asrv proposals export --target amem --scope PROJECT --amem-home DIR --out FILE` with [agent-mem v0.53.0](https://github.com/STAIxBWLB/agent-mem/blob/v0.53.0/docs/contracts.md#host-model-proposal-intake-773). The exporter checks authored hashes and current revisions through read-only amem commands. It writes one JSONL import batch (up to 128 rows and 256 KiB). Use `--out -` for stdout. The receipt goes to stderr and counts withheld PII and older proposals with unknown tier. If it includes a `nextAfterId` value, pass that value to `--after-id` for the next batch. Submit the file for review with `amem review import FILE --json` from the same project. The importer checks private replacement placement. The exporter acknowledges proposals as stale when it can verify that a bound entry is missing or changed.

`asrv vmem-sync VAULT --namespace ID --intake` emits embedding intake inputs alongside the delta cursor. It identifies the skill as `asrv-embedding` and uses the recorded upstream response model and vector creation time. Vectors produced before recording this provenance are available in the raw delta but require regeneration in a new embedding namespace for intake export.

### Index removal and reconciliation

Vmem pushes require a machine bearer credential bound to the bundle's machine ID. The first push claims an unowned vault. An administrator can transfer ownership with `asrv vault takeover --vault V --machine NEW`. The server records the previous and new machine IDs and the time. After takeover, the new owner's manifest can remove notes last pushed by the former owner. On upgrade, vaults attributed to one machine keep that owner. Mixed legacy vaults stay searchable and block machine writes until takeover.

Use authenticated `DELETE /v1/index/items` with JSON fields `target` (`amem` or `vmem`), `scope` (project or vault ID), and `itemId` (entry ID or note stem). Omit `itemId` to withdraw the indexed scope. The server removes associated search, embedding and proposal data in the same transaction. A content fingerprint prevents the same deleted revision from being uploaded again. A revised vmem note can still be pushed.

After an amem forget or purge, run `asrv push --amem-home DIR --amem-project KEY --machine-id MACHINE --amem-reconcile --token-file FILE`. Reconciliation requires a complete read-only export and the selected home's own machine ID. It withdraws absent entries for that authored machine and exact project key. Entries dropped by the CLI policy may be pushed again if a later policy permits them. amem reports withheld entries only as a count, so absent entries, including withheld ones, remain blocked from replay. Other machines and alias keys require their own complete reconciliation. If the upstream export refuses coverage, use authenticated index deletion for the affected scope.

After editing the server's `denyPaths` or `piiPatterns`, run `asrv rescreen --token-file FILE`. The server checks stored text and recoverable note paths, removes matching rows and their derivatives, and activates the updated policy for future ingest. A removed revision can be pushed again if a later policy permits it. amem `about` paths are discarded at ingest, so use authenticated index deletion for an affected project when a policy change concerns those paths. A successful removal waits for already dispatched provider work to finish.

### Bearer rotation and Access service tokens

Run `asrv token rotate --label LABEL --machine-id MACHINE --out NEW_TOKEN` against the server data directory to add a machine key. Omit `--machine-id` to add an owner key. Deploy the new token, then run `asrv token revoke --key-id OLD_ID` to revoke the old key. The server reads the bearer registry on each request, so rotation and revocation take effect without restarting it. The existing single-token file is read as an owner credential and moves to the multi-key format on the first rotation or revocation.

Amem index deletion and rescreen require an owner bearer key. An owner bearer may delete indexed vmem items or transfer vault ownership. Cloudflare Access authentication can accompany the bearer credential. A machine bearer may delete indexed vmem items only in its own vault. A machine bearer key can ingest and reconcile only data attributed to its own machine ID. Use an owner key for an amem export containing entries from multiple machines. An owner bearer key can reconcile any machine. An Access identity alone can authenticate ordinary requests.

Set `ASRV_ACCESS_SUBJECTS` on the server to an optional comma-separated list of exact email addresses or Access service-token Client IDs. The server checks the identity in the signed Access JWT. Supply `--access-client-id-file` and `--access-client-secret-file` together on the client, or set `ASRV_ACCESS_CLIENT_ID_FILE` and `ASRV_ACCESS_CLIENT_SECRET_FILE`. Use the Access HTTPS endpoint. Commands that need owner or machine authorization also take the corresponding `--token-file`.

### Blind room relay

Set `"rooms": {"enabled": true}` in the data directory's `config.json` to relay agent-hub encrypted rooms (broker v1, agent-hub v0.55.0) through `asrv serve`. While `rooms.enabled` is false, the default, `/v1/rooms/<room>` returns 404. When enabled, hubs open a binary WebSocket at `/v1/rooms/<room>` on the asrv origin, where `<room>` is the 43-character room ID. It is the only route besides health without bearer auth. Hubs authenticate with the broker challenge and a signed roster, and the route accepts nothing but the broker protocol. With rooms enabled, `GET /health` at the root answers `{"v":1,"status":"ok"}` like the reference broker, so hubs can probe `rooms.publicUrl`; `/v1/health` is unchanged. Requests with an `Origin` header are refused. When Cloudflare Access is configured, the room route also requires a valid Access JWT.

The relay never sees plaintext or keys. It stores only ciphertext frames, public rosters, owner and epoch pins and queues, in a separate `rooms.db` that one asrv process holds. Room traffic never reaches ingest, search or job tables. Empty, corrupt or unsupported `rooms.db` state is refused, never reset.

- `rooms.publicUrl`: the audience hubs sign, such as `wss://relay.example/`. It is required when asrv listens beyond loopback and must use `wss://`. On loopback it defaults to `ws://127.0.0.1:<port>/`.
- `rooms.owners`: up to 64 owner signing fingerprints (lowercase hex SHA-256) allowed to create rooms. A non-loopback listener or a `wss://` audience refuses to start without it. Existing roster membership stays authoritative.
- `rooms.initialize`: set to `true` for one start to create an empty `rooms.db` after it was lost, then remove it. When asrv first creates `rooms.db`, it records a marker in server storage (SQLite or PostgreSQL). If that marker exists and `rooms.db` is missing, for example after a restore that omitted it, asrv refuses to start rather than silently forgetting owner and epoch pins.
- `rooms.limits`: optional `rooms`, `queuedPerRoom`, `queuedGlobal`, `packetBytes`, `queuedBytesPerRoom` and `queueTtlMs`, each positive and at most the broker ceiling.

A full queue refuses new frames with `queue_full` and never evicts an accepted frame. Ephemeral presence and codec features reach only hubs that opt in with the `x-agent-hub-ephemeral: 1` and `x-agent-hub-codecs: 1` upgrade headers. Room sockets stay open past the HTTP connection deadline and close after 60 seconds without traffic.

### Backup and restore

Before upgrading, use the current binary to make an online SQLite snapshot. Pause token rotation and configuration edits while collecting the companion files. The backup opens the source read-only, includes committed WAL data, and keeps the existing schema version. A binary older than the database refuses to take the snapshot.

```sh
ASRV_DATA=./data
CAPTURE=./asrv-before-upgrade
umask 077
mkdir "$CAPTURE" && mkdir "$CAPTURE/auth" &&
  asrv backup --data-dir "$ASRV_DATA" --out "$CAPTURE/server.db" &&
  install -m 0600 "$ASRV_DATA/auth/principal.json" "$CAPTURE/auth/principal.json" &&
  install -m 0600 "$ASRV_DATA/config.json" "$CAPTURE/config.json"
```

With rooms enabled, also capture `rooms.db`. The running server holds it exclusively and writes it without a WAL, so stop the service first, run `install -m 0600 "$ASRV_DATA/rooms.db" "$CAPTURE/rooms.db"`, then start it again. Restore it with `install -m 0600 "$CAPTURE/rooms.db" "$RESTORE/rooms.db"`.

Omit a companion copy only if that file was absent on the source. Keep mounted bearer token files, any provider key files, and the deployment's Access settings available separately. The principal registry contains digests, so it cannot recover a lost bearer token.

Restore into a new directory. Verify the snapshot first using SQLite 3.37 or later. A healthy snapshot returns exactly `ok`.

```sh
RESTORE=./asrv-restored
test "$(sqlite3 -readonly "$CAPTURE/server.db" 'PRAGMA integrity_check;')" = ok &&
  mkdir "$RESTORE" && mkdir "$RESTORE/auth" &&
  install -m 0600 "$CAPTURE/server.db" "$RESTORE/server.db" &&
  install -m 0600 "$CAPTURE/auth/principal.json" "$RESTORE/auth/principal.json" &&
  install -m 0600 "$CAPTURE/config.json" "$RESTORE/config.json"
```

When a companion was absent at capture, omit its corresponding restore copy. Stop the old service before pointing a service at the restored directory, set its ownership for the service UID, then start the compatible binary with `--data-dir "$RESTORE"`. Check `asrv health` and authenticated `asrv status` before switching clients.

## PostgreSQL storage

Server images built from this Dockerfile include the PostgreSQL driver. CLI release archives keep the default SQLite build. Set `storage.driver` to `postgres` in the data directory's `config.json` or override it with `ASRV_STORAGE_DRIVER`. Set `storage.url` there or override it with `ASRV_STORAGE_URL`. The embedding worker uses the same backend as the server. Keep credentials in a secret file and point `ASRV_STORAGE_PASSWORD_FILE` at it. Non-loopback TCP connections require TLS with certificate and hostname verification against the system trust store. Use `sslmode=require` for a remote database. Loopback and the dedicated Compose service use plaintext for the default `prefer` mode. Set `sslmode=require` to require verified TLS locally.

For an on-prem container deployment, prepare the data directory, owner token and PostgreSQL password file. Set the path to the password file in `ASRV_PG_PASSWORD_FILE` and set its group to the numeric `ASRV_PG_GID` with mode `0440`. Compose adds that group to the asrv service. If you change `ASRV_PG_UID` or `ASRV_PG_GID` from `999`, prepare a database volume owned by those numeric IDs before startup. Start only the PostgreSQL-backed service:

```sh
docker compose --env-file .env.example --profile pg up -d --build asrv-pg
```

The profile sets `ASRV_STORAGE_DRIVER=postgres`, supplies the connection URL and mounts the password as a Compose secret. PostgreSQL listens on the internal Compose network with a dedicated volume and no published port. The internal `asrv-postgres` service uses the mounted secret over that isolated network with TLS disabled. To combine with a tunnel, use `--profile pg --profile tunnel up -d --build asrv-pg` and point the tunnel at `asrv-pg:8796` from the Compose network. Configure Access if needed. The asrv port is published on loopback by default. Target `asrv-pg` explicitly so the default asrv service does not compete for the same port and data directory.

Use `pg_dump` and the PostgreSQL restore tooling for database backups. `asrv backup` requires SQLite. Index rebuild and switch use the same storage driver and connection settings as `asrv serve`. Start `asrv serve` once to initialize or upgrade the database before administering its index. Keep the data directory's auth registry and configuration in the deployment backup as well.


### Cut over from SQLite to PostgreSQL

The source must be at SQLite schema 13 through 31. Upgrade a 0.2.0 archive first: stop the 0.2.0 instance, back the archive up, then start 0.3.0 `asrv serve` once on the SQLite driver against the existing data directory (its `--data-dir`, `ASRV_HOME` or Compose volume mount), not the default `./data`. The commands below mount `ASRV_DATA_DIR` at `/data` and target the bundled `asrv-postgres` service: export `ASRV_DATA_DIR` to the upgraded directory and leave `ASRV_STORAGE_URL` unset for every command, including the PostgreSQL-backed startup. Stop asrv and any other writers to the SQLite database. Preserve a backup of the database, auth registry and config. Start only the target PostgreSQL service. Use a fresh database with an empty asrv schema, and keep PostgreSQL credentials in the Compose secret.

```sh
docker compose --env-file .env.example stop asrv asrv-tunnel asrv-pg
docker compose --env-file .env.example --profile pg up -d asrv-postgres
docker compose --env-file .env.example --profile pg run --rm asrv-pg \
  storage migrate --from sqlite:///data/server.db \
  --to 'postgres://asrv@asrv-postgres/asrv?sslmode=disable' --dry-run --json
```

Review the schema, table counts and skipped stages. Repeat with `--confirm` in place of `--dry-run`, and verify `cutoverReady: true` after row counts and SHA-256 manifests match. Legacy deltas retain absent provenance and the target rebuilds lexical indexes. Pre-vector rebuild stages are reported by namespace ID. Legacy `adec_shadows` rows are not copied: check `skippedShadowRows` and keep the SQLite snapshot if those rows matter. After cutover, rerun each skipped stage with `asrv index rebuild --provider NAME` against the PostgreSQL service.

Start only `asrv-pg` and check health, status and representative queries. Preserve the SQLite snapshot until cutover is verified. If verification fails, keep the source unchanged, discard the failed target schema, and rerun with source writers stopped.


## CLI reference

- `asrv serve` starts the API and worker on `127.0.0.1:8796` by default. Use `--no-worker` for an API-only process.
- `asrv worker` processes background jobs without an HTTP listener. Use `--data-dir DIR` to select the data directory. SIGTERM finishes the current job and stops the worker.
- `asrv token create` initializes the owner principal. Use `--out FILE` to write the raw token to a new file with mode `0600`.
- `asrv token rotate` adds a successor bearer key.
- `asrv token revoke` revokes one bearer key by ID.
- `asrv storage migrate` copies a SQLite schema 13 through 31 snapshot to PostgreSQL and verifies the manifest. Available in the PostgreSQL-enabled image.
- `asrv backup` writes an online SQLite snapshot to a new path given by `--out FILE`.
- `asrv digest` summarizes task throughput, usage, skill candidates, pending consolidation proposals and stalled tasks by collector machine within configured insight groups. Use `--window 7d` to change the interval and `--json` for structured output.
- `asrv export adec-dataset` writes screened route outcomes for one `--project ID` as agent-decide v1 JSONL. Requires an owner token.
- `asrv health` probes the public health endpoint.
- `asrv status` reports storage and queue counts using an owner token supplied by `--token-file FILE`.
- `asrv index rebuild` queues a background embedding rebuild.
- `asrv index status` reports written, failed, skipped and remaining revisions for every staged namespace, its rebuild job state and which namespace is active.
- `asrv index switch` activates a fully covered namespace.
- `asrv jobs list` lists dead-lettered jobs with their error class and reason. `retry_exhausted` marks a job whose last failure was retryable and which spent its attempt budget.
- `asrv jobs retry` queues a dead-lettered job again with three more attempts. Enrichment and hygiene jobs stay within the 30-attempt ceiling.
- `asrv proposals ack` records the result of reviewing or applying a proposal. `asrv proposals ack --stale-all --target vmem --scope VAULT` acknowledges stale proposals in one vault. Use `--target amem --scope PROJECT` for a project. Pending proposals exclude stale or 30-day-old drafts. A link target edit preserves the proposal while the source revision and target existence still match. Applied and rejected proposals suppress the same kind and payload in their scope across source revisions.
- `asrv proposals export` exports pending amem or vmem proposals for local review.
- `asrv proposals list` lists a page of model-derived proposals.
- `asrv push` screens and uploads curated amem entries, finished capture sessions, agent-review records, agent-decide shadow rows, agent-research study snapshots and changed vmem notes.
- `asrv rescreen` re-screens stored rows and activates the current server policy.
- `asrv mcp` serves MCP over stdio.
- `asrv manifest` prints the JSON tool manifest.
- `asrv setup` prints registration instructions.
- `asrv lineage` traces attested relationships in the server index. Use `--json` for the graph.
- `asrv search` queries the index with lexical, semantic or hybrid ranking.
- `asrv study takeover` transfers a study to a machine using an owner bearer credential.
- `asrv vault takeover` transfers a vault to a new machine using an administrator credential.
- `asrv vmem-sync` exports revision-bound vector deltas as JSON.
- `asrv version` prints the version. `asrv --version` is also available.
- `asrv help` lists commands and flags.

## Run with Compose

Build the image with `docker compose --env-file .env.example build`. Create the host data directory, restrict it to the configured container UID/GID, then initialize the principal and token with `asrv token create --data-dir ./data --out ./asrv.token`. Arrange for the configured container UID to read the token file. Keep the token file outside the data volume.

Run `docker compose --env-file .env.example up -d asrv` to publish on loopback. For a deployment behind a tunnel, run `docker compose --env-file .env.example --profile tunnel up -d asrv-tunnel` and connect the tunnel to the Compose network. Run one API service against the data directory. Set both `ASRV_ACCESS_TEAM` and `ASRV_ACCESS_AUD` in the Compose env file to enable Cloudflare Access JWT verification for the tunnel deployment.

For separate processes, start `asrv serve --no-worker --data-dir DIR` and `asrv worker --data-dir DIR` with the same data directory and storage settings. For the default Compose SQLite deployment, run:

```sh
ASRV_NO_WORKER=true docker compose --env-file .env.example --profile worker up -d asrv asrv-worker
```

The worker uses the same non-root UID/GID and data volume as the API and publishes no ports. The dispatch lock coordinates API writes and provider requests when both processes run on the same host and share one writable data directory.

## Agent Console plugin

`console/plugin.ts` is an API 1 plugin for agent-console 0.4.1. Register it with agent-suite when it is available in your installation, or create `$AGENTHUB_HOME/console/plugins/asrv.json` with `api: 1`, `tool: "asrv"`, the absolute plugin path in `module`, and the SHA-256 of that file in `sha256`. Run `acon plugins` to verify registration.

Set `ASRV_ENDPOINT` and `ASRV_TOKEN_FILE` in the console server environment. Set `ASRV_CONSOLE_AMEM_PROJECT` and/or `ASRV_CONSOLE_VMEM_VAULT` to read pending proposals from those scopes. Search displays origin and scores. Lineage displays attested links. System displays queue health and vault enrichment availability.

For an HTTPS endpoint behind Cloudflare Access, also set `ASRV_ACCESS_CLIENT_ID_FILE` and `ASRV_ACCESS_CLIENT_SECRET_FILE` in the console server environment. Point them to the two service-token files. The plugin trims both values and sends them alongside the bearer token on every request. It refuses to open if either file is missing, unreadable or empty when the pair is configured. Leave both variables unset for bearer-only access. The plugin never follows login redirects.

## License

MIT, STAIx Inc.
