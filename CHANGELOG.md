# Changelog

## Unreleased

- Each `specs` item of `GET /v1/insights/specs` gains `staleSpecRefs`, the number of tasks that were given the spec while it was behind its source, and `unmeasuredSpecRefs`, the number whose state is `unverified`, `nonancestor`, `unknown` or missing. Both come from the `specsFreshness` field, which no agent-hub release writes yet, so until then every exposure is unmeasured. Only the server changes. No database migration (#156).

## 0.7.8

- Upgrade order: the server, then the CLI, then agent-hub. No database migration.
- `asrv push --ahub` and `POST /v1/ingest/ahub` accept the optional `specsFreshness` field on public `spec_read` rows, which records whether a covering spec was behind its source when the task was first given it. No agent-hub release writes it yet. Asrv 0.7.7 and earlier reject pages that hold it, so upgrade both asrv components before an agent-hub release that does. A replay can add the field to a stored row, except one whose ratio asrv 0.7.4 or earlier rounded (#156).

## 0.7.7

- Upgrade order: back up the database, upgrade the server (SQLite schema 31, PostgreSQL schema 23), then the CLI (#144).
- `GET /v1/insights/specs?projectId=PROJECT` reports, per spec and skill ID, how often tasks read what they were given and how often an unread one was followed by rework. It is owner-only, covers one project, makes no model calls and counts tasks it cannot measure separately. A report that needs more than one request continues with `cursor`. It needs the `specsCovering` rows of agent-hub v0.66.0 or later (#5).
- `GET /v1/insights/routing?projectId=PROJECT` counts the outcomes of `asrv export adec-dataset` per policy, alias and effort, with the tokens of each route's turn. Routes with unknown tokens and route IDs without an outcome are counted separately. A report that needs more than one request continues with `cursor`. It is owner-only and makes no model calls (#5).
- The spec and routing reports and `asrv digest` read hub rows in pages instead of loading a project's whole history in one query. A digest still has to finish within one connection (#151).
- `GET /v1/export/adec-dataset` closes the connection after a page with a `nextCursor`, so an export whose pages together outlast one connection no longer loses a page. HEAD requests to it are refused with HTTP 405, because they used up the cursor (#151).
- `POST /v1/ingest/ahub/execution` stores content-free execution evidence rows, one per attempt, when `ahubExecution` in the server's `config.json` names `asrv.ahub-execution/v1`. It is off by default. No producer emits these rows yet and the CLI does not collect them (#144).

## 0.7.6

- Upgrade order: back up the database, upgrade the server (SQLite schema 30, PostgreSQL schema 22), then the CLI, then agent-hub if it is still older than v0.66.0.
- `asrv push --ahub` accepts the `specsCovering` field that agent-hub v0.66.0 added to `spec_read` rows. Asrv 0.7.5 and earlier reject those pages, so collection stops at the stored cursor until both the server and the CLI are upgraded, server first. The next push resumes from that cursor. A replay can add the field to a stored row, except one whose ratio asrv 0.7.4 or earlier rounded (#145).
- `asrv export adec-dataset` keeps the first page's snapshot while collection continues. If a shadow exhausts its 128 previous labels and the snapshot expires, restart the export. Existing rows remain available without recollection (#139).

## 0.7.5

- Upgrade order: back up the database, upgrade the server (SQLite schema 29, PostgreSQL schema 21), then the CLI. CLIs before 0.7.5 cannot follow paged export responses.
- A paged export returns HTTP 409 `dataset_changed` when collection changes the project's route evidence while it runs; rerun it, or run it while collection is paused (#139).
- `asrv export adec-dataset` follows bounded pages and checks the full task history before labeling each route. JSONL order and fields stay the same. Back up the database, upgrade the server for the new indexes (SQLite schema 29, PostgreSQL schema 21), then upgrade the CLI (#131).
- Preserve correctly rounded JSON numbers when collecting and storing ahub receipts and adec shadows. Upgrade the server first, then the CLI collector. Replays recognize existing hashes without rewriting stored rows or migrating the database (#129).
- `asrv export adec-dataset` omits routes with missing task starts or any recorded loss ending after the task started in the same stream. Both the collector and server mark screened task rows as losses. Upgrade the server first, then the `asrv push --ahub` collector so it reports losses (#133).

## 0.7.4

- The console plugin rejects JSON responses that echo the bearer token, including errors and lineage results, with or without Cloudflare Access (#127).
- When Cloudflare Access is configured, a non-JSON HTTP 403 now prompts console users to check both `ASRV_ACCESS_CLIENT_ID_FILE` and `ASRV_ACCESS_CLIENT_SECRET_FILE` (#125).
- Console plugin only: no server change and no migration.

## 0.7.3

- Export screened, project-scoped route outcomes as agent-decide v1 JSONL with `asrv export adec-dataset --project ID`. Only explicitly applied routes with matching evidence qualify (#5).
- The command reads the new `GET /v1/export/adec-dataset` endpoint, so upgrade the asrv server before using it from the CLI. No storage migration is needed.

## 0.7.2

- Accept the `skill_read` and `spec_read` receipts added in agent-hub v0.65.0. Preserve unobserved skill counts, private counts and existing event hashes. Limit collection to 128 rows per page and keep the cursor on a rejected receipt. Upgrade the asrv server first, then the asrv CLI collector, then agent-hub. No storage migration is needed (#122).

## 0.7.1

- The Agent Console plugin reaches an asrv endpoint behind Cloudflare Access. When `ASRV_ACCESS_CLIENT_ID_FILE` and `ASRV_ACCESS_CLIENT_SECRET_FILE` are both set, as for the CLI, every console request also sends the Access service-token headers. Setting only one, or an unreadable or empty file, refuses with a cause and next step naming both variables. Leaving both unset keeps requests bearer-only. A login redirect is now reported as an authentication failure that names both variables, where 0.7.0 reported a transport error (#121).
- No server change and no migration.

## 0.7.0

- Accept the optional `adecId` and `adecApplied` fields on agent-hub `route` rows, exported by the first agent-hub release after v0.63.0 under the unchanged `agent-hub.events-export/v1` schema. `adecId` must be 32 lowercase hex characters, `adecApplied` only comes with it, and neither appears on another row kind or on a `pii: true` row. Rows without them keep their content hashes. Supported agent-hub versions stay v0.58.0 or later. Upgrade the asrv server first, then the asrv CLI collector, then agent-hub.
- Replays at the same project, epoch and offset may add `adecId` and `adecApplied` on SQLite and PostgreSQL; older replays keep the fuller stored row and a changed value is `entry_conflict`. No migration.

## 0.6.0

- Accept agent-hub event exports from v0.58.0 or later, including the optional `event`, `state`, `class`, `provider` and `servedModel` fields introduced in v0.62.0. Upgrade the asrv server first, then the asrv CLI collector, then agent-hub.
- When a replay at the same project, epoch and offset differs only by these fields, SQLite and PostgreSQL promote a stored row only when the incoming field set is a compatible strict superset. Older replays keep the fuller stored row and count as deduped; all other differences remain `entry_conflict`.
- Add owner-only `GET /v1/insights/digest` and `asrv digest` summaries for configured insight groups, with shared CLI report output by default and structured JSON through `--json`.
- Draft skill candidates from repeated failures when `activeSkillMiner` names a provider in `llmProviders`; drafting is off by default. The worker clusters `amem` failure entries and settled `arev` findings inside each configured `insightGroups` entry, sends private or PII clusters only to an on-prem provider, and cites every source. Owners review drafts with `GET /v1/insights/skill-candidates` and `POST /v1/insights/skill-candidates/{id}`. A decision changes only the candidate status.
- Store the `kind` and `task` of pushed amem entries. Pushing the same entries again fills missing values without overwriting stored ones or queuing new embeddings.
- SQLite migrations 24 to 27 and PostgreSQL migrations 16 to 19 run on first start, and `asrv storage migrate` accepts SQLite schemas 13 through 27. Earlier releases refuse the upgraded schema, so back up the data directory or the PostgreSQL database before upgrading.

## 0.5.1

- Answer MCP `server/discover` and serve stateless MCP `2026-07-28` requests for `tools/list` and `tools/call`, over stdio and `POST /v1/mcp`. A request is stateless when its `_meta` names a protocol version; without one, `tools/list` and `tools/call` behave as before, as do clients that start with `initialize`. `server/discover` is always stateless. An unsupported version returns `-32022`, a non-string version or missing `clientCapabilities` returns `-32602`, and over HTTP a header that does not match a supported version or the method and tool name in the body returns `-32020` with status 400.
- Declare `tools.listChanged: false` in the MCP capabilities. With both changes, `asuite mcp-shim asrv` answers discovery and the tool list from its snapshot and starts `asrv` only on the first tool call.
- No schema migration.

## 0.5.0

- Push agent-hub event rows with `asrv push --ahub DIR` (agent-hub v0.58.0 or later). The collector reads only `ahub export --format jsonl --read-only` in the project directory, sends typed content-free rows (kind, time, task and turn IDs, token counters, `pii` and `private`) to `POST /v1/ingest/ahub` attributed to machine, project, event-log epoch and content hash, and moves its per-machine cursor after a complete page or past a range agent-hub no longer holds.
- SQLite migration 23 and the matching PostgreSQL migration add the `ahub_events` and `ahub_cursors` tables, and `asrv storage migrate` accepts SQLite schemas 13 through 23. Back up the data directory before upgrading.
- Relay agent-hub encrypted rooms (broker v1, agent-hub v0.55.0) at `/v1/rooms/<room>` on the asrv origin when `rooms.enabled` is set in `config.json`; the route returns 404 while disabled, the default. Hubs authenticate with the broker challenge and a signed roster instead of a bearer key, and Cloudflare Access still applies when configured. `rooms.publicUrl` must use `wss://` beyond loopback, and a public audience refuses to start without `rooms.owners`. Ciphertext, rosters and queues live in a separate `rooms.db` and never reach ingest, search or job tables. Back up `rooms.db` with the service stopped; a marker in server storage makes asrv refuse to start when it is missing, and `rooms.initialize` creates an empty store once.
- SQLite migration 22 and the matching PostgreSQL migration add the room store marker on first start, and `asrv storage migrate` accepts SQLite schemas 13 through 22. Back up the data directory before upgrading.

## 0.4.2

- The structured LLM prompt now names every artifact field (for example `infer_link` with `target` and `rationale`), so on-prem models stop inventing field names that strict validation rejects as `enrichment_response`. The prompt hash is part of each enrichment recipe, so after upgrading every vmem note is enqueued once more under the new recipe, which also retries notes left dead-lettered by the old prompt, and amem hygiene pairs are queued again as the hygiene scan passes them. Expect one full round of vmem enrichment and hygiene LLM usage.
- An invalid structured LLM reply (`enrichment_response`) no longer dead-letters a vmem enrichment or amem hygiene job on the first attempt. The job retries with the existing backoff within its attempt budget and, if every attempt fails, dead-letters with reason `retry_exhausted`, so `asrv jobs list` shows `retry_exhausted (enrichment_response)` and `GET /v1/status` counts it under `jobs.deadLetterReasons`. `jobs.retryExhausted` still counts only jobs that reached the 30-attempt ceiling. Input, configuration, credential and response-model mismatch failures stay terminal. Jobs that 0.4.1 or earlier dead-lettered on their first invalid reply keep the reason `enrichment_response`, because they did not spend their budget.

## 0.4.1

- The default port moves from 8790 to 8796 for `asrv serve`, the client endpoint, the Console plugin, the image and Compose, because the Agent Console's local service uses 8790. `asrv health` and `asrv status` now read `ASRV_ENDPOINT` like the other client commands. Compose deployments keep their published host port with `ASRV_PORT=8790`; the container itself listens on 8796, so tunnels and clients on the Compose network move to `asrv:8796`. A server that keeps the old listener with `serve --port 8790`, the image included, also sets `ASRV_ENDPOINT=http://127.0.0.1:8790` so its clients and the image healthcheck reach it.

## 0.4.0

- Push agent-review records with `asrv push --arev` (agent-review v0.20.1), agent-decide shadow rows with `--adec` (agent-decide v0.3.1) and agent-research study snapshots with `--ares` (agent-research v0.10.0). Each collector reads only the tool's read-only export, sends typed content-free rows, records lineage edges and moves its per-machine cursor only after a complete export. `asrv study takeover` transfers a study to another machine with the owner token.
- Distill an opted-in finished amem capture session into up to five source-bound proposals with `asrv push --capture-session` (agent-mem v0.52.0 or v0.53.0) behind the on-prem provider fence. Export amem hygiene and distillation proposals for `amem review import` with `asrv proposals export --target amem` (agent-mem v0.53.0); PII and unknown-tier drafts stay out of the batch.
- Screen collector attribution (project, machine, session and study identifiers) against configured deny and PII literals and the built-in secret and PII rules before any row is stored or a cursor moves. The CLI refuses locally first, and refusals name the cause without echoing the identifier. The `.agenthub/suite/secrets` path segment is denied, and the vendored screening-v1 fixtures follow agent-mem v0.57.0.
- Run background jobs in a separate process with `asrv worker` (Compose `worker` profile); it finishes the current job on SIGTERM. Retryable enrichment and hygiene failures stop after 30 attempts per revision and recipe. LLM providers accept `timeoutSeconds` and `maxTokens`, and an optional `batchProvider` with a monthly token cap serves standard-tier inputs when the primary fails.
- List and retry dead-lettered jobs with `GET /v1/jobs` and `POST /v1/jobs/{id}/retry` (`asrv jobs list` and `asrv jobs retry`), check namespace coverage with `asrv index status`, and summarize LLM usage with `GET /v1/usage/summary`. Server and worker logs on stderr are now content-free JSON lines; update log parsers that read the previous free-text lines.
- Applied and rejected proposals suppress the same kind and payload in their scope. Stale drafts and drafts older than 30 days leave the pending queue, and `asrv proposals ack --stale-all` acknowledges them in bulk.
- `asrv storage migrate` accepts SQLite schemas 13 through 21 and refuses a PostgreSQL target with rows in any asrv table.
- SQLite migrations 14 to 21 and PostgreSQL migrations 6 to 13 run on first start. 0.3.0 refuses the upgraded schema with upgrade guidance, so back up the data directory before upgrading.

## 0.3.0

- Store data in PostgreSQL 17 with pgvector as an alternative to SQLite. Select it with `storage.driver` and `storage.url` (or `ASRV_STORAGE_URL` and an optional password file), with certificate- and hostname-verified TLS for remote servers. Server images include the PostgreSQL driver and Compose adds a `pg` profile; CLI release archives keep the default SQLite build.
- Move an existing SQLite archive to an empty PostgreSQL database with `asrv storage migrate` in the PostgreSQL-enabled image. The source must be at SQLite schema 13: back up a 0.2.0 archive and start 0.3.0 on the SQLite driver once before cutover. The command verifies table counts, SHA-256 manifests and vectors in one transaction. It does not copy legacy `adec_shadows` rows; check `skippedShadowRows` and keep the SQLite snapshot if they matter. `asrv index rebuild` and `asrv index switch` run on the selected driver.
- Match Korean, Chinese and Japanese text in lexical search on both backends with NFC-normalized CJK bigrams. Latin-only queries keep their existing scores and order.
- Each vault has one owning machine. Vmem pushes, manifest removals and machine-scoped deletes require the owning machine key, and `asrv vault takeover` records an owner-authorized change of machine. Migration quarantines vaults that several machines already wrote, and keeps their reads.
- Vmem pushes now require a machine bearer key. Create one with `asrv token rotate --machine-id MACHINE --label LABEL --out FILE`, then use that token file with `asrv push`.
- SQLite migrations 12 and 13 and PostgreSQL migrations up to 5 run on first start. 0.2.0 refuses the upgraded schema with upgrade guidance, so back up the data directory before upgrading.

## 0.2.0

- Delete indexed items, propagate amem forget and purge during reconciliation, and rescreen stored content after policy changes. Locally screened entries can be pushed again when policy permits.
- Rotate and revoke bearer keys, bind machine keys to their machine IDs on ingest, and use Cloudflare Access subject allowlists and client service tokens.
- Back up SQLite through a read-only connection. Older binaries give upgrade guidance when the schema is newer, and the restore procedure covers the database, credentials and configuration.
- Trace source-bound relationships with bounded lineage queries across configured scopes.
- Use Agent Console panels for search, lineage and system status, with an inbox for proposals and dead-letter alerts.
- Connect MCP clients over stdio or authenticated HTTP. The CLI prints setup instructions and a tool manifest, and release archives include the MCP skill and Agent Console plugin.
- Review amem consolidation, supersession and contradiction proposals with both source hashes and authored timestamps. Older entries can recover their authored timestamps on an identical push.
- Release publishing requires successful CI on the tagged main commit and refuses an existing release. Release rehearsals smoke-test the packaged image.

## 0.1.0

- Add the non-root asrv server and Compose configuration for a persistent SQLite archive.
- Push screened amem entries and vmem snapshots, search across lexical and vector indexes, and export vmem embedding deltas.
- Run opt-in model-derived vmem enrichment, review pending proposals, and export selected assertions to vault-mem fact intake.
- Provide Linux and macOS archives for x86-64 and Arm64, per-archive SHA-256 files, and a multi-architecture Linux container image.
