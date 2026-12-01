# agent-server (`asrv`)

Optional container-first central archive, hybrid vector recall, asynchronous enrichment, and cross-project insight server for the agent tool family (`ahub`, `amem`, `vmem`, `acon`, `ares`, `adec`, `arev`), built as a Rust workspace whose core indexing crate (`crates/asrv-index`) can support local shared indexing.

Status: S1 foundation (`0.1.0`). The plan of record, architecture contracts, and delivery phases (`S1` to `S5`) live in issue #1.

## Scope and boundaries

- **Local-first and fail-open**: every family tool continues to run standalone when `asrv` is unconfigured or unreachable. `asrv` never sits on the synchronous `amem hook` capture path; clients push screened bundles asynchronously.
- **Reusable Rust index core**: `crates/asrv-index` encapsulates bundled SQLite WAL + FTS5 + namespaced Float32 vector search + RRF fusion + deterministic secret/deny screening with zero HTTP/server dependencies so `agent-suite` and local family services can embed the exact same index engine over local files/UDS. Local adoption is deferred until after `S2` ships and a local indexing bottleneck is measured.
- **Proposal-only writeback**: canonical task boards (`ahub`), memory segments (`amem`), vault Markdown files (`vmem`), and research records (`ares`) remain single-writer on the client. `asrv` serves derived indexes (hybrid BM25 + Float32 vector search, cross-store lineage, operational metrics) and emits content-hash-bound proposals (`vmem` proposals and enrichment intakes, `amem` review candidates) with explicit `model-derived` provenance.
- **Single-owner multi-machine baseline**: initial scope unifies one owner's workstations, remote dev containers, and repositories behind a hashed bearer principal and optional Access JWT verification. Multi-tenant RBAC is out of scope for v0.x.
- **On-prem default + optional BYOK**: model and embedding providers use OpenAI-compatible HTTP endpoints (self-hosted `vLLM`, `SGLang`, `TEI`, `Ollama`, or an on-prem gateway by default; external APIs optional). Records flagged `pii` or `private` are hard-fenced to `onPrem: true` providers before request construction.
- **Single-container Compose start**: ships as one minimal non-root OCI image (`asrv` Rust binary + bundled SQLite WAL + embedded vector index + persistent SQLite job queue) with a single `/data` volume and a generic `compose.yaml`, isolated behind a `StorageBackend` trait for a `PostgreSQL + pgvector` adapter (`S5`).

## Embedding rebuilds

Configure named OpenAI-compatible embedding providers in the data directory's `config.json`. Each `embeddingProviders` entry specifies a base `endpoint`, pinned `model` and `version`, `dimensions`, and explicit `onPrem`. Set `dimensions` to the vector size the configured endpoint actually returns. Set `keyFile` when the endpoint requires a bearer credential. A gateway marked on-prem must keep all embedding requests on-prem, including its routing and fallback policy. `ASRV_EMBEDDING_PROVIDERS` can override the provider map with a JSON object.

With the server worker running, use `asrv index rebuild --provider NAME` to queue a staging rebuild for a namespace other than the active one. Run `asrv index switch --namespace ID --confirm` once the worker has processed all current revisions and stored at least one current vector. Rebuild and switch reports include written, failed and skipped counts and the observed upstream model. Individual inputs the provider rejects are recorded as failed and omitted from vector coverage. Queue another rebuild after correcting a provider issue to retry those failed inputs. The worker records off-prem skips for private and PII content without reading credentials for those items.

## CLI reference

- `asrv serve` starts the API and worker on `127.0.0.1:8790` by default. Use `--no-worker` for an API-only process.
- `asrv token create` initializes the owner principal. Use `--out FILE` to write the raw token to a new file with mode `0600`.
- `asrv backup` writes an online SQLite snapshot to a new path given by `--out FILE`.
- `asrv health` probes the public health endpoint.
- `asrv status` reports storage and queue counts using an owner token supplied by `--token-file FILE`.
- `asrv index rebuild` queues a background embedding rebuild.
- `asrv index switch` activates a fully covered namespace.
- `asrv version` prints the version. `asrv --version` is also available.
- `asrv help` lists commands and flags.

## Run with Compose

Build the image with `docker compose --env-file .env.example build`. Create the host data directory, restrict it to the configured container UID/GID, then initialize the principal and token with `asrv token create --data-dir ./data --out ./asrv.token`. Arrange for the configured container UID to read the token file. Keep the token file outside the data volume.

Run `docker compose --env-file .env.example up -d asrv` to publish on loopback. For a deployment behind a tunnel, run `docker compose --env-file .env.example --profile tunnel up -d asrv-tunnel` and connect the tunnel to the Compose network. Run only one service against the data directory. Set both `ASRV_ACCESS_TEAM` and `ASRV_ACCESS_AUD` in the Compose env file to enable Cloudflare Access JWT verification for the tunnel deployment.

## License

MIT, STAIx Inc.
