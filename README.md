# agent-server (`asrv`)

Optional container-first central archive, hybrid vector recall, asynchronous enrichment, and cross-project insight server for the agent tool family (`ahub`, `amem`, `vmem`, `acon`, `ares`, `adec`, `arev`), built as a Rust workspace whose core indexing crate (`crates/asrv-index`) can support local shared indexing.

Status: planned (`0.0.0`). The plan of record, architecture contracts, and delivery phases (`S1` to `S5`) live in issue #1.

## Scope and boundaries

- **Local-first and fail-open**: every family tool continues to run standalone when `asrv` is unconfigured or unreachable. `asrv` never sits on the synchronous `amem hook` capture path; clients push screened bundles asynchronously.
- **Reusable Rust index core**: `crates/asrv-index` encapsulates bundled SQLite WAL + FTS5 + namespaced Float32 vector search + RRF fusion + deterministic secret/deny screening with zero HTTP/server dependencies so `agent-suite` and local family services can embed the exact same index engine over local files/UDS. Local adoption is deferred until after `S2` ships and a local indexing bottleneck is measured.
- **Proposal-only writeback**: canonical task boards (`ahub`), memory segments (`amem`), vault Markdown files (`vmem`), and research records (`ares`) remain single-writer on the client. `asrv` serves derived indexes (hybrid BM25 + Float32 vector search, cross-store lineage, operational metrics) and emits content-hash-bound proposals (`vmem` proposals and enrichment intakes, `amem` review candidates) with explicit `model-derived` provenance.
- **Single-owner multi-machine baseline**: initial scope unifies one owner's workstations, remote dev containers, and repositories behind a hashed bearer principal and optional Access JWT verification. Multi-tenant RBAC is out of scope for v0.x.
- **On-prem default + optional BYOK**: model and embedding providers use OpenAI-compatible HTTP endpoints (self-hosted `vLLM`, `SGLang`, `TEI`, `Ollama`, or an on-prem gateway by default; external APIs optional). Records flagged `pii` or `private` are hard-fenced to `onPrem: true` providers before request construction.
- **Single-container Compose start**: ships as one minimal non-root OCI image (`asrv` Rust binary + bundled SQLite WAL + embedded vector index + persistent SQLite job queue) with a single `/data` volume and a generic `compose.yaml`, isolated behind a `StorageBackend` trait for a `PostgreSQL + pgvector` adapter (`S5`).

## License

MIT, STAIx Inc.
