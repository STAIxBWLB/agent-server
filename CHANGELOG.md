# Changelog

## Unreleased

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
