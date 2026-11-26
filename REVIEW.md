# Review

- Compare the complete diff against the active phase spec issue and its acceptance criteria; name each claimed AC and the test that proves it.
- Important: any path where `pii` or `private` data can build or send a request to an `onPrem: false` provider, accept a moving alias (`latest`, `*-latest`), or trust an unverified upstream model response.
- Important: ingest accepting unscreened secrets, dropping `machineId`/`sessionId`/`projectId`/hash attribution, or mixing embeddings from different `(model, version, dimensions)` namespaces.
- Important: any server writeback that mutates canonical client state directly instead of emitting a hash-bound proposal (`expectedSha` / `entryId`) or `origin: "model-derived"` record with `producer` metadata.
- Important: SQLite-specific queries leaking outside `src/storage/sqlite/` past the `StorageBackend` contract.
- Important: unauthenticated access to non-health routes, timing-unsafe bearer token checks, or provider keys, bearer tokens, or private payload text written to logs, errors, or shadow telemetry.
- Important: `compose.yaml` or `Dockerfile` running the server as root without explicit UID/GID mapping, binding unauthenticated ports to `0.0.0.0` by default, or embedding site-specific hostnames, private IPs, accounts, or person names.
- Important: a runtime import outside the boundary in `AGENTS.md`, or a user/agent-facing error message that omits either the cause or the next step to fix it.
- Check that all tests run offline against temporary directories and loopback fakes, and that every claimed AC has a deterministic test.
- Do not report: formatting, naming preferences, `ponytail:` comments that name their ceiling and upgrade path, or generated `bun.lock`. At most five nits.
