CREATE TABLE machines (
    machine_id text PRIMARY KEY, last_seen_at bigint NOT NULL
);
CREATE TABLE cursors (
    machine_id text NOT NULL REFERENCES machines,
    stream text NOT NULL, scope_id text NOT NULL, position bytea NOT NULL CHECK (octet_length(position)=8),
    PRIMARY KEY(machine_id,stream,scope_id)
);
CREATE TABLE fingerprints (
    machine_id text NOT NULL, scope_id text NOT NULL, digest bytea NOT NULL,
    PRIMARY KEY(machine_id,scope_id)
);
CREATE TABLE items (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    kind text NOT NULL CHECK (kind IN ('amem','vmem')),
    scope_id text NOT NULL, item_id text NOT NULL,
    machine_id text NOT NULL, session_id text, authored_at text,
    content_sha256 text NOT NULL, privacy_tier text NOT NULL,
    body bytea NOT NULL, document tsvector NOT NULL,
    UNIQUE(kind,scope_id,item_id),
    CHECK(kind <> 'amem' OR session_id IS NOT NULL),
    CHECK(privacy_tier IN ('standard','private','pii'))
);
CREATE UNIQUE INDEX amem_identity ON items(item_id) WHERE kind='amem';
CREATE INDEX items_document ON items USING gin(document);
CREATE TABLE purged_revisions (
    kind text NOT NULL, scope_id text NOT NULL, item_id text NOT NULL, content_sha256 text NOT NULL,
    PRIMARY KEY(kind,scope_id,item_id,content_sha256)
);
CREATE TABLE jobs (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    dedupe_key text NOT NULL UNIQUE, kind text NOT NULL,
    state text NOT NULL CHECK (state IN ('queued','leased','completed','failed','dead_letter')),
    available_at bigint NOT NULL, leased_until bigint,
    attempts bigint NOT NULL DEFAULT 0,
    max_attempts bigint NOT NULL CHECK (max_attempts>0 AND attempts BETWEEN 0 AND max_attempts),
    error_class text,
    CHECK ((state='leased')=(leased_until IS NOT NULL))
);
CREATE INDEX jobs_ready ON jobs(state, available_at, id);
CREATE INDEX jobs_expiring ON jobs(leased_until) WHERE state='leased';
CREATE TABLE namespaces (
    id text PRIMARY KEY, model text NOT NULL, version text NOT NULL,
    dimensions integer NOT NULL CHECK(dimensions BETWEEN 1 AND 16000),
    UNIQUE(id,dimensions)
);
CREATE TABLE vectors (
    namespace_id text NOT NULL, dimensions integer NOT NULL,
    item_id bigint NOT NULL REFERENCES items(id) ON DELETE CASCADE,
    content_sha256 text NOT NULL, embedding vector NOT NULL,
    PRIMARY KEY(namespace_id,item_id),
    FOREIGN KEY(namespace_id,dimensions) REFERENCES namespaces(id,dimensions),
    CHECK(vector_dims(embedding)=dimensions)
);
CREATE INDEX vectors_item ON vectors(item_id);
CREATE TABLE stages (
    namespace_id text PRIMARY KEY, provider text NOT NULL, on_prem boolean NOT NULL,
    job_id bigint UNIQUE NOT NULL REFERENCES jobs, upstream_model text,
    dimensions integer NOT NULL CHECK(dimensions BETWEEN 1 AND 16000)
);
CREATE TABLE active_namespace (
    singleton boolean PRIMARY KEY CHECK(singleton),
    namespace_id text NOT NULL REFERENCES stages
);
CREATE TABLE pending (
    namespace_id text REFERENCES stages,
    item_id bigint REFERENCES items ON DELETE CASCADE,
    PRIMARY KEY(namespace_id,item_id)
);
CREATE INDEX pending_item ON pending(item_id);
CREATE TABLE outcomes (
    namespace_id text REFERENCES stages, item_id bigint REFERENCES items ON DELETE CASCADE,
    content_sha256 text NOT NULL, status text NOT NULL,
    PRIMARY KEY(namespace_id,item_id)
);
CREATE INDEX outcomes_item ON outcomes(item_id);
CREATE TABLE deltas (
    sequence bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    namespace_id text NOT NULL, item_id bigint NOT NULL REFERENCES items ON DELETE CASCADE,
    content_sha256 text NOT NULL, created_at bigint NOT NULL, upstream_model text NOT NULL,
    UNIQUE(namespace_id,item_id)
);
CREATE INDEX deltas_namespace ON deltas(namespace_id,sequence);
-- Serializes index/stage mutations that test absence before writing, matching SQLite's writer fence.
CREATE TABLE index_writer (singleton boolean PRIMARY KEY CHECK(singleton));
INSERT INTO index_writer VALUES (true);
