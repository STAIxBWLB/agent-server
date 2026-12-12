CREATE TABLE skill_candidate_jobs (
    job_id bigint PRIMARY KEY REFERENCES jobs ON DELETE CASCADE,
    group_scopes text NOT NULL,
    group_sha256 text NOT NULL CHECK(length(group_sha256)=64),
    seed_ref text NOT NULL,
    cluster_sha256 text NOT NULL CHECK(length(cluster_sha256)=64),
    recipe text NOT NULL CHECK(length(recipe)=64)
);
CREATE INDEX skill_candidate_jobs_cluster ON skill_candidate_jobs(group_sha256,seed_ref,recipe);
CREATE TABLE skill_candidates (
    candidate_id text PRIMARY KEY CHECK(length(candidate_id)=64),
    origin text NOT NULL CHECK(origin='model-derived'),
    producer text NOT NULL,
    group_scopes text NOT NULL,
    group_sha256 text NOT NULL CHECK(length(group_sha256)=64),
    seed_ref text NOT NULL,
    recipe text NOT NULL CHECK(length(recipe)=64),
    kind text NOT NULL CHECK(kind IN ('skill','rule')),
    draft text NOT NULL CHECK(length(draft)>0 AND length(draft)<=16384),
    sources text NOT NULL,
    privacy_tier text NOT NULL CHECK(privacy_tier IN ('standard','private','pii')),
    status text NOT NULL CHECK(status IN ('pending','accepted','rejected')),
    created_at bigint NOT NULL,
    decided_at bigint,
    UNIQUE(group_sha256,seed_ref,recipe)
);
CREATE INDEX skill_candidates_status_created ON skill_candidates(status,created_at DESC,candidate_id);
