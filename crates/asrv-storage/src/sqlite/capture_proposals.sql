CREATE TABLE distill_jobs (
    job_id INTEGER PRIMARY KEY REFERENCES jobs(id) ON DELETE CASCADE,
    capture TEXT CHECK (capture IS NULL OR json_valid(capture))
) STRICT;
CREATE TABLE capture_sources (
    job_id INTEGER NOT NULL REFERENCES distill_jobs(job_id) ON DELETE CASCADE,
    project_id TEXT NOT NULL,
    source_id TEXT NOT NULL,
    sha256 TEXT NOT NULL,
    PRIMARY KEY (job_id, source_id)
) STRICT;
CREATE INDEX capture_source_binding ON capture_sources(project_id, source_id, sha256);
DROP VIEW current_proposals;
CREATE VIEW current_proposals AS
SELECT p.*, CASE WHEN p.status IN ('pending', 'pulled') AND (unixepoch(json_extract(p.draft, '$.producer.createdAt')) <= unixepoch('now') - 2592000
OR EXISTS (
    SELECT 1 FROM proposal_sources s
    WHERE s.proposal_id = p.id AND CASE p.target
    WHEN 'vmem' THEN NOT EXISTS (
        SELECT 1 FROM vmem_notes n
        WHERE n.vault_id = p.scope_id AND n.stem = s.source_id AND (n.content_sha256 = s.sha256 OR (
            json_extract(p.draft, '$.kind') = 'infer-link'
            AND json_extract(p.draft, '$.payload.target') = s.source_id
            AND json_extract(p.draft, '$.payload.path') IS NOT ('notes/' || s.source_id || '.md')
        ))
    )
    ELSE CASE WHEN length(s.source_id)=64 THEN NOT EXISTS (
        SELECT 1 FROM capture_sources c
        WHERE c.project_id=p.scope_id AND c.source_id=s.source_id AND c.sha256=s.sha256
    ) ELSE NOT EXISTS (
        SELECT 1 FROM amem_entries n
        WHERE n.project_id = p.scope_id AND n.entry_id = s.source_id AND n.content_sha256 = s.sha256
    ) END END
)) THEN 'stale' ELSE p.status END AS current_status
FROM proposals p;
