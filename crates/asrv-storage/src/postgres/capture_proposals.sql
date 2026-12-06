CREATE TABLE distill_jobs (
    job_id bigint PRIMARY KEY REFERENCES jobs(id) ON DELETE CASCADE,
    capture text CHECK (capture IS NULL OR jsonb_typeof(capture::jsonb)='object')
);
CREATE TABLE capture_sources (
    job_id bigint NOT NULL REFERENCES distill_jobs(job_id) ON DELETE CASCADE,
    project_id text NOT NULL,
    source_id text NOT NULL,
    sha256 text NOT NULL,
    PRIMARY KEY (job_id, source_id)
);
CREATE INDEX capture_source_binding ON capture_sources(project_id, source_id, sha256);
CREATE OR REPLACE VIEW current_proposals AS
SELECT p.*, CASE WHEN p.status IN ('pending','pulled') AND ((p.draft::jsonb->'producer'->>'createdAt')::timestamptz <= statement_timestamp() - interval '720 hours'
OR EXISTS(
    SELECT 1 FROM proposal_sources s WHERE s.proposal_id=p.id
    AND CASE WHEN p.target='amem' AND length(s.source_id)=64 THEN NOT EXISTS (
        SELECT 1 FROM capture_sources c
        WHERE c.project_id=p.scope_id AND c.source_id=s.source_id AND c.sha256=s.sha
    ) ELSE NOT EXISTS (SELECT 1 FROM items i
        WHERE i.kind=p.target AND i.scope_id=p.scope_id AND i.item_id=s.source_id AND (
          i.content_sha256=s.sha OR (
            p.draft::jsonb->>'kind' = 'infer-link'
            AND p.draft::jsonb->'payload'->>'target' = s.source_id
            AND p.draft::jsonb->'payload'->>'path' IS DISTINCT FROM ('notes/' || s.source_id || '.md')
          )
        )) END
)) THEN 'stale' ELSE p.status END AS current_status FROM proposals p;
