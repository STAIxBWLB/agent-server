CREATE OR REPLACE VIEW current_proposals AS
SELECT p.*, CASE WHEN p.status IN ('pending','pulled') AND ((p.draft::jsonb->'producer'->>'createdAt')::timestamptz <= statement_timestamp() - interval '720 hours'
OR EXISTS(
    SELECT 1 FROM proposal_sources s WHERE s.proposal_id=p.id
    AND NOT EXISTS (SELECT 1 FROM items i
        WHERE i.kind=p.target AND i.scope_id=p.scope_id AND i.item_id=s.source_id AND (
          i.content_sha256=s.sha OR (
            p.draft::jsonb->>'kind' = 'infer-link'
            AND p.draft::jsonb->'payload'->>'target' = s.source_id
            AND p.draft::jsonb->'payload'->>'path' IS DISTINCT FROM ('notes/' || s.source_id || '.md')
          )
        ))
)) THEN 'stale' ELSE p.status END AS current_status FROM proposals p;
