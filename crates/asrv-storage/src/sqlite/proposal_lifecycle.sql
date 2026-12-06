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
    ELSE NOT EXISTS (
        SELECT 1 FROM amem_entries n
        WHERE n.project_id = p.scope_id AND n.entry_id = s.source_id AND n.content_sha256 = s.sha256
    ) END
)) THEN 'stale' ELSE p.status END AS current_status
FROM proposals p;
