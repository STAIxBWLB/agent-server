//! Canonical projections: both engines use the same column order. SQLite's
//! separate item IDs are mapped to one positive PostgreSQL surrogate space.

pub(super) const ITEM_IDS: &str = "
WITH indexed_items AS (
    SELECT id AS old_id, 'amem' AS kind, project_id AS scope_id, entry_id AS item_id,
           machine_id, session_id, authored_at, content_sha256, privacy_tier, inserted_at_seq, -id AS fts_id,
           kind AS note_kind, task AS note_task
    FROM amem_entries
    UNION ALL
    SELECT id,'vmem',vault_id,stem,machine_id,NULL,NULL,content_sha256,privacy_tier,0,id,NULL,NULL FROM vmem_notes
), item_ids AS (
    SELECT row_number() OVER (ORDER BY kind,old_id) AS id, * FROM indexed_items
), dropped_stages AS (
    SELECT s.namespace_id,s.job_id FROM embedding_stages s
    WHERE NOT EXISTS(SELECT 1 FROM embedding_namespaces n WHERE n.id=s.namespace_id)
)
";

use crate::migrate::Table;

/// Schemas before 24 have no amem `kind` and `task` columns.
pub(super) fn item_ids(schema: u32) -> std::borrow::Cow<'static, str> {
    if schema >= 24 {
        ITEM_IDS.into()
    } else {
        ITEM_IDS
            .replace(
                "kind AS note_kind, task AS note_task",
                "NULL AS note_kind, NULL AS note_task",
            )
            .into()
    }
}

#[derive(Clone, Copy)]
pub(crate) struct Projection {
    pub table: Table,
    pub query: &'static str,
}

macro_rules! table {
    ($name:literal, $columns:literal, $query:literal) => {
        table!($name, $columns, $query, false)
    };
    ($name:literal, $columns:literal, $query:literal, identity) => {
        table!($name, $columns, $query, true)
    };
    ($name:literal, $columns:literal, $query:literal, $identity:literal) => {
        Projection {
            table: Table {
                name: $name,
                columns: $columns,
                identity: $identity,
            },
            query: $query,
        }
    };
}

pub(crate) const PROJECTIONS: &[Projection] = &[
    table!("machines","machine_id,last_seen_at","SELECT machine_id,last_seen_at FROM machines"),
    table!("cursors","machine_id,stream,scope_id,position","SELECT machine_id,stream,scope_id,position FROM cursors"),
    table!("fingerprints","machine_id,scope_id,digest","SELECT machine_id,vault_id,fingerprint FROM vmem_bundle_fingerprints"),
    table!("items","id,kind,scope_id,item_id,machine_id,session_id,authored_at,content_sha256,privacy_tier,inserted_at_seq,note_kind,note_task,body",
        "SELECT i.id,i.kind,i.scope_id,i.item_id,i.machine_id,i.session_id,i.authored_at,i.content_sha256,i.privacy_tier,
                i.inserted_at_seq,i.note_kind,i.note_task,CAST(f.body AS BLOB)
         FROM item_ids i LEFT JOIN fts_items f ON f.rowid=i.fts_id",identity),
    table!("jobs","id,dedupe_key,kind,state,available_at,leased_until,attempts,max_attempts,error_class",
        "SELECT j.id,j.dedupe_key,j.kind,j.state,j.available_at,j.leased_until,j.attempts,j.max_attempts,
                coalesce(j.enrichment_error_class,j.error_class)
         FROM jobs j WHERE j.id NOT IN(SELECT job_id FROM dropped_stages)",identity),
    table!("namespaces","id,model,version,dimensions","SELECT id,model,version,dimensions FROM embedding_namespaces"),
    table!("vectors","namespace_id,dimensions,item_id,content_sha256,embedding",
            "SELECT v.namespace_id,n.dimensions,i.id,v.content_sha256,v.vector FROM item_vectors v
             JOIN embedding_namespaces n ON n.id=v.namespace_id
             LEFT JOIN item_ids i ON i.kind=v.kind AND i.scope_id=v.scope_id AND i.item_id=v.item_id"),
    table!("stages","namespace_id,provider,on_prem,job_id,upstream_model,dimensions",
        "SELECT s.namespace_id,s.provider,s.on_prem,s.job_id,s.upstream_model,n.dimensions
         FROM embedding_stages s JOIN embedding_namespaces n ON n.id=s.namespace_id"),
    table!("active_namespace","singleton,namespace_id","SELECT singleton,namespace_id FROM active_embedding_namespace"),
    table!("pending","namespace_id,item_id",
        "SELECT p.namespace_id,i.id FROM embedding_pending p
         LEFT JOIN item_ids i ON i.kind=p.kind AND i.old_id=p.source_id
         WHERE p.namespace_id NOT IN(SELECT namespace_id FROM dropped_stages)"),
    table!("outcomes","namespace_id,item_id,content_sha256,status",
        "SELECT o.namespace_id,i.id,o.content_sha256,o.status FROM embedding_outcomes o
         LEFT JOIN item_ids i ON i.kind=o.kind AND i.scope_id=o.scope_id AND i.item_id=o.item_id
         WHERE o.namespace_id NOT IN(SELECT namespace_id FROM dropped_stages)"),
    table!("deltas","sequence,namespace_id,item_id,content_sha256,created_at,upstream_model",
        "SELECT d.sequence,d.namespace_id,i.id,d.content_sha256,d.created_at,d.upstream_model
         FROM vector_deltas d LEFT JOIN item_ids i ON i.kind='vmem' AND i.scope_id=d.vault_id AND i.item_id=d.stem",identity),
    table!("reconciliations","machine_id,project_id,barrier,finished",
        "SELECT machine_id,project_id,barrier,finished FROM amem_reconciliations"),
    table!("purged_fingerprints","fingerprint","SELECT fingerprint FROM index_purged_revisions"),
    table!("proposals","id,target,scope_id,status,draft,receipt",
        "SELECT id,target,scope_id,status,draft,local_receipt_id FROM proposals",identity),
    table!("distill_jobs","job_id,capture","SELECT job_id,capture FROM distill_jobs"),
    table!("capture_sources","job_id,project_id,source_id,sha256",
        "SELECT job_id,project_id,source_id,sha256 FROM capture_sources"),
    table!("proposal_sources","proposal_id,source_id,sha","SELECT proposal_id,source_id,sha256 FROM proposal_sources"),
    table!("llm_usage","id,job_id,task_class,provider,model,prompt_tokens,completion_tokens,latency_ms,status,recorded_at",
        "SELECT id,job_id,task_class,provider,model,prompt_tokens,completion_tokens,latency_ms,status,recorded_at FROM llm_usage_log",identity),
    table!("vmem_enrichment_jobs","job_id,recipe,item_id,sha,tier",
        "SELECT e.job_id,e.recipe,i.id,e.content_sha256,e.privacy_tier FROM vmem_enrichment_jobs e
         LEFT JOIN item_ids i ON i.kind='vmem' AND i.scope_id=e.vault_id AND i.item_id=e.stem"),
    table!("amem_hygiene_jobs","job_id,recipe,namespace_id,project_id,left_item,right_item,left_sha,right_sha,left_tier,right_tier",
        "SELECT h.job_id,h.recipe,h.namespace_id,h.project_id,a.id,b.id,h.left_sha,h.right_sha,h.left_tier,h.right_tier
         FROM amem_hygiene_jobs h LEFT JOIN item_ids a ON a.kind='amem' AND a.item_id=h.left_id
         LEFT JOIN item_ids b ON b.kind='amem' AND b.item_id=h.right_id"),
    table!("lineage_nodes","id,ref,scope","SELECT id,ref,scope FROM lineage_nodes",identity),
    table!("lineage_edges","src,dst","SELECT src,dst FROM lineage_edges"),
    table!("vault_owners","vault_id,machine_id","SELECT vault_id,machine_id FROM vault_owners"),
    table!("vault_takeovers","id,vault_id,previous_machine_id,machine_id,changed_at",
        "SELECT id,vault_id,previous_machine_id,machine_id,changed_at FROM vault_takeovers",identity),
    table!("arev_reviews","project_id,packet_id,head_sha,record_id,machine_id,pr,verdict,at,content_sha256,row,ingested_at",
        "SELECT project_id,packet_id,head_sha,record_id,machine_id,pr,verdict,at,content_sha256,row,ingested_at FROM arev_reviews"),
    table!("arev_resolutions","project_id,finding_id,head_sha,at,machine_id,disposition,pr,content_sha256,row,ingested_at",
        "SELECT project_id,finding_id,head_sha,at,machine_id,disposition,pr,content_sha256,row,ingested_at FROM arev_resolutions"),
    table!("arev_descriptor_vectors","namespace_id,descriptor_sha256,vector",
        "SELECT namespace_id,descriptor_sha256,vector FROM arev_descriptor_vectors"),
    table!("skill_candidate_jobs","job_id,group_scopes,group_sha256,seed_ref,cluster_sha256,recipe",
        "SELECT job_id,group_scopes,group_sha256,seed_ref,cluster_sha256,recipe FROM skill_candidate_jobs"),
    table!("skill_candidates","candidate_id,origin,producer,group_scopes,group_sha256,seed_ref,recipe,kind,draft,sources,privacy_tier,status,created_at,decided_at",
        "SELECT candidate_id,origin,producer,group_scopes,group_sha256,seed_ref,recipe,kind,draft,sources,privacy_tier,status,created_at,decided_at FROM skill_candidates"),
    table!("arev_cursors","machine_id,source,cursor,updated_at","SELECT machine_id,source,cursor,updated_at FROM arev_cursors"),
    table!("adec_shadow_rows","machine_id,shadow_id,project_id,kind,at,pii,subject_id,choice,effort,margin,abstain,fallback_applied,proposal_sha256,row,outcome_label,outcome_at,outcome_sha256,ingested_at",
        "SELECT machine_id,shadow_id,project_id,kind,at,pii,subject_id,choice,effort,margin,abstain,fallback_applied,proposal_sha256,row,outcome_label,outcome_at,outcome_sha256,ingested_at FROM adec_shadow_rows"),
    table!("adec_cursors","machine_id,source,cursor,updated_at","SELECT machine_id,source,cursor,updated_at FROM adec_cursors"),
    table!("ares_links","study_id,row_type,row_key,machine_id,private,content_sha256,row,ingested_at",
        "SELECT study_id,row_type,row_key,machine_id,private,content_sha256,row,ingested_at FROM ares_links"),
    table!("ares_pending_owners","study_id,machine_id,revision","SELECT study_id,machine_id,revision FROM ares_pending_owners"),
    table!("ares_takeovers","study_id,revision,previous_machine_id,machine_id,changed_at","SELECT study_id,revision,previous_machine_id,machine_id,changed_at FROM ares_takeovers"),
    table!("room_store_marker","id,created_at","SELECT id,created_at FROM room_store_marker"),
    table!("ares_cursors","machine_id,source,study_id,cursor,revision,updated_at","SELECT machine_id,source,study_id,cursor,revision,updated_at FROM ares_cursors"),
    table!("ahub_events","project_id,epoch,byte_offset,machine_id,at,kind,task_id,turn_id,pii,private,content_sha256,row,ingested_at",
        "SELECT project_id,epoch,byte_offset,machine_id,at,kind,task_id,turn_id,pii,private,content_sha256,row,ingested_at FROM ahub_events"),
    table!("ahub_losses","project_id,machine_id,epoch,from_offset,to_offset",
        "SELECT project_id,machine_id,epoch,from_offset,to_offset FROM ahub_losses"),
    table!("ahub_executions","project_id,epoch,byte_offset,machine_id,attempt_sha256,content_sha256,row,ingested_at",
        "SELECT project_id,epoch,byte_offset,machine_id,attempt_sha256,content_sha256,row,ingested_at FROM ahub_executions"),
    table!("ahub_cursors","machine_id,source,cursor,updated_at","SELECT machine_id,source,cursor,updated_at FROM ahub_cursors"),
];

pub(super) const SOURCE_TABLES: &[&str] = &[
    "machines",
    "cursors",
    "vmem_bundle_fingerprints",
    "amem_entries",
    "vmem_notes",
    "jobs",
    "embedding_namespaces",
    "item_vectors",
    "embedding_stages",
    "active_embedding_namespace",
    "embedding_pending",
    "embedding_outcomes",
    "vector_deltas",
    "amem_reconciliations",
    "index_purged_revisions",
    "proposals",
    "distill_jobs",
    "capture_sources",
    "proposal_sources",
    "llm_usage_log",
    "vmem_enrichment_jobs",
    "amem_hygiene_jobs",
    "lineage_nodes",
    "lineage_edges",
    "vault_owners",
    "vault_takeovers",
    "arev_reviews",
    "arev_resolutions",
    "arev_descriptor_vectors",
    "skill_candidate_jobs",
    "skill_candidates",
    "arev_cursors",
    "adec_shadow_rows",
    "adec_dataset_revisions",
    "adec_cursors",
    "ares_links",
    "ares_pending_owners",
    "ares_takeovers",
    "ares_cursors",
    "room_store_marker",
    "ahub_events",
    "ahub_losses",
    "ahub_executions",
    "ahub_cursors",
    "index_sequence",
    "sqlite_sequence",
    "fts_items",
    "fts_cjk",
];
