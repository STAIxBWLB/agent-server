use crate::IndexItem;

pub struct VmemIngest<'a> {
    pub machine_id: &'a str,
    pub vault_id: &'a str,
    pub revision: u64,
    pub fingerprint: [u8; 32],
    pub items: &'a [IndexItem<'a>],
    pub manifest: Option<&'a [String]>,
    pub remove: &'a [String],
}

#[derive(Debug)]
pub struct IngestRevisionConflict;

impl std::fmt::Display for IngestRevisionConflict {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("the revision already has a different vmem bundle")
    }
}

impl std::error::Error for IngestRevisionConflict {}

#[derive(Default)]
pub struct IngestReport {
    pub uploaded: usize,
    pub deduped: usize,
    pub queued_embeddings: usize,
    pub blocked_purged: usize,
}

pub struct IngestCursor {
    pub stream: String,
    pub scope_id: String,
    pub revision: u64,
}

pub struct SearchDetails {
    pub machine_id: String,
    pub snippet: String,
}

pub struct VectorDelta {
    pub cursor: i64,
    pub stem: String,
    pub expected_sha: String,
    pub model: String,
    pub version: String,
    pub dimensions: u32,
    pub bytes: Vec<u8>,
    pub created_at: Option<i64>,
    pub upstream_model: Option<String>,
}

pub fn valid_vmem_stem(stem: &str) -> bool {
    !stem.is_empty()
        && stem.len() <= 1024
        && !stem.starts_with('.')
        && !stem.contains(['/', '\\'])
        && !stem.chars().any(char::is_control)
}
