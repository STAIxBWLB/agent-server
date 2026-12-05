use asrv_index::DropCounts;
use serde::{Deserialize, Serialize};

use crate::ProposalTarget;

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct IndexDelete {
    pub target: ProposalTarget,
    pub scope: String,
    pub item_id: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AmemReconcileScope {
    pub machine_id: String,
    pub project_id: String,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AmemReconcile {
    pub machine_id: String,
    pub project_id: String,
    pub barrier: i64,
    pub entry_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub screened_entry_ids: Vec<String>,
}

#[derive(Default)]
pub struct RescreenReport {
    pub removed: usize,
    pub drops: DropCounts,
}

#[derive(Debug)]
pub struct ReconcileConflict;

impl std::fmt::Display for ReconcileConflict {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("amem reconciliation was superseded")
    }
}

impl std::error::Error for ReconcileConflict {}
