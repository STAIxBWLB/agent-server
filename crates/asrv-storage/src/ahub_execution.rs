//! Execution evidence rows of the opt-in `asrv.ahub-execution/v1` contract.
//!
//! A row has two identities, each unique on its own: the observation (project, epoch and
//! offset) and the attempt it reports on (`attempt_sha256`). The canonical row carries
//! both, so an equal `content_sha256` is the same row and anything else that shares an
//! identity is a conflict. Cursors live in `ahub_cursors` under `ahub-execution:<project>`,
//! which no `ahub:<project>` source can spell.

use crate::AhubCursorAdvance;

pub struct AhubExecution<'a> {
    pub epoch: &'a str,
    pub offset: u64,
    /// Digest of the task, goal, owner, attempt and verifier the row reports on.
    pub attempt_sha256: &'a str,
    pub content_sha256: &'a str,
    /// The canonical row as JSON.
    pub row: &'a str,
}

/// One batch of one project's rows, written together with the cursor or not at all.
pub struct AhubExecutionIngest<'a> {
    pub machine_id: &'a str,
    pub project_id: &'a str,
    pub rows: &'a [AhubExecution<'a>],
    pub cursor: Option<AhubCursorAdvance<'a>>,
}

pub fn ahub_execution_source(project_id: &str) -> String {
    format!("ahub-execution:{project_id}")
}

pub(crate) fn validate(batch: &AhubExecutionIngest<'_>) -> crate::Result<()> {
    use crate::ahub::{hex, text, valid_cursor};
    let ok = text(batch.machine_id)
        && text(batch.project_id)
        && batch.rows.iter().all(|row| {
            hex(row.epoch, 32)
                && row.offset <= i64::MAX as u64
                && hex(row.attempt_sha256, 64)
                && hex(row.content_sha256, 64)
        })
        && batch.cursor.as_ref().is_none_or(valid_cursor);
    if ok {
        Ok(())
    } else {
        Err(asrv_index::IndexError::Invalid("invalid ahub execution batch").into())
    }
}
