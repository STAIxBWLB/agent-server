use rusqlite::{Connection, params};

use crate::{LlmTaskClass, LlmUsage, LlmUsageStatus, Result};

pub(super) const SCHEMA: &str = "
CREATE TABLE llm_usage_log (
    id INTEGER PRIMARY KEY,
    job_id INTEGER NOT NULL REFERENCES jobs(id),
    task_class TEXT NOT NULL CHECK (task_class IN ('distill_session', 'amem_hygiene', 'vmem_enrich')),
    provider TEXT NOT NULL,
    model TEXT NOT NULL,
    prompt_tokens INTEGER CHECK (prompt_tokens >= 0),
    completion_tokens INTEGER CHECK (completion_tokens >= 0),
    latency_ms INTEGER NOT NULL CHECK (latency_ms >= 0),
    status TEXT NOT NULL CHECK (status IN (
        'generated', 'low_margin', 'off_prem', 'invalid_input', 'provider_error',
        'provider_model_mismatch', 'invalid_output'
    ))
) STRICT;
CREATE INDEX llm_usage_job ON llm_usage_log(job_id);
";

pub(super) fn record_usage(db: &Connection, entry: &LlmUsage) -> Result<()> {
    for value in [&entry.provider, &entry.model] {
        if value.is_empty()
            || value.len() > 512
            || !value
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"._-:/@+".contains(&byte))
        {
            return Err(std::io::Error::other("invalid LLM usage identifier").into());
        }
    }
    db.execute(
        "INSERT INTO llm_usage_log
         (job_id, task_class, provider, model, prompt_tokens, completion_tokens, latency_ms, status)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
        params![
            entry.job_id,
            entry.task_class.as_str(),
            entry.provider,
            entry.model,
            entry.prompt_tokens,
            entry.completion_tokens,
            entry.latency_ms,
            entry.status.as_str()
        ],
    )?;
    Ok(())
}

pub(super) fn usage_for_job(db: &Connection, job_id: i64) -> Result<Vec<LlmUsage>> {
    let mut statement = db.prepare(
        "SELECT task_class, provider, model, prompt_tokens, completion_tokens, latency_ms, status
         FROM llm_usage_log WHERE job_id=?1 ORDER BY id",
    )?;
    let mut rows = statement.query([job_id])?;
    let invalid = || std::io::Error::other("invalid LLM usage row");
    let mut usage = Vec::new();
    while let Some(row) = rows.next()? {
        usage.push(LlmUsage {
            job_id,
            task_class: LlmTaskClass::from_db(row.get_ref(0)?.as_str()?).ok_or_else(invalid)?,
            provider: row.get(1)?,
            model: row.get(2)?,
            prompt_tokens: row.get(3)?,
            completion_tokens: row.get(4)?,
            latency_ms: row.get(5)?,
            status: LlmUsageStatus::from_db(row.get_ref(6)?.as_str()?).ok_or_else(invalid)?,
        });
    }
    Ok(usage)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{NewJob, SqliteStorageBackend, StorageBackend};

    #[test]
    fn usage_ledger_has_only_operational_metadata() {
        let data = tempfile::tempdir().unwrap();
        let storage = SqliteStorageBackend::open(data.path()).unwrap();
        let job_id = storage
            .enqueue_job(
                NewJob {
                    dedupe_key: "fixture",
                    kind: "distill_session",
                    max_attempts: 1,
                },
                100,
            )
            .unwrap();
        let handler: &dyn StorageBackend = &storage;
        handler
            .record_llm_usage(&LlmUsage {
                job_id,
                task_class: LlmTaskClass::DistillSession,
                provider: "fixture".into(),
                model: "chat-build-2026-11".into(),
                prompt_tokens: Some(57),
                completion_tokens: Some(13),
                latency_ms: 29,
                status: LlmUsageStatus::Generated,
            })
            .unwrap();
        let db = storage.lock().unwrap();
        let mut statement = db.prepare("SELECT * FROM llm_usage_log").unwrap();
        assert_eq!(
            statement.column_names(),
            [
                "id",
                "job_id",
                "task_class",
                "provider",
                "model",
                "prompt_tokens",
                "completion_tokens",
                "latency_ms",
                "status",
            ]
        );
        let mut rows = statement.query([]).unwrap();
        let row = rows.next().unwrap().unwrap();
        assert_eq!(row.get::<_, i64>(1).unwrap(), job_id);
        assert_eq!(row.get::<_, String>(2).unwrap(), "distill_session");
        assert_eq!(row.get::<_, String>(3).unwrap(), "fixture");
        assert_eq!(row.get::<_, String>(4).unwrap(), "chat-build-2026-11");
        assert_eq!(row.get::<_, u32>(5).unwrap(), 57);
        assert_eq!(row.get::<_, u32>(6).unwrap(), 13);
        assert_eq!(row.get::<_, u32>(7).unwrap(), 29);
        assert_eq!(row.get::<_, String>(8).unwrap(), "generated");
        assert!(rows.next().unwrap().is_none());
    }
}
