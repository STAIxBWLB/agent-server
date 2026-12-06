use super::*;

pub(super) fn record(client: &mut Client, entry: &LlmUsage) -> Result<()> {
    for value in [&entry.provider, &entry.model] {
        if value.is_empty()
            || value.len() > 512
            || !value
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"._-:/@+".contains(&byte))
        {
            return Err(invalid("invalid LLM usage identifier"));
        }
    }
    client.execute(
        "INSERT INTO llm_usage(job_id,task_class,provider,model,prompt_tokens,completion_tokens,latency_ms,status)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8)",
        &[&entry.job_id,&entry.task_class.as_str(),&entry.provider,&entry.model,&entry.prompt_tokens.map(i64::from),
          &entry.completion_tokens.map(i64::from),&i64::from(entry.latency_ms),&entry.status.as_str()],
    )?;
    Ok(())
}

pub(super) fn list(client: &mut Client, job: i64) -> Result<Vec<LlmUsage>> {
    client.query("SELECT task_class,provider,model,prompt_tokens,completion_tokens,latency_ms,status FROM llm_usage
        WHERE job_id=$1 ORDER BY id",&[&job])?.into_iter().map(|row| {
        let bad_row = || IndexError::Corrupt("invalid LLM usage row");
        Ok(LlmUsage {
            job_id:job,
            task_class:LlmTaskClass::from_db(row.get(0)).ok_or_else(bad_row)?,
            provider:row.get(1),model:row.get(2),
            prompt_tokens:row.get::<_,Option<i64>>(3).map(u32::try_from).transpose()?,
            completion_tokens:row.get::<_,Option<i64>>(4).map(u32::try_from).transpose()?,
            latency_ms:u32::try_from(row.get::<_,i64>(5))?,
            status:LlmUsageStatus::from_db(row.get(6)).ok_or_else(bad_row)?,
        })
    }).collect()
}
