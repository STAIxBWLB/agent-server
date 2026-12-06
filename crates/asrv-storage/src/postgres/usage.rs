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
        "INSERT INTO llm_usage(job_id,task_class,provider,model,prompt_tokens,completion_tokens,latency_ms,status,recorded_at)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)",
        &[&entry.job_id,&entry.task_class.as_str(),&entry.provider,&entry.model,&entry.prompt_tokens.map(i64::from),
          &entry.completion_tokens.map(i64::from),&i64::from(entry.latency_ms),&entry.status.as_str(),&entry.recorded_at],
    )?;
    Ok(())
}

pub(super) fn list(client: &mut Client, job: i64) -> Result<Vec<LlmUsage>> {
    client.query("SELECT task_class,provider,model,prompt_tokens,completion_tokens,latency_ms,status,recorded_at FROM llm_usage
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
            recorded_at:row.get(7),
        })
    }).collect()
}

pub(super) fn tokens_for_month(client: &mut Client, provider: &str, now: i64) -> Result<u64> {
    let (start, end) = crate::llm::utc_month(now)?;
    let total: i64 = client.query_one(
        "SELECT coalesce(sum(coalesce(prompt_tokens,0)+coalesce(completion_tokens,0)),0)::bigint
         FROM llm_usage WHERE provider=$1 AND recorded_at>=$2 AND recorded_at<$3",
        &[&provider, &start, &end],
    )?.get(0);
    Ok(u64::try_from(total)?)
}
