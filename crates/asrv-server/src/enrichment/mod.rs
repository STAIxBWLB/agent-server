pub(crate) mod amem_hygiene;
pub(crate) mod vmem_enrich;

use time::{OffsetDateTime, format_description::well_known::Rfc3339};

pub(crate) fn creation_timestamp(now: i64) -> Result<String, crate::ServerError> {
    let time = OffsetDateTime::from_unix_timestamp(now).map_err(|_| crate::ServerError::Clock)?;
    let utc = time
        .format(&Rfc3339)
        .map_err(|_| crate::ServerError::Clock)?;
    let seconds = utc.strip_suffix('Z').ok_or(crate::ServerError::Clock)?;
    Ok(format!("{seconds}.000Z"))
}
