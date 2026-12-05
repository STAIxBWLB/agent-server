use asrv_index::PrivacyTier;

pub const AMEM_HYGIENE: &str = "amem_hygiene";

#[derive(Default)]
pub struct HygieneScan {
    pub next_after: i64,
    pub skipped_missing_time: usize,
}

pub struct HygienePair {
    pub recipe: String,
    pub project: String,
    pub entries: [HygieneEntry; 2],
}

pub struct HygieneEntry {
    pub id: String,
    pub sha: String,
    pub authored_at: String,
    pub tier: PrivacyTier,
    pub body: String,
}
