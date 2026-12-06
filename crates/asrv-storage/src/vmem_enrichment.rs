use crate::PrivacyTier;

pub const VMEM_ENRICH: &str = "vmem_enrich";
/// Total attempts per revision and recipe before a retryable dead letter stays terminal.
pub const MAX_TOTAL_ATTEMPTS: u32 = 30;

pub struct VmemEnrichmentRecipe<'a> {
    pub fingerprint: &'a str,
}

pub struct VmemEnrichmentInput {
    pub recipe: String,
    pub vault: String,
    pub stem: String,
    pub sha256: String,
    pub body: String,
    pub privacy_tier: PrivacyTier,
}
