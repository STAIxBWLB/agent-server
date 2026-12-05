use crate::PrivacyTier;

pub const VMEM_ENRICH: &str = "vmem_enrich";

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
