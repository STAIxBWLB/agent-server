use asrv_index::PrivacyTier;

#[derive(Default)]
pub struct SkillMiningInputs {
    pub null_kind_count: u64,
    pub amem_failures: Vec<SkillMiningAmem>,
    pub arev_reviews: Vec<SkillMiningArevReview>,
    pub arev_resolutions: Vec<SkillMiningArevResolution>,
}

pub struct SkillMiningAmem {
    pub project: String,
    pub entry_id: String,
    pub content_sha256: String,
    pub authored_at: Option<String>,
    pub task: Option<String>,
    pub privacy_tier: PrivacyTier,
    pub body: String,
    pub vector: Option<Vec<f32>>,
}

pub struct SkillMiningArevReview {
    pub project: String,
    pub packet_id: String,
    pub pr: Option<u64>,
    pub at: String,
    pub content_sha256: String,
    pub row: String,
}

pub struct SkillMiningArevResolution {
    pub project: String,
    pub finding_id: String,
    pub head_sha: String,
    pub pr: Option<u64>,
    pub at: String,
    pub disposition: String,
    pub content_sha256: String,
}

pub struct ArevDescriptorVector {
    pub descriptor_sha256: String,
    pub vector: Vec<f32>,
}
