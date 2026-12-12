mod embedding;
mod transport;

pub use embedding::{
    EmbedItem, EmbedOutcome, EmbeddingConfig, EmbeddingInput, EmbeddingProvider, ItemFailure,
    ProviderConfig, ProviderError,
};

mod decider;
mod frame;
mod llm;

/// Maximum number of structured inputs accepted by one LLM request.
pub const MAX_LLM_INPUT_ITEMS: usize = 128;
/// Maximum combined UTF-8 text size accepted by one LLM request.
pub const MAX_LLM_INPUT_TEXT_BYTES: usize = 128 * 1024;

pub use decider::{DeciderAdapter, PairRelation, Triage};
pub use llm::{
    GeneratedArtifact, GeneratedItem, Generation, LlmConfig, LlmInput, LlmProvider,
    LlmProviderConfig, LlmProviderPair, structured_prompt,
};
