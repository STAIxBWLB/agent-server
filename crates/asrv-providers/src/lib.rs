mod embedding;
mod transport;

pub use embedding::{
    EmbedItem, EmbedOutcome, EmbeddingConfig, EmbeddingInput, EmbeddingProvider, ItemFailure,
    ProviderConfig, ProviderError,
};

mod decider;
mod frame;
mod llm;

pub use decider::{DeciderAdapter, PairRelation, Triage};
pub use llm::{
    GeneratedArtifact, GeneratedItem, Generation, LlmConfig, LlmInput, LlmProvider,
    LlmProviderConfig, LlmProviderPair, structured_prompt,
};
