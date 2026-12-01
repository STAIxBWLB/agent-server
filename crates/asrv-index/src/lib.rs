//! SQLite primitives for local and server indexes.

mod backup;
mod db;
mod migrations;

pub use backup::backup;
pub use db::open;
pub use migrations::{migrate, schema_version};

mod error;
mod hybrid;
mod rrf;
mod vector;

pub use error::IndexError;
pub use hybrid::{
    HYBRID_SCHEMA, HybridIndex, IndexItem, ItemKey, ItemScope, ItemVector, PrivacyTier, PutReport,
    SearchFilter, SearchHit,
};
pub use rrf::{FusedHit, fuse_rrf};
pub use vector::EmbeddingNamespace;

mod screen;

pub use screen::{
    DropCounts, ScreenItem, ScreenOutcome, ScreenPolicy, ScreenPolicyError, screen_item,
};
