//! SQLite primitives for local and server indexes.

pub mod cjk;
pub use cjk::CJK_LEXICAL_SCHEMA;

mod backup;
mod db;
mod migrations;

pub use backup::{backup, backup_read_only};
pub use db::{open, open_with_migrations};
pub use migrations::{MigrationError, SchemaTooNew, migrate, schema_version};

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
    DropCounts, ScreenItem, ScreenOutcome, ScreenPolicy, ScreenPolicyError, contains_pii,
    screen_identifier, screen_item,
};

pub mod lineage;
