//! SQLite primitives for local and server indexes.

mod backup;
mod db;
mod migrations;

pub use backup::backup;
pub use db::open;
pub use migrations::{migrate, schema_version};

mod hybrid;
mod rrf;
mod vector;

pub use hybrid::{
    HYBRID_SCHEMA, HybridIndex, IndexItem, ItemKey, ItemScope, ItemVector, SearchFilter, SearchHit,
};
pub use rrf::{FusedHit, fuse_rrf};
pub use vector::EmbeddingNamespace;
