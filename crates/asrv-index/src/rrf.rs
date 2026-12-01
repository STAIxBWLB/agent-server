use std::collections::BTreeMap;

use crate::{ItemKey, SearchHit};

const RRF_K: f64 = 60.0;

#[derive(Debug, PartialEq)]
pub struct FusedHit {
    pub key: ItemKey,
    pub score: f64,
    pub lexical_rank: Option<usize>,
    pub vector_rank: Option<usize>,
}

/// Fuse the rank order of the two result lists with k=60 and one-based ranks.
pub fn fuse_rrf(lexical: &[SearchHit], vector: &[SearchHit]) -> Vec<FusedHit> {
    let mut scores = BTreeMap::new();
    for (is_lexical, hits) in [(true, lexical), (false, vector)] {
        for (offset, hit) in hits.iter().enumerate() {
            let entry = scores.entry(&hit.key).or_insert_with(|| FusedHit {
                key: hit.key.clone(),
                score: 0.0,
                lexical_rank: None,
                vector_rank: None,
            });
            let rank = if is_lexical {
                &mut entry.lexical_rank
            } else {
                &mut entry.vector_rank
            };
            if rank.is_none() {
                *rank = Some(offset + 1);
                entry.score += 1.0 / (RRF_K + (offset + 1) as f64);
            }
        }
    }
    let mut hits: Vec<_> = scores.into_values().collect();
    hits.sort_by(|a, b| b.score.total_cmp(&a.score).then_with(|| a.key.cmp(&b.key)));
    hits
}
