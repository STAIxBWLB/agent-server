use std::collections::BTreeSet;

use asrv_index::cjk;
use sha2::{Digest, Sha256};

use super::*;

/// The document, verification text and exact tokens all derive from the same prefix.
pub(super) struct Document {
    pub grams: String,
    pub text: String,
    pub exact: String,
}

pub(super) fn document(prefix: &str) -> Document {
    let text = cjk::normalize(prefix).into_owned();
    let grams = distinct_grams(cjk::runs(&text)).join(" ");
    let mut exact = String::from(" ");
    for token in cjk::exact_runs(&text).collect::<BTreeSet<_>>() {
        exact.push_str(token);
        exact.push(' ');
    }
    Document { grams, text, exact }
}

/// ASCII lexemes keep PostgreSQL's tokenizer from splitting mixed-script pairs.
/// A digest collision can only admit an extra candidate, which substring verification rejects.
pub(super) fn distinct_grams<'a>(runs: impl IntoIterator<Item = &'a str>) -> Vec<String> {
    runs.into_iter()
        .flat_map(cjk::bigrams)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .map(|[first, second]| {
            let mut left = [0; 4];
            let mut right = [0; 4];
            let mut digest = Sha256::new();
            digest.update(first.encode_utf8(&mut left).as_bytes());
            digest.update(second.encode_utf8(&mut right).as_bytes());
            let digest = digest.finalize();
            let key = u64::from_be_bytes(digest[..8].try_into().expect("digest prefix"));
            format!("g{key:016x}")
        })
        .collect()
}

pub(super) fn backfill(tx: &mut Transaction<'_>) -> Result<()> {
    let mut cursor = i64::MIN;
    loop {
        let rows = tx.query(
            "SELECT id,body FROM items WHERE id>$1 ORDER BY id LIMIT 16",
            &[&cursor],
        )?;
        if rows.is_empty() {
            return Ok(());
        }
        for row in rows {
            cursor = row.get(0);
            let body = String::from_utf8(row.get(1))?;
            let cjk = document(&ingest::lexical_document(&body));
            tx.execute(
                "UPDATE items SET cjk_document=strip(to_tsvector('simple',$1)),
                   cjk_text=$2,cjk_exact=$3 WHERE id=$4",
                &[&cjk.grams, &cjk.text, &cjk.exact, &cursor],
            )?;
        }
    }
}
