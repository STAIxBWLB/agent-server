use std::sync::LazyLock;

use icu_normalizer::ComposingNormalizer;
use regex::Regex;
use rusqlite::{Connection, functions::FunctionFlags};

/// Append to the consumer's migration list after HYBRID_SCHEMA.
pub const CJK_LEXICAL_SCHEMA: &str = "
CREATE VIRTUAL TABLE fts_cjk USING fts5(grams);
INSERT INTO fts_cjk(rowid, grams) SELECT rowid, asrv_cjk_grams(body) FROM fts_items;
CREATE TRIGGER fts_cjk_amem_delete AFTER DELETE ON amem_entries BEGIN
    DELETE FROM fts_cjk WHERE rowid = -OLD.id;
END;
CREATE TRIGGER fts_cjk_vmem_delete AFTER DELETE ON vmem_notes BEGIN
    DELETE FROM fts_cjk WHERE rowid = OLD.id;
END;
";

const CJK: &str = r"[\p{sc=Hangul}\p{sc=Han}\p{sc=Hiragana}\p{sc=Katakana}]";
static RUN: LazyLock<Regex> = LazyLock::new(|| Regex::new(&format!("{CJK}{{2,}}")).unwrap());
static TERM: LazyLock<Regex> = LazyLock::new(|| Regex::new(&format!("^{CJK}{{2,}}$")).unwrap());
static LETTERS_DIGITS: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"[\p{L}\p{N}]+").unwrap());

pub(crate) fn register_backfill(db: &Connection) -> rusqlite::Result<()> {
    db.create_scalar_function(
        "asrv_cjk_grams",
        1,
        FunctionFlags::SQLITE_UTF8
            | FunctionFlags::SQLITE_DETERMINISTIC
            | FunctionFlags::SQLITE_DIRECTONLY,
        |context| Ok(grams(context.get_raw(0).as_str()?)),
    )
}

pub(crate) fn indexed(db: &Connection) -> rusqlite::Result<bool> {
    db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='fts_cjk')",
        [],
        |row| row.get(0),
    )
}

fn append_bigrams(output: &mut String, text: &str) {
    let mut chars = text.chars();
    let Some(mut previous) = chars.next() else {
        return;
    };
    for (index, current) in chars.enumerate() {
        if index > 0 {
            output.push(' ');
        }
        output.extend([previous, current]);
        previous = current;
    }
}

pub(crate) fn grams(body: &str) -> String {
    let canonical = ComposingNormalizer::new_nfc().normalize(body);
    let mut result = String::new();
    for run in RUN.find_iter(canonical.as_ref()) {
        append_bigrams(&mut result, run.as_str());
        // An indexed token prevents phrase matches across distinct runs.
        result.push_str(" 0 ");
    }
    result
}

pub(crate) fn quote(term: &str) -> String {
    format!("\"{}\"", term.replace('"', "\"\""))
}

pub(crate) struct SearchTerms {
    pub tokens: Vec<String>,
    pub runs: Vec<String>,
    pub exact_runs: Vec<String>,
}

pub(crate) fn split_terms(query: &str) -> SearchTerms {
    let mut terms = SearchTerms {
        tokens: Vec::new(),
        runs: Vec::new(),
        exact_runs: Vec::new(),
    };
    for word in query.split_whitespace() {
        let canonical = ComposingNormalizer::new_nfc().normalize(word);
        let mut parts = LETTERS_DIGITS.find_iter(canonical.as_ref());
        if let Some(run) = parts.next()
            && parts.next().is_none()
            && TERM.is_match(run.as_str())
        {
            let mut phrase = String::from("\"");
            append_bigrams(&mut phrase, run.as_str());
            phrase.push('"');
            terms.runs.push(phrase);
            terms.exact_runs.push(quote(run.as_str()));
        } else {
            terms.tokens.push(quote(word));
        }
    }
    terms
}
