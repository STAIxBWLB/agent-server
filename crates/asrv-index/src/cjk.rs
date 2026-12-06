use std::{borrow::Cow, sync::LazyLock};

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

/// Canonical text shared by query runs and document grams.
pub fn normalize(text: &str) -> Cow<'_, str> {
    ComposingNormalizer::new_nfc().normalize(text)
}

/// Find contiguous CJK runs of at least two characters in NFC text.
pub fn runs(text: &str) -> impl Iterator<Item = &str> {
    RUN.find_iter(text).map(|matched| matched.as_str())
}

/// Produce adjacent character pairs from one CJK run.
pub fn bigrams(run: &str) -> impl Iterator<Item = [char; 2]> {
    run.chars().zip(run.chars().skip(1)).map(|(a, b)| [a, b])
}

/// Find whole lexical tokens consisting of one CJK run in NFC text.
pub fn exact_runs(text: &str) -> impl Iterator<Item = &str> {
    LETTERS_DIGITS
        .find_iter(text)
        .map(|matched| matched.as_str())
        .filter(|token| TERM.is_match(token))
}

pub(crate) fn append_bigrams(output: &mut String, text: &str) {
    for (index, gram) in bigrams(text).enumerate() {
        if index > 0 {
            output.push(' ');
        }
        output.extend(gram);
    }
}

/// SQLite positional document with an indexed separator between source runs.
pub fn grams(body: &str) -> String {
    let canonical = normalize(body);
    let mut result = String::new();
    for run in runs(&canonical) {
        append_bigrams(&mut result, run);
        result.push_str(" 0 ");
    }
    result
}

pub(crate) fn quote(term: &str) -> String {
    format!("\"{}\"", term.replace('"', "\"\""))
}

/// Original non-CJK query terms and NFC-normalized CJK runs.
pub struct SearchTerms {
    pub tokens: Vec<String>,
    pub runs: Vec<String>,
}

/// Preserve whitespace-delimited query terms, classifying standalone CJK words.
pub fn split_terms(query: &str) -> SearchTerms {
    let mut terms = SearchTerms {
        tokens: Vec::new(),
        runs: Vec::new(),
    };
    for word in query.split_whitespace() {
        let canonical = normalize(word);
        let mut parts = LETTERS_DIGITS.find_iter(&canonical);
        if let Some(run) = parts.next()
            && parts.next().is_none()
            && TERM.is_match(run.as_str())
        {
            terms.runs.push(run.as_str().to_owned());
        } else {
            terms.tokens.push(word.to_owned());
        }
    }
    terms
}
