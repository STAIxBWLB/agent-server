use std::{error::Error, fmt};

use crate::ItemKey;

pub(crate) type Result<T> = std::result::Result<T, IndexError>;

#[derive(Debug)]
pub enum IndexError {
    Invalid(&'static str),
    Conflict(ItemKey),
    Corrupt(&'static str),
    Sqlite(rusqlite::Error),
}

impl fmt::Display for IndexError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invalid(reason) => write!(formatter, "invalid index input: {reason}"),
            Self::Conflict(_) => {
                formatter.write_str("entry ID already exists with different attribution or content")
            }
            Self::Corrupt(reason) => write!(formatter, "invalid stored index data: {reason}"),
            Self::Sqlite(_) => formatter.write_str("SQLite index operation failed"),
        }
    }
}

impl Error for IndexError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Sqlite(error) => Some(error),
            _ => None,
        }
    }
}

impl From<rusqlite::Error> for IndexError {
    fn from(error: rusqlite::Error) -> Self {
        Self::Sqlite(error)
    }
}
