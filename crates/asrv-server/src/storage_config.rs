use std::{
    fs::File,
    io::{self, Read},
    path::Path,
    sync::Arc,
};

use asrv_storage::{SqliteStorageBackend, StorageBackend};
use serde::Deserialize;

use crate::ServerError;

#[derive(Clone, Copy, Default, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum StorageDriver {
    #[default]
    Sqlite,
    Postgres,
}

impl StorageDriver {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Sqlite => "sqlite",
            Self::Postgres => "postgres",
        }
    }
}

#[derive(Default, Deserialize)]
struct Config {
    #[serde(default)]
    storage: Selection,
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Selection {
    #[serde(default)]
    driver: StorageDriver,
    #[cfg_attr(not(feature = "postgres"), allow(dead_code))]
    url: Option<String>,
}

fn configured_selection(data_dir: &Path) -> Result<Selection, ServerError> {
    let file = match File::open(data_dir.join("config.json")) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Selection::default()),
        Err(_) => return Err(ServerError::StorageConfig),
    };
    const MAX_CONFIG: u64 = 1024 * 1024;
    let mut bytes = Vec::new();
    file.take(MAX_CONFIG + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| ServerError::StorageConfig)?;
    if bytes.len() as u64 > MAX_CONFIG {
        return Err(ServerError::StorageConfig);
    }
    serde_json::from_slice::<Config>(&bytes)
        .map(|config| config.storage)
        .map_err(|_| ServerError::StorageConfig)
}

fn selection(data_dir: &Path) -> Result<Selection, ServerError> {
    let mut config = configured_selection(data_dir)?;
    config.driver = match std::env::var("ASRV_STORAGE_DRIVER") {
        Ok(value) if value == "sqlite" => StorageDriver::Sqlite,
        Ok(value) if value == "postgres" => StorageDriver::Postgres,
        Err(std::env::VarError::NotPresent) => config.driver,
        _ => return Err(ServerError::StorageDriverOverride),
    };
    Ok(config)
}

pub fn require_sqlite_storage(data_dir: &Path) -> Result<(), ServerError> {
    match selection(data_dir)?.driver {
        StorageDriver::Sqlite => Ok(()),
        StorageDriver::Postgres => Err(ServerError::SqliteFileRequired),
    }
}

pub(crate) fn open(
    data_dir: &Path,
) -> Result<(Arc<dyn StorageBackend>, StorageDriver), ServerError> {
    let config = selection(data_dir)?;
    let driver = config.driver;
    Ok((open_selected(data_dir, config, true)?, driver))
}

pub(crate) fn open_existing(data_dir: &Path) -> Result<Arc<dyn StorageBackend>, ServerError> {
    let config = selection(data_dir)?;
    if matches!(config.driver, StorageDriver::Sqlite) && !data_dir.join("server.db").is_file() {
        return Err(ServerError::StorageMissing);
    }
    open_selected(data_dir, config, false)
}

fn open_selected(
    data_dir: &Path,
    config: Selection,
    initialize_postgres: bool,
) -> Result<Arc<dyn StorageBackend>, ServerError> {
    match config.driver {
        StorageDriver::Sqlite => {
            let storage =
                SqliteStorageBackend::open(data_dir).map_err(ServerError::storage_open)?;
            Ok(Arc::new(storage))
        }
        StorageDriver::Postgres => postgres(config, initialize_postgres),
    }
}

#[cfg(not(feature = "postgres"))]
fn postgres(_: Selection, _: bool) -> Result<Arc<dyn StorageBackend>, ServerError> {
    Err(ServerError::PostgresFeatureRequired)
}

#[cfg(feature = "postgres")]
fn postgres(config: Selection, initialize: bool) -> Result<Arc<dyn StorageBackend>, ServerError> {
    let url = match std::env::var("ASRV_STORAGE_URL") {
        Ok(value) => Some(value),
        Err(std::env::VarError::NotPresent) => config.url,
        Err(_) => return Err(ServerError::StorageConfig),
    }
    .filter(|url| !url.trim().is_empty())
    .ok_or(ServerError::StorageUrlMissing)?;
    let password = match std::env::var_os("ASRV_STORAGE_PASSWORD_FILE") {
        Some(path) => {
            let file = File::open(path).map_err(|_| ServerError::StoragePassword)?;
            if !file
                .metadata()
                .map_err(|_| ServerError::StoragePassword)?
                .is_file()
            {
                return Err(ServerError::StoragePassword);
            }
            let mut value = String::new();
            file.take(4097)
                .read_to_string(&mut value)
                .map_err(|_| ServerError::StoragePassword)?;
            let password = value.trim_end_matches(['\r', '\n']);
            if value.len() > 4096 || password.is_empty() || password.contains('\0') {
                return Err(ServerError::StoragePassword);
            }
            Some(password.to_owned())
        }
        None => None,
    };
    use asrv_storage::PostgresStorageBackend;
    let backend = if initialize {
        PostgresStorageBackend::connect_with_password(&url, "asrv", password.as_deref())
    } else {
        PostgresStorageBackend::connect_existing(&url, "asrv", password.as_deref())
    }
    .map_err(
        |error| match error.downcast::<asrv_storage::StorageError>() {
            Ok(error) => ServerError::PostgresStorage(*error),
            Err(_) => ServerError::PostgresConnection,
        },
    )?;
    Ok(Arc::new(backend))
}
