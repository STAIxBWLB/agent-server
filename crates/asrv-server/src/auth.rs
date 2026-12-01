use std::{
    fs::{self, File},
    io::{self, Read, Write},
    path::Path,
};

#[cfg(unix)]
use std::os::unix::fs::{DirBuilderExt, PermissionsExt};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use tempfile::NamedTempFile;

use crate::{ServerError, unix_seconds};

const TOKEN_HEX_LENGTH: usize = 64;

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct PrincipalRecord {
    key_id: String,
    sha256: String,
    created_at: i64,
}

pub(crate) struct Principal([u8; 32]);

pub struct CreatedToken {
    pub key_id: String,
    pub token: Option<String>,
}

impl Principal {
    pub(crate) fn load(data_dir: &Path) -> Result<Option<Self>, ServerError> {
        let path = data_dir.join("auth/principal.json");
        let file = match File::open(&path) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(_) => return Err(ServerError::PrincipalInvalid),
        };
        let meta = file.metadata().map_err(|_| ServerError::PrincipalInvalid)?;
        if !meta.is_file() || meta.len() > 1024 {
            return Err(ServerError::PrincipalInvalid);
        }
        #[cfg(unix)]
        if meta.permissions().mode() & 0o777 != 0o600 {
            return Err(ServerError::PrincipalInvalid);
        }
        let record: PrincipalRecord =
            serde_json::from_reader(file.take(1025)).map_err(|_| ServerError::PrincipalInvalid)?;
        let mut digest = [0; 32];
        if record.key_id.len() != 32
            || !record.key_id.bytes().all(|byte| byte.is_ascii_hexdigit())
            || record.created_at < 0
            || hex::decode_to_slice(record.sha256, &mut digest).is_err()
        {
            return Err(ServerError::PrincipalInvalid);
        }
        Ok(Some(Self(digest)))
    }

    pub(crate) fn matches(&self, token: &str) -> bool {
        if !valid_token(token) {
            return false;
        }
        let digest: [u8; 32] = Sha256::digest(token.as_bytes()).into();
        bool::from(self.0.ct_eq(&digest))
    }
}

fn valid_token(token: &str) -> bool {
    token.len() == TOKEN_HEX_LENGTH
        && token
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

pub fn read_token(path: &Path) -> Result<String, ServerError> {
    let file = File::open(path).map_err(|_| ServerError::TokenFileInvalid)?;
    let meta = file.metadata().map_err(|_| ServerError::TokenFileInvalid)?;
    if !meta.is_file() || meta.len() > 66 {
        return Err(ServerError::TokenFileInvalid);
    }
    let mut raw = String::new();
    file.take(67)
        .read_to_string(&mut raw)
        .map_err(|_| ServerError::TokenFileInvalid)?;
    let token = raw.trim_end_matches(['\r', '\n']);
    if !valid_token(token) || raw.len() > 66 {
        return Err(ServerError::TokenFileInvalid);
    }
    raw.truncate(TOKEN_HEX_LENGTH);
    Ok(raw)
}

pub fn create_token(data_dir: &Path, out: Option<&Path>) -> Result<CreatedToken, ServerError> {
    let auth_dir = data_dir.join("auth");
    let mut dirs = fs::DirBuilder::new();
    dirs.recursive(true);
    #[cfg(unix)]
    dirs.mode(0o700);
    dirs.create(&auth_dir)
        .map_err(|_| ServerError::PrincipalWrite)?;

    let mut token_bytes = [0; 32];
    let mut key_id_bytes = [0; 16];
    getrandom::fill(&mut token_bytes).map_err(|_| ServerError::RandomUnavailable)?;
    getrandom::fill(&mut key_id_bytes).map_err(|_| ServerError::RandomUnavailable)?;
    let token = hex::encode(token_bytes);
    let record = PrincipalRecord {
        key_id: hex::encode(key_id_bytes),
        sha256: hex::encode(Sha256::digest(token.as_bytes())),
        created_at: unix_seconds()?,
    };
    let principal_path = auth_dir.join("principal.json");
    let mut principal =
        NamedTempFile::new_in(&auth_dir).map_err(|_| ServerError::PrincipalWrite)?;
    serde_json::to_writer(principal.as_file_mut(), &record)
        .map_err(|_| ServerError::PrincipalWrite)?;
    principal
        .as_file()
        .sync_all()
        .map_err(|_| ServerError::PrincipalWrite)?;

    let output = out.map(|path| stage_token(path, &token)).transpose()?;
    principal
        .persist_noclobber(&principal_path)
        .map_err(|error| {
            if error.error.kind() == io::ErrorKind::AlreadyExists {
                ServerError::PrincipalExists
            } else {
                ServerError::PrincipalWrite
            }
        })?;

    if let (Some(output), Some(path)) = (output, out)
        && output.persist_noclobber(path).is_err()
    {
        fs::remove_file(principal_path).map_err(|_| ServerError::PrincipalWrite)?;
        return Err(ServerError::TokenWrite);
    }

    Ok(CreatedToken {
        key_id: record.key_id,
        token: out.is_none().then_some(token),
    })
}

fn stage_token(path: &Path, token: &str) -> Result<NamedTempFile, ServerError> {
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty());
    let mut file = NamedTempFile::new_in(parent.unwrap_or(Path::new(".")))
        .map_err(|_| ServerError::TokenWrite)?;
    writeln!(file, "{token}").map_err(|_| ServerError::TokenWrite)?;
    file.as_file()
        .sync_all()
        .map_err(|_| ServerError::TokenWrite)?;
    Ok(file)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn principal_stores_digest_and_token_output_is_exclusive() {
        let dir = tempfile::tempdir().unwrap();
        let output = dir.path().join("secret");
        let created = create_token(dir.path(), Some(&output)).unwrap();
        assert!(created.token.is_none());
        let token = read_token(&output).unwrap();
        let principal_path = dir.path().join("auth/principal.json");
        let record = fs::read_to_string(&principal_path).unwrap();
        assert!(!record.contains(&token));
        let principal = Principal::load(dir.path()).unwrap().unwrap();
        assert!(principal.matches(&token));
        assert!(!principal.matches(&"a".repeat(64)));
        #[cfg(unix)]
        for path in [&principal_path, &output] {
            assert_eq!(
                fs::metadata(path).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }

        let fresh_data = dir.path().join("fresh");
        assert!(matches!(
            create_token(&fresh_data, Some(&output)),
            Err(ServerError::TokenWrite)
        ));
        assert_eq!(read_token(&output).unwrap(), token);
        assert!(Principal::load(&fresh_data).unwrap().is_none());
    }
}
