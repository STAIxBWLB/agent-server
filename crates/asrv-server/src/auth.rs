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
const MAX_KEYS: usize = 128;
const MAX_REGISTRY_BYTES: u64 = 64 * 1024;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct LegacyRecord {
    key_id: String,
    sha256: String,
    created_at: i64,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct PrincipalRecord {
    key_id: String,
    label: String,
    sha256: String,
    created_at: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    machine_id: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct PrincipalFile {
    version: u8,
    keys: Vec<PrincipalRecord>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum StoredPrincipal {
    Current(PrincipalFile),
    Legacy(LegacyRecord),
}

pub(crate) struct Principal {
    records: Vec<PrincipalRecord>,
    digests: Vec<[u8; 32]>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum Authenticated {
    Owner,
    Machine(String),
    Access,
}

impl Authenticated {
    pub(crate) fn can_write_machine(&self, machine_id: &str) -> bool {
        !matches!(self, Self::Machine(bound) if bound != machine_id)
    }

    pub(crate) fn can_reconcile(&self, machine_id: &str) -> bool {
        match self {
            Self::Owner => true,
            Self::Machine(machine) => machine == machine_id,
            Self::Access => false,
        }
    }
}

pub struct CreatedToken {
    pub key_id: String,
    pub token: Option<String>,
}

impl Principal {
    pub(crate) fn load(data_dir: &Path) -> Result<Option<Self>, ServerError> {
        let path = data_dir.join("auth/principal.json");
        let meta = match fs::symlink_metadata(&path) {
            Ok(meta) => meta,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(_) => return Err(ServerError::PrincipalInvalid),
        };
        if !meta.is_file() || meta.len() > MAX_REGISTRY_BYTES {
            return Err(ServerError::PrincipalInvalid);
        }
        let file = File::open(&path).map_err(|_| ServerError::PrincipalInvalid)?;
        let meta = file.metadata().map_err(|_| ServerError::PrincipalInvalid)?;
        if !meta.is_file() || meta.len() > MAX_REGISTRY_BYTES {
            return Err(ServerError::PrincipalInvalid);
        }
        #[cfg(unix)]
        if meta.permissions().mode() & 0o777 != 0o600 {
            return Err(ServerError::PrincipalInvalid);
        }
        let mut bytes = Vec::new();
        file.take(MAX_REGISTRY_BYTES + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| ServerError::PrincipalInvalid)?;
        if bytes.len() as u64 > MAX_REGISTRY_BYTES {
            return Err(ServerError::PrincipalInvalid);
        }
        let stored: StoredPrincipal =
            serde_json::from_slice(&bytes).map_err(|_| ServerError::PrincipalInvalid)?;
        let records = match stored {
            StoredPrincipal::Current(file) if file.version == 1 && file.keys.len() <= MAX_KEYS => {
                file.keys
            }
            StoredPrincipal::Legacy(record) => vec![PrincipalRecord {
                key_id: record.key_id,
                label: "owner".into(),
                sha256: record.sha256,
                created_at: record.created_at,
                machine_id: None,
            }],
            _ => return Err(ServerError::PrincipalInvalid),
        };
        let mut digests = Vec::with_capacity(records.len());
        let mut ids = std::collections::HashSet::with_capacity(records.len());
        for record in &records {
            let mut digest = [0; 32];
            if !valid_key_id(&record.key_id)
                || !ids.insert(&record.key_id)
                || !valid_label(&record.label)
                || record.created_at < 0
                || record
                    .machine_id
                    .as_deref()
                    .is_some_and(|id| !crate::ingest::valid_id(id))
                || hex::decode_to_slice(&record.sha256, &mut digest).is_err()
                || digests.contains(&digest)
            {
                return Err(ServerError::PrincipalInvalid);
            }
            digests.push(digest);
        }
        Ok(Some(Self { records, digests }))
    }

    pub(crate) fn has_keys(&self) -> bool {
        !self.records.is_empty()
    }

    pub(crate) fn authenticate(&self, token: &str) -> Option<Authenticated> {
        if !valid_token(token) {
            return None;
        }
        let digest: [u8; 32] = Sha256::digest(token.as_bytes()).into();
        let mut matched = subtle::Choice::from(0);
        let mut index = 0u32;
        for (candidate, expected) in self.digests.iter().enumerate() {
            let equal = expected.ct_eq(&digest);
            matched |= equal;
            use subtle::ConditionallySelectable;
            index.conditional_assign(&(candidate as u32), equal);
        }
        if !bool::from(matched) {
            return None;
        }
        Some(match &self.records[index as usize].machine_id {
            Some(machine) => Authenticated::Machine(machine.clone()),
            None => Authenticated::Owner,
        })
    }
}

fn valid_label(label: &str) -> bool {
    !label.trim().is_empty() && label.len() <= 128 && !label.chars().any(char::is_control)
}

fn valid_key_id(key_id: &str) -> bool {
    key_id.len() == 32 && key_id.bytes().all(|byte| byte.is_ascii_hexdigit())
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
    change_token(data_dir, out, "owner", None, true)
}

/// Add a successor key. Revoke the old key after clients switch to the new credential.
pub fn rotate_token(
    data_dir: &Path,
    label: &str,
    machine_id: Option<&str>,
    out: Option<&Path>,
) -> Result<CreatedToken, ServerError> {
    change_token(data_dir, out, label, machine_id, false)
}

pub fn revoke_token(data_dir: &Path, key_id: &str) -> Result<(), ServerError> {
    if !valid_key_id(key_id) {
        return Err(ServerError::PrincipalKeyInvalid);
    }
    let _lock = lock_registry(data_dir)?;
    let principal = Principal::load(data_dir)?.ok_or(ServerError::PrincipalMissing)?;
    let mut records = principal.records;
    let count = records.len();
    records.retain(|record| record.key_id != key_id);
    if count == records.len() {
        return Err(ServerError::PrincipalKeyMissing);
    }
    write_registry(data_dir, records)
}

fn change_token(
    data_dir: &Path,
    out: Option<&Path>,
    label: &str,
    machine_id: Option<&str>,
    initial: bool,
) -> Result<CreatedToken, ServerError> {
    if !valid_label(label) || machine_id.is_some_and(|machine| !crate::ingest::valid_id(machine)) {
        return Err(ServerError::PrincipalKeyInvalid);
    }
    let _lock = lock_registry(data_dir)?;
    if let Some(path) = out {
        let parent = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        if path
            .file_name()
            .is_some_and(|name| name == "principal.json" || name == "principals.lock")
            && parent.canonicalize().ok() == data_dir.join("auth").canonicalize().ok()
        {
            return Err(ServerError::TokenWrite);
        }
    }
    let current = Principal::load(data_dir)?;
    let mut records = match (initial, current) {
        (true, Some(_)) => return Err(ServerError::PrincipalExists),
        (true, None) => Vec::new(),
        (false, Some(current)) => current.records,
        (false, None) => return Err(ServerError::PrincipalMissing),
    };
    if records.len() >= MAX_KEYS {
        return Err(ServerError::PrincipalKeyLimit);
    }

    let mut token_bytes = [0; 32];
    let mut key_id_bytes = [0; 16];
    getrandom::fill(&mut token_bytes).map_err(|_| ServerError::RandomUnavailable)?;
    getrandom::fill(&mut key_id_bytes).map_err(|_| ServerError::RandomUnavailable)?;
    let token = hex::encode(token_bytes);
    let key_id = hex::encode(key_id_bytes);
    records.push(PrincipalRecord {
        key_id: key_id.clone(),
        label: label.into(),
        sha256: hex::encode(Sha256::digest(token.as_bytes())),
        created_at: unix_seconds()?,
        machine_id: machine_id.map(str::to_owned),
    });

    // Publish a newly created output before the registry switch. Interruption can
    // leave an unusable file, but never registers an undelivered credential.
    if let Some(path) = out {
        stage_token(path, &token)?
            .persist_noclobber(path)
            .map_err(|_| ServerError::TokenWrite)?;
    }
    write_registry(data_dir, records)?;
    Ok(CreatedToken {
        key_id,
        token: out.is_none().then_some(token),
    })
}

fn lock_registry(data_dir: &Path) -> Result<File, ServerError> {
    let auth_dir = data_dir.join("auth");
    let mut dirs = fs::DirBuilder::new();
    dirs.recursive(true);
    #[cfg(unix)]
    dirs.mode(0o700);
    dirs.create(&auth_dir)
        .map_err(|_| ServerError::PrincipalWrite)?;
    let mut options = fs::OpenOptions::new();
    options.read(true).write(true).create(true).truncate(false);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let lock = options
        .open(auth_dir.join("principals.lock"))
        .map_err(|_| ServerError::PrincipalWrite)?;
    lock.lock().map_err(|_| ServerError::PrincipalWrite)?;
    Ok(lock)
}

fn write_registry(data_dir: &Path, records: Vec<PrincipalRecord>) -> Result<(), ServerError> {
    let auth_dir = data_dir.join("auth");
    let mut file = NamedTempFile::new_in(&auth_dir).map_err(|_| ServerError::PrincipalWrite)?;
    let bytes = serde_json::to_vec(&PrincipalFile {
        version: 1,
        keys: records,
    })
    .map_err(|_| ServerError::PrincipalWrite)?;
    if bytes.len() as u64 > MAX_REGISTRY_BYTES {
        return Err(ServerError::PrincipalKeyLimit);
    }
    file.write_all(&bytes)
        .map_err(|_| ServerError::PrincipalWrite)?;
    file.as_file()
        .sync_all()
        .map_err(|_| ServerError::PrincipalWrite)?;
    file.persist(auth_dir.join("principal.json"))
        .map_err(|_| ServerError::PrincipalWrite)?;
    File::open(auth_dir)
        .and_then(|dir| dir.sync_all())
        .map_err(|_| ServerError::PrincipalWrite)?;
    Ok(())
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
        assert_eq!(principal.authenticate(&token), Some(Authenticated::Owner));
        assert!(principal.authenticate(&"a".repeat(64)).is_none());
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

    #[test]
    fn ingest_policy_binds_machine_keys_and_preserves_owner_and_access() {
        let machine = Authenticated::Machine("machine-one".into());
        assert!(machine.can_write_machine("machine-one"));
        assert!(!machine.can_write_machine("machine-two"));
        assert!(Authenticated::Owner.can_write_machine("machine-two"));
        assert!(Authenticated::Access.can_write_machine("machine-two"));
    }

    #[test]
    fn raw_output_cannot_replace_reserved_registry_files() {
        let data = tempfile::tempdir().unwrap();
        let path = data.path().join("auth/principal.json");
        assert!(matches!(
            create_token(data.path(), Some(&path)),
            Err(ServerError::TokenWrite)
        ));
        assert!(!path.exists());
    }

    #[test]
    fn rotates_legacy_principal_and_revokes_only_the_named_key() {
        let data = tempfile::tempdir().unwrap();
        let lock = lock_registry(data.path()).unwrap();
        let old = "a".repeat(64);
        let old_id = "b".repeat(32);
        let path = data.path().join("auth/principal.json");
        let mut file = NamedTempFile::new_in(path.parent().unwrap()).unwrap();
        serde_json::to_writer(
            &mut file,
            &serde_json::json!({
                "keyId":old_id,"sha256":hex::encode(Sha256::digest(old.as_bytes())), "createdAt":1
            }),
        )
        .unwrap();
        file.persist(&path).unwrap();
        drop(lock);

        let created = rotate_token(data.path(), "machine", Some("machine-id"), None).unwrap();
        let machine = created.token.unwrap();
        let owner = rotate_token(data.path(), "successor owner", None, None)
            .unwrap()
            .token
            .unwrap();
        let read = || Principal::load(data.path()).unwrap().unwrap();
        assert_eq!(read().authenticate(&old), Some(Authenticated::Owner));
        assert_eq!(
            read().authenticate(&machine),
            Some(Authenticated::Machine("machine-id".into()))
        );
        revoke_token(data.path(), &old_id).unwrap();
        assert!(read().authenticate(&old).is_none());
        assert_eq!(read().authenticate(&owner), Some(Authenticated::Owner));
        assert!(read().authenticate(&machine).is_some());
        revoke_token(data.path(), &created.key_id).unwrap();
        assert!(read().authenticate(&machine).is_none());
        assert_eq!(read().authenticate(&owner), Some(Authenticated::Owner));
    }
}
