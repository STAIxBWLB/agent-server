//! The project ID agent-hub v0.58.0 stamps on export rows, derived the same way
//! (`src/cli/events-export-project.ts`), so a page without any row still names its
//! project. Only the local Git config is read; includes, rewrites and the Git
//! environment are ignored, and Git itself never runs.

use std::{
    fs,
    path::{Path, PathBuf},
};

use reqwest::Url;
use sha2::{Digest, Sha256};

fn read_optional(path: &Path) -> Option<Option<String>> {
    match fs::read_to_string(path) {
        Ok(text) => Some(Some(text)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Some(None),
        Err(_) => None,
    }
}

fn git_config(root: &Path) -> Option<Option<String>> {
    let marker = root.join(".git");
    let Ok(metadata) = fs::symlink_metadata(&marker) else {
        return Some(None);
    };
    let mut dir = marker.clone();
    if metadata.is_file() {
        let text = fs::read_to_string(&marker).ok()?;
        let line = text.strip_suffix('\n').unwrap_or(&text);
        let line = line.strip_suffix('\r').unwrap_or(line);
        let pointer = line.strip_prefix("gitdir: ")?.trim();
        if pointer.is_empty() || line.contains('\n') {
            return None;
        }
        dir = root.join(pointer);
    }
    let common = read_optional(&dir.join("commondir"))?
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty());
    let config_dir = common.map_or(dir.clone(), |common| dir.join(common));
    read_optional(&config_dir.join("config"))
}

fn origin_section(line: &str) -> Option<bool> {
    let rest = line.trim_start().strip_prefix('[')?;
    let end = rest.find(']')?;
    let section = rest[..end].trim();
    if section.is_empty() {
        return Some(false);
    }
    let quoted = section.len() >= 6
        && section[..6].eq_ignore_ascii_case("remote")
        && section[6..].starts_with(char::is_whitespace)
        && section[6..].trim_start() == "\"origin\"";
    Some(quoted || section.eq_ignore_ascii_case("remote.origin"))
}

fn read_origin(config: &str) -> Option<Option<String>> {
    let joined = config.replace("\\\r\n", "").replace("\\\n", "");
    let mut origin = false;
    let mut url = None;
    for line in joined.split('\n') {
        let line = line.strip_suffix('\r').unwrap_or(line);
        if line.trim_start().starts_with('[') {
            origin = origin_section(line).unwrap_or(false);
            continue;
        }
        if !origin {
            continue;
        }
        let trimmed = line.trim_start();
        if trimmed.len() < 3 || !trimmed[..3].eq_ignore_ascii_case("url") {
            continue;
        }
        let Some(raw) = trimmed[3..].trim_start().strip_prefix('=') else {
            continue;
        };
        let chars: Vec<char> = raw.trim_start().chars().collect();
        let (mut value, mut quoted, mut i) = (String::new(), false, 0);
        while i < chars.len() {
            let ch = chars[i];
            if ch == '"' {
                quoted = !quoted;
            } else if !quoted
                && (ch == ';' || ch == '#')
                && (i == 0 || chars[i - 1].is_whitespace())
            {
                break;
            } else if ch == '\\' {
                i += 1;
                match chars.get(i) {
                    Some(next @ ('"' | '\\')) => value.push(*next),
                    _ => return None,
                }
            } else {
                value.push(ch);
            }
            i += 1;
        }
        if quoted {
            return None;
        }
        url = Some(value.trim().to_owned());
    }
    Some(url)
}

fn canonical_origin(raw: &str) -> Option<String> {
    let scheme_end = raw.find("://");
    let has_scheme = scheme_end.is_some_and(|end| {
        let scheme = &raw[..end];
        scheme.starts_with(|c: char| c.is_ascii_alphabetic())
            && scheme
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '.' | '-'))
    });
    let (host, path) = if has_scheme {
        let url = Url::parse(raw).ok()?;
        let default = match url.scheme() {
            "ssh" | "git+ssh" | "ssh+git" => Some(22),
            "git" => Some(9418),
            _ => None,
        };
        let port = url.port().filter(|port| Some(*port) != default);
        let mut host = url.host_str().unwrap_or_default().to_lowercase();
        if let Some(port) = port {
            host = format!("{host}:{port}");
        }
        (host, url.path().to_owned())
    } else {
        let after_user = match raw.find(['/', '@']) {
            Some(at) if raw.as_bytes()[at] == b'@' => &raw[at + 1..],
            _ => raw,
        };
        let scp = if let Some(rest) = after_user.strip_prefix('[') {
            rest.find(']').and_then(|end| {
                rest[end + 1..]
                    .strip_prefix(':')
                    .map(|path| (format!("[{}]", &rest[..end]), path))
            })
        } else {
            after_user
                .find([':', '/'])
                .filter(|&at| at > 0 && after_user.as_bytes()[at] == b':')
                .map(|at| (after_user[..at].to_owned(), &after_user[at + 1..]))
        };
        let (host, path) = match scp {
            Some((host, path)) => (host.to_lowercase(), path),
            None => (String::new(), raw),
        };
        let path = path.split(['?', '#']).next().unwrap_or_default();
        (host, path.to_owned())
    };
    let path = path.trim_matches('/');
    let path = path.strip_suffix(".git").unwrap_or(path);
    Some(format!("{host}/{path}"))
}

/// `exportProjectId`: the SHA-256 of the canonical origin, or `local:` plus the hub ID.
pub(super) fn export_project_id(config: Option<&str>, local_project_id: &str) -> Option<String> {
    let origin = match config {
        Some(config) => read_origin(config)?.filter(|origin| !origin.is_empty()),
        None => None,
    };
    Some(match origin {
        Some(origin) => format!(
            "{:x}",
            Sha256::digest(canonical_origin(&origin)?.as_bytes())
        ),
        None => format!("local:{local_project_id}"),
    })
}

fn id_for(root: &Path) -> Option<String> {
    let root = root.to_str()?;
    let digest = format!("{:x}", Sha256::digest(root.as_bytes()));
    Some(format!("p_{}", &digest[..24]))
}

/// `readOnlyExportProject(cwd).projectId`, or `None` when it cannot be derived.
pub(super) fn derive(dir: &Path) -> Option<String> {
    let start = fs::canonicalize(dir).ok()?;
    let mut root: Option<PathBuf> = None;
    let mut git_root = None;
    let mut current = Some(start.as_path());
    while let Some(dir) = current {
        if root.is_none() && fs::symlink_metadata(dir.join(".agenthub/config.json")).is_ok() {
            root = Some(dir.to_owned());
        }
        if fs::symlink_metadata(dir.join(".git")).is_ok() {
            git_root = Some(dir.to_owned());
            break;
        }
        current = dir.parent();
    }
    let root = root.or_else(|| git_root.clone()).unwrap_or(start.clone());
    let config = match &git_root {
        Some(git_root) => git_config(git_root)?,
        None => None,
    };
    export_project_id(config.as_deref(), &id_for(&root)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    const VECTORS: &str = include_str!("../../../../tests/fixtures/ahub-v0.58.0-project-ids.json");

    #[test]
    fn matches_agent_hub_project_ids() {
        let vectors: serde_json::Value = serde_json::from_str(VECTORS).unwrap();
        for case in vectors["origins"].as_array().unwrap() {
            let config = case["config"].as_str().unwrap();
            assert_eq!(
                export_project_id(Some(config), "fallback").as_deref(),
                case["id"].as_str(),
                "{config}"
            );
        }
        assert_eq!(
            id_for(Path::new(vectors["idFor"]["root"].as_str().unwrap())).as_deref(),
            vectors["idFor"]["id"].as_str()
        );
        assert_eq!(
            export_project_id(None, "fallback").as_deref(),
            Some("local:fallback")
        );
    }

    #[test]
    fn linked_worktrees_read_only_the_common_config() {
        let root = tempfile::tempdir().unwrap();
        let worktree = root.path().join("checkout");
        let git = root.path().join("main-git");
        let pointer = git.join("worktrees/checkout");
        fs::create_dir_all(&worktree).unwrap();
        fs::create_dir_all(&pointer).unwrap();
        fs::write(
            worktree.join(".git"),
            "gitdir: ../main-git/worktrees/checkout\n",
        )
        .unwrap();
        fs::write(pointer.join("commondir"), "../..\n").unwrap();
        fs::write(
            pointer.join("config"),
            "[remote \"origin\"]\n url = https://wrong.example.test/Repo\n",
        )
        .unwrap();
        let config = "[remote \"origin\"]\n url = git@example.test:Team/Repo.git\n";
        fs::write(git.join("config"), config).unwrap();
        assert_eq!(derive(&worktree), export_project_id(Some(config), "x"));
        // Without Git the hub ID of the canonical directory is used.
        let plain = tempfile::tempdir().unwrap();
        let canonical = fs::canonicalize(plain.path()).unwrap();
        assert_eq!(
            derive(plain.path()),
            Some(format!("local:{}", id_for(&canonical).unwrap()))
        );
    }
}
