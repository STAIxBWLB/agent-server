//! Bounded traversal of attested, scoped references.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use serde::{Deserialize, Serialize};

pub const MAX_DEPTH: usize = 4;
pub const MAX_NODES: usize = 200;

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub struct LineageScope {
    pub kind: ScopeKind,
    pub id: String,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ScopeKind {
    Project,
    Vault,
    Study,
}

impl ScopeKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Project => "project",
            Self::Vault => "vault",
            Self::Study => "study",
        }
    }
}

impl LineageScope {
    pub fn key(&self) -> String {
        format!("{}:{}", self.kind.as_str(), self.id)
    }

    pub fn parse(key: &str) -> Option<Self> {
        let (kind, id) = key.split_once(':')?;
        let kind = match kind {
            "project" => ScopeKind::Project,
            "vault" => ScopeKind::Vault,
            "study" => ScopeKind::Study,
            _ => return None,
        };
        if id.trim().is_empty()
            || id.encode_utf16().count() > 400
            || id.chars().any(char::is_control)
        {
            return None;
        }
        Some(Self {
            kind,
            id: id.into(),
        })
    }
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub struct LineageNode {
    #[serde(rename = "ref")]
    pub reference: String,
    pub scope: LineageScope,
}

impl LineageNode {
    pub fn valid(&self) -> bool {
        valid_reference(&self.reference) && LineageScope::parse(&self.scope.key()).is_some()
    }
}

pub fn valid_reference(reference: &str) -> bool {
    if reference.len() > 4096 || reference.chars().any(char::is_control) {
        return false;
    }
    match reference.split_once(':') {
        Some((
            "commit" | "mem" | "review" | "proposal" | "card" | "attempt" | "ref" | "ev",
            id,
        )) => !id.is_empty(),
        Some(("task" | "vault" | "claim", qualified)) => qualified
            .split_once(':')
            .is_some_and(|(scope, id)| !scope.is_empty() && !id.is_empty()),
        _ => reference.rsplit_once('#').is_some_and(|(repo, number)| {
            !repo.is_empty()
                && !number.is_empty()
                && number.bytes().all(|byte| byte.is_ascii_digit())
        }),
    }
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub struct LineageEdge {
    pub from: LineageNode,
    pub to: LineageNode,
}

#[derive(Default)]
pub struct Neighbours {
    pub edges: Vec<LineageEdge>,
    pub boundary: bool,
    pub more: bool,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LineageGraph {
    pub nodes: Vec<LineageNode>,
    /// Directed endpoint indexes into nodes.
    pub edges: BTreeSet<(usize, usize)>,
    pub truncated: bool,
    pub boundary: bool,
}

/// The caller supplies at most twice MAX_NODES edges per node, fetched inside the scope fence.
pub fn walk<E>(
    start: LineageNode,
    mut neighbours: impl FnMut(&LineageNode) -> Result<Neighbours, E>,
) -> Result<LineageGraph, E> {
    let mut seen = BTreeMap::from([(start.clone(), 0)]);
    let mut queue = VecDeque::from([(start.clone(), 0)]);
    let mut graph = LineageGraph {
        nodes: vec![start],
        edges: BTreeSet::new(),
        truncated: false,
        boundary: false,
    };
    while let Some((node, depth)) = queue.pop_front() {
        let mut adjacent = neighbours(&node)?;
        graph.boundary |= adjacent.boundary;
        graph.truncated |= adjacent.more;
        adjacent.edges.sort();
        for edge in adjacent.edges {
            let other = if edge.from == node {
                &edge.to
            } else if edge.to == node {
                &edge.from
            } else {
                continue;
            };
            if !seen.contains_key(other) {
                if depth == MAX_DEPTH || seen.len() == MAX_NODES {
                    graph.truncated = true;
                    continue;
                }
                seen.insert(other.clone(), graph.nodes.len());
                graph.nodes.push(other.clone());
                queue.push_back((other.clone(), depth + 1));
            }
            graph.edges.insert((seen[&edge.from], seen[&edge.to]));
        }
    }
    Ok(graph)
}
