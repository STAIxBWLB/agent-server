use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VaultOwnershipError {
    Quarantined,
    WrongMachine,
    Unclaimed,
}

impl VaultOwnershipError {
    pub fn code(self) -> &'static str {
        match self {
            Self::Quarantined => "vault_quarantined",
            Self::WrongMachine => "vault_machine_forbidden",
            Self::Unclaimed => "vault_unclaimed",
        }
    }

    pub fn cause(self) -> &'static str {
        match self {
            Self::Quarantined => "This vault has mixed legacy machine attribution.",
            Self::WrongMachine => "This machine does not own the vault.",
            Self::Unclaimed => "This vault has no ownership record.",
        }
    }

    pub fn next(self) -> &'static str {
        match self {
            Self::Quarantined => {
                "Use an owner credential to run asrv vault takeover --vault V --machine NEW."
            }
            Self::WrongMachine => {
                "Use the owning machine key or have an administrator run asrv vault takeover --vault V --machine NEW."
            }
            Self::Unclaimed => "Push the vault with its machine key to establish ownership.",
        }
    }

    pub(crate) fn authorizes(owner: Option<Option<String>>, machine: &str) -> Result<(), Self> {
        match owner {
            Some(Some(owner)) if owner == machine => Ok(()),
            Some(Some(_)) => Err(Self::WrongMachine),
            Some(None) => Err(Self::Quarantined),
            None => Err(Self::Unclaimed),
        }
    }
}

impl std::fmt::Display for VaultOwnershipError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} {}", self.cause(), self.next())
    }
}

impl std::error::Error for VaultOwnershipError {}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VaultTakeover {
    pub vault_id: String,
    pub previous_machine_id: Option<String>,
    pub machine_id: String,
    pub changed_at: i64,
}
