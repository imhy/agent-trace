use crate::Scope;
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Grant {
    #[serde(default)]
    pub write: bool,
    #[serde(default)]
    pub manage: bool,
    #[serde(default)]
    pub paths: BTreeSet<Vec<String>>,
    #[serde(default)]
    pub hidden_runs: BTreeSet<String>,
    /// Suppressed user identities on every retained cut.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub hidden_users: BTreeSet<String>,
    /// Dataset and example pairs hidden at delivery, including delivery from an old release.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub hidden_examples: BTreeSet<(String, String)>,
}

pub type Grants = BTreeMap<String, Grant>;

/// Read on each request so revocation applies to outstanding pages and cache hits.
pub fn grants(token: &str) -> Result<Grants> {
    ensure!(!token.is_empty(), "missing bearer token");
    grants_for_principal(&hex::encode(Sha256::digest(token)))
}

pub fn grants_for_principal(principal: &str) -> Result<Grants> {
    if let Some(path) = std::env::var_os("TRAJECTORY_POLICY_FILE") {
        let mut policy: BTreeMap<String, Grants> = serde_json::from_slice(&std::fs::read(path)?)?;
        return policy.remove(principal).context("access denied");
    }
    ensure!(
        principal == hex::encode(Sha256::digest(crate::api_token()?)),
        "access denied"
    );
    Ok([(
        Scope::local()?.name(),
        Grant {
            write: true,
            manage: true,
            paths: [vec!["output".into()]].into(),
            hidden_runs: Default::default(),
            hidden_users: Default::default(),
            hidden_examples: Default::default(),
        },
    )]
    .into())
}
