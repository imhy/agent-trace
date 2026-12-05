use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};

/// A catalog and its two admission partitions belong to exactly one scope.
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Serialize, Deserialize)]
pub struct Scope {
    pub tenant: String,
    pub project: String,
}

impl Scope {
    pub fn local() -> Result<Self> {
        Self::parse(&crate::setting("TRAJECTORY_SCOPE", "default/trajectory"))
    }

    pub fn parse(name: &str) -> Result<Self> {
        let (tenant, project) = name.split_once('/').unwrap_or(("", ""));
        for part in [tenant, project] {
            ensure!(
                !part.is_empty()
                    && part.len() <= 128
                    && part
                        .bytes()
                        .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-')),
                "invalid tenant/project scope"
            );
        }
        Ok(Self {
            tenant: tenant.into(),
            project: project.into(),
        })
    }

    pub fn name(&self) -> String {
        format!("{}/{}", self.tenant, self.project)
    }
    pub fn object(&self, key: &str) -> String {
        if self.tenant == "default" && self.project == crate::PROJECT {
            key.into()
        } else {
            format!("scopes/{}/{}/{key}", self.tenant, self.project)
        }
    }
}
