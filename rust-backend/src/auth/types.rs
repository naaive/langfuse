use serde::{Deserialize, Serialize};

use crate::config::Config;

pub const API_KEY_NON_EXISTENT: &str = "api-key-non-existent";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ApiKeyScopeKind {
    #[serde(rename = "ORGANIZATION")]
    Organization,
    #[serde(rename = "PROJECT")]
    Project,
}

impl ApiKeyScopeKind {
    pub fn from_db(s: &str) -> Self {
        match s {
            "ORGANIZATION" => Self::Organization,
            _ => Self::Project,
        }
    }
}

/// Access level granted by the verified credential, matching the TS scope union.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum AccessLevel {
    Organization,
    Project,
    /// Bearer-token (public key only) scope, limited to scores.
    Scores,
}

/// Resolved authorization scope returned by the auth service. Equivalent to the
/// `scope` object on `AuthHeaderVerificationResult` in the TS code. Some fields
/// are part of the contract but not yet consumed by the ported endpoints.
#[derive(Debug, Clone)]
#[allow(dead_code)]
pub struct AuthScope {
    pub project_id: Option<String>,
    pub org_id: String,
    pub access_level: AccessLevel,
    pub plan: String,
    pub api_key_id: String,
    pub scope: ApiKeyScopeKind,
    pub public_key: String,
    pub is_ingestion_suspended: bool,
}

/// Row shape joined across api_keys + (project -> organization) + organization.
#[derive(Debug, Clone, sqlx::FromRow)]
pub struct ApiKeyRow {
    pub id: String,
    pub public_key: String,
    pub hashed_secret_key: String,
    pub fast_hashed_secret_key: Option<String>,
    pub scope: String,
    pub project_id: Option<String>,
    pub org_id: Option<String>,
    pub cloud_config: Option<serde_json::Value>,
    pub cloud_free_tier_usage_threshold_state: Option<String>,
}

/// Cached, org-enriched representation stored in Redis. Mirrors `OrgEnrichedApiKey`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CachedApiKey {
    pub id: String,
    pub public_key: String,
    pub hashed_secret_key: String,
    pub fast_hashed_secret_key: Option<String>,
    pub scope: String,
    pub project_id: Option<String>,
    pub org_id: String,
    pub plan: String,
    pub is_ingestion_suspended: bool,
}

impl CachedApiKey {
    pub fn redis_key(hash: &str) -> String {
        format!("api-key:{hash}")
    }
}

/// Port of `getOrganizationPlanServerSide`.
pub fn resolve_plan(config: &Config, cloud_config: Option<&serde_json::Value>) -> String {
    if config.cloud_region.is_some() {
        if let Some(cfg) = cloud_config {
            if let Some(plan) = cfg.get("plan").and_then(|p| p.as_str()) {
                return match plan {
                    "Hobby" => "cloud:hobby",
                    "Core" => "cloud:core",
                    "Pro" => "cloud:pro",
                    "Team" => "cloud:team",
                    "Enterprise" => "cloud:enterprise",
                    _ => "cloud:hobby",
                }
                .to_string();
            }
        }
        return "cloud:hobby".to_string();
    }

    if let Some(key) = &config.ee_license_key {
        if key.starts_with("langfuse_ee_") {
            return "self-hosted:enterprise".to_string();
        }
        if key.starts_with("langfuse_pro_") {
            return "self-hosted:pro".to_string();
        }
    }

    "oss".to_string()
}

pub fn enrich(config: &Config, row: &ApiKeyRow) -> anyhow::Result<CachedApiKey> {
    let org_id = row
        .org_id
        .clone()
        .ok_or_else(|| anyhow::anyhow!("No organization found for key"))?;
    let plan = resolve_plan(config, row.cloud_config.as_ref());
    let is_ingestion_suspended =
        row.cloud_free_tier_usage_threshold_state.as_deref() == Some("BLOCKED");

    Ok(CachedApiKey {
        id: row.id.clone(),
        public_key: row.public_key.clone(),
        hashed_secret_key: row.hashed_secret_key.clone(),
        fast_hashed_secret_key: row.fast_hashed_secret_key.clone(),
        scope: row.scope.clone(),
        project_id: row.project_id.clone(),
        org_id,
        plan,
        is_ingestion_suspended,
    })
}
