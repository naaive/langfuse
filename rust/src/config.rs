use std::path::PathBuf;

/// Runtime configuration, sourced from environment variables with sensible
/// defaults so the binary runs with zero external setup.
#[derive(Debug, Clone)]
pub struct Config {
    pub host: String,
    pub port: u16,
    pub data_dir: PathBuf,
    /// Salt mixed into API-key secret hashes.
    pub salt: String,
    /// Number of background queue workers.
    pub worker_concurrency: usize,

    /// Optional bootstrap: create this org/project/key on first start.
    pub init_org_id: Option<String>,
    pub init_org_name: Option<String>,
    pub init_project_id: Option<String>,
    pub init_project_name: Option<String>,
    pub init_public_key: Option<String>,
    pub init_secret_key: Option<String>,
}

fn env_opt(key: &str) -> Option<String> {
    std::env::var(key).ok().filter(|v| !v.is_empty())
}

impl Config {
    pub fn from_env() -> Self {
        let data_dir = env_opt("LANGFUSE_DATA_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("./data"));

        Config {
            host: env_opt("LANGFUSE_HOST").unwrap_or_else(|| "0.0.0.0".to_string()),
            port: env_opt("LANGFUSE_PORT")
                .and_then(|v| v.parse().ok())
                .unwrap_or(3000),
            data_dir,
            salt: env_opt("SALT").unwrap_or_else(|| "langfuse-default-salt".to_string()),
            worker_concurrency: env_opt("LANGFUSE_WORKER_CONCURRENCY")
                .and_then(|v| v.parse().ok())
                .unwrap_or(2),
            init_org_id: env_opt("LANGFUSE_INIT_ORG_ID"),
            init_org_name: env_opt("LANGFUSE_INIT_ORG_NAME"),
            init_project_id: env_opt("LANGFUSE_INIT_PROJECT_ID"),
            init_project_name: env_opt("LANGFUSE_INIT_PROJECT_NAME"),
            init_public_key: env_opt("LANGFUSE_INIT_PROJECT_PUBLIC_KEY"),
            init_secret_key: env_opt("LANGFUSE_INIT_PROJECT_SECRET_KEY"),
        }
    }

    pub fn sqlite_path(&self) -> PathBuf {
        self.data_dir.join("langfuse.sqlite")
    }

    pub fn duckdb_path(&self) -> PathBuf {
        self.data_dir.join("analytics.duckdb")
    }

    pub fn blob_dir(&self) -> PathBuf {
        self.data_dir.join("blobs")
    }
}
