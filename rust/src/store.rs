use anyhow::Result;
use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
use sqlx::{Row, SqlitePool};
use std::path::Path;
use std::str::FromStr;

/// Embedded relational store (SQLite) for organizations, projects, API keys and
/// the job queue. Replaces the PostgreSQL dependency.
#[derive(Clone)]
pub struct ConfigStore {
    pub pool: SqlitePool,
}

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct ProjectRow {
    pub id: String,
    pub org_id: String,
    pub name: String,
    pub retention_days: Option<i64>,
    pub created_at: String,
}

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct ApiKeyAuth {
    pub id: String,
    pub project_id: String,
    pub hashed_secret_key: String,
}

impl ConfigStore {
    pub async fn connect(path: &Path) -> Result<Self> {
        let options = SqliteConnectOptions::from_str(&format!("sqlite://{}", path.display()))?
            .create_if_missing(true)
            .busy_timeout(std::time::Duration::from_secs(10))
            .pragma("journal_mode", "WAL")
            .pragma("synchronous", "NORMAL")
            .foreign_keys(true);

        let pool = SqlitePoolOptions::new()
            .max_connections(8)
            .connect_with(options)
            .await?;

        sqlx::migrate!("./migrations").run(&pool).await?;

        Ok(ConfigStore { pool })
    }

    pub async fn ensure_organization(&self, id: &str, name: &str) -> Result<()> {
        sqlx::query(
            "INSERT INTO organizations (id, name) VALUES (?1, ?2)
             ON CONFLICT(id) DO UPDATE SET name = excluded.name, updated_at = strftime('%Y-%m-%dT%H:%M:%fZ','now')",
        )
        .bind(id)
        .bind(name)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn ensure_project(
        &self,
        id: &str,
        org_id: &str,
        name: &str,
    ) -> Result<()> {
        sqlx::query(
            "INSERT INTO projects (id, org_id, name) VALUES (?1, ?2, ?3)
             ON CONFLICT(id) DO UPDATE SET name = excluded.name, updated_at = strftime('%Y-%m-%dT%H:%M:%fZ','now')",
        )
        .bind(id)
        .bind(org_id)
        .bind(name)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn create_api_key(
        &self,
        id: &str,
        project_id: &str,
        public_key: &str,
        hashed_secret_key: &str,
        display_secret_key: &str,
        note: Option<&str>,
    ) -> Result<()> {
        sqlx::query(
            "INSERT INTO api_keys (id, project_id, public_key, hashed_secret_key, display_secret_key, note)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        )
        .bind(id)
        .bind(project_id)
        .bind(public_key)
        .bind(hashed_secret_key)
        .bind(display_secret_key)
        .bind(note)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn count_api_keys(&self) -> Result<i64> {
        let row = sqlx::query("SELECT COUNT(*) AS c FROM api_keys")
            .fetch_one(&self.pool)
            .await?;
        Ok(row.get::<i64, _>("c"))
    }

    pub async fn find_api_key_by_public(&self, public_key: &str) -> Result<Option<ApiKeyAuth>> {
        let row = sqlx::query_as::<_, ApiKeyAuth>(
            "SELECT id, project_id, hashed_secret_key FROM api_keys WHERE public_key = ?1",
        )
        .bind(public_key)
        .fetch_optional(&self.pool)
        .await?;
        Ok(row)
    }

    pub async fn touch_api_key(&self, id: &str) -> Result<()> {
        sqlx::query("UPDATE api_keys SET last_used_at = strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE id = ?1")
            .bind(id)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    pub async fn get_project(&self, id: &str) -> Result<Option<ProjectRow>> {
        let row = sqlx::query_as::<_, ProjectRow>(
            "SELECT id, org_id, name, retention_days, created_at FROM projects WHERE id = ?1",
        )
        .bind(id)
        .fetch_optional(&self.pool)
        .await?;
        Ok(row)
    }
}
