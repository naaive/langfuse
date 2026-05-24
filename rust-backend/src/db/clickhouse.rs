use anyhow::{bail, Context};
use reqwest::Client;
use serde_json::Value;

use crate::config::Config;

/// Minimal ClickHouse client over the HTTP interface. We deliberately use HTTP +
/// JSONEachRow (the same transport the TS `@clickhouse/client` uses) rather than
/// the native protocol, because it keeps Map/Array column handling trivial and
/// avoids RowBinary schema coupling.
#[derive(Clone)]
pub struct ClickhouseClient {
    http: Client,
    url: String,
    user: String,
    password: String,
    db: String,
}

impl ClickhouseClient {
    pub fn new(config: &Config) -> anyhow::Result<Self> {
        Self::from_parts(
            config.clickhouse_url.clone(),
            config.clickhouse_user.clone(),
            config.clickhouse_password.clone(),
            config.clickhouse_db.clone(),
        )
    }

    pub fn from_parts(
        url: String,
        user: String,
        password: String,
        db: String,
    ) -> anyhow::Result<Self> {
        let http = Client::builder()
            .timeout(std::time::Duration::from_secs(30))
            .build()
            .context("failed to build ClickHouse HTTP client")?;
        Ok(Self {
            http,
            url: url.trim_end_matches('/').to_string(),
            user,
            password,
            db,
        })
    }

    fn request(&self, query: Vec<(String, String)>) -> reqwest::RequestBuilder {
        self.http
            .post(&self.url)
            .query(&query)
            .header("X-ClickHouse-User", &self.user)
            .header("X-ClickHouse-Key", &self.password)
    }

    /// Bulk-insert rows into `table` using JSONEachRow. Each value must be a JSON
    /// object whose keys match the target columns; omitted columns fall back to
    /// their ClickHouse DEFAULT.
    pub async fn insert(&self, table: &str, rows: &[Value]) -> anyhow::Result<()> {
        if rows.is_empty() {
            return Ok(());
        }

        let stmt = format!("INSERT INTO {}.{} FORMAT JSONEachRow", self.db, table);
        let mut body = String::with_capacity(rows.len() * 256);
        for row in rows {
            body.push_str(&serde_json::to_string(row)?);
            body.push('\n');
        }

        let resp = self
            .request(vec![
                ("query".into(), stmt),
                ("database".into(), self.db.clone()),
            ])
            .body(body)
            .send()
            .await
            .context("ClickHouse insert request failed")?;

        Self::ensure_ok(resp).await.map(|_| ())
    }

    /// Runs a SELECT and returns each result row as a JSON object. `params` are
    /// bound as ClickHouse query parameters (`{name:Type}` placeholders), which
    /// is injection-safe.
    pub async fn query_json(
        &self,
        sql: &str,
        params: &[(&str, String)],
    ) -> anyhow::Result<Vec<Value>> {
        let stmt = format!("{sql}\nFORMAT JSONEachRow");

        let mut query = vec![("database".to_string(), self.db.clone())];
        for (name, value) in params {
            query.push((format!("param_{name}"), value.clone()));
        }

        let resp = self
            .request(query)
            .body(stmt)
            .send()
            .await
            .context("ClickHouse query request failed")?;

        let text = Self::ensure_ok(resp).await?;
        let mut rows = Vec::new();
        for line in text.lines() {
            if !line.trim().is_empty() {
                rows.push(
                    serde_json::from_str(line)
                        .context("failed to parse ClickHouse JSONEachRow response line")?,
                );
            }
        }
        Ok(rows)
    }

    async fn ensure_ok(resp: reqwest::Response) -> anyhow::Result<String> {
        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        if !status.is_success() {
            bail!("ClickHouse error {status}: {text}");
        }
        Ok(text)
    }
}
