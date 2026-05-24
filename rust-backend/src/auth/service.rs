use base64::{engine::general_purpose::STANDARD, Engine};

use crate::auth::crypto::{create_sha_hash, verify_secret_key};
use crate::auth::types::{
    enrich, AccessLevel, ApiKeyRow, ApiKeyScopeKind, AuthScope, CachedApiKey, API_KEY_NON_EXISTENT,
};
use crate::error::{AppError, AppResult};
use crate::state::AppState;

const KEY_COLUMNS: &str = r#"
    k.id,
    k.public_key,
    k.hashed_secret_key,
    k.fast_hashed_secret_key,
    k.scope::text AS scope,
    k.project_id,
    COALESCE(po.id, o.id) AS org_id,
    COALESCE(po.cloud_config, o.cloud_config) AS cloud_config,
    COALESCE(
        po.cloud_free_tier_usage_threshold_state,
        o.cloud_free_tier_usage_threshold_state
    ) AS cloud_free_tier_usage_threshold_state
"#;

fn select_by(column: &str) -> String {
    // `column` is never user-controlled (only the two literals below).
    format!(
        r#"SELECT {KEY_COLUMNS}
        FROM api_keys k
        LEFT JOIN projects p ON k.project_id = p.id
        LEFT JOIN organizations po ON p.org_id = po.id
        LEFT JOIN organizations o ON k.organization_id = o.id
        WHERE k.{column} = $1
        LIMIT 1"#
    )
}

enum RedisLookup {
    NonExistent,
    Found(CachedApiKey),
    Miss,
}

/// Port of `ApiAuthService.verifyAuthHeaderAndReturnScope`.
pub async fn verify_auth_header_and_return_scope(
    state: &AppState,
    auth_header: Option<&str>,
) -> AppResult<AuthScope> {
    let Some(auth_header) = auth_header else {
        return Err(AppError::Unauthorized("No authorization header".into()));
    };

    if let Some(rest) = auth_header.strip_prefix("Basic ") {
        return verify_basic(state, rest).await;
    }
    if let Some(public_key) = auth_header.strip_prefix("Bearer ") {
        return verify_bearer(state, public_key).await;
    }

    Err(AppError::Unauthorized(
        "Invalid authorization header".into(),
    ))
}

async fn verify_basic(state: &AppState, encoded: &str) -> AppResult<AuthScope> {
    let (public_key, secret_key) = extract_basic_credentials(encoded)?;

    let hash = create_sha_hash(&secret_key, &state.config.salt);

    let mut final_key = fetch_api_key_and_cache(state, &hash).await?;

    let needs_slow_path = final_key
        .as_ref()
        .map(|k| k.fast_hashed_secret_key.is_none())
        .unwrap_or(true);

    if needs_slow_path {
        let slow = query_api_key(state, "public_key", &public_key).await?;
        let Some(slow) = slow else {
            if let Some(redis) = &state.redis {
                if state.config.api_key_cache_enabled {
                    redis
                        .set_ex(
                            &CachedApiKey::redis_key(&hash),
                            &serde_json::to_string(API_KEY_NON_EXISTENT).unwrap(),
                            state.config.api_key_cache_ttl_seconds,
                        )
                        .await;
                }
            }
            return Err(invalid_credentials());
        };

        if !verify_secret_key(&secret_key, &slow.hashed_secret_key) {
            return Err(invalid_credentials());
        }

        let sha_key = create_sha_hash(&secret_key, &state.config.salt);
        sqlx::query("UPDATE api_keys SET fast_hashed_secret_key = $1 WHERE public_key = $2")
            .bind(&sha_key)
            .bind(&public_key)
            .execute(&state.pg)
            .await
            .map_err(|e| AppError::Internal(e.into()))?;

        let enriched = enrich(
            &state.config,
            &ApiKeyRow {
                fast_hashed_secret_key: Some(sha_key),
                ..slow
            },
        )
        .map_err(|_| invalid_credentials())?;
        final_key = Some(enriched);
    }

    let Some(key) = final_key else {
        return Err(invalid_credentials());
    };

    let access_level = match ApiKeyScopeKind::from_db(&key.scope) {
        ApiKeyScopeKind::Organization => AccessLevel::Organization,
        ApiKeyScopeKind::Project => AccessLevel::Project,
    };

    Ok(AuthScope {
        project_id: key.project_id,
        org_id: key.org_id,
        access_level,
        plan: key.plan,
        api_key_id: key.id,
        scope: ApiKeyScopeKind::from_db(&key.scope),
        public_key,
        is_ingestion_suspended: key.is_ingestion_suspended,
    })
}

async fn verify_bearer(state: &AppState, public_key: &str) -> AppResult<AuthScope> {
    let row = query_api_key(state, "public_key", public_key)
        .await?
        .ok_or_else(|| AppError::Unauthorized("Invalid public key".into()))?;

    if ApiKeyScopeKind::from_db(&row.scope) == ApiKeyScopeKind::Organization {
        return Err(AppError::Unauthorized(
            "Unauthorized: Cannot use organization key with bearer auth".into(),
        ));
    }

    let key = enrich(&state.config, &row).map_err(|_| invalid_credentials())?;

    Ok(AuthScope {
        project_id: key.project_id,
        org_id: key.org_id,
        access_level: AccessLevel::Scores,
        plan: key.plan,
        api_key_id: key.id,
        scope: ApiKeyScopeKind::Project,
        public_key: public_key.to_string(),
        is_ingestion_suspended: key.is_ingestion_suspended,
    })
}

/// Mirrors `fetchApiKeyAndAddToRedis`: read-through cache keyed by fast hash,
/// falling back to a Postgres lookup by `fast_hashed_secret_key`.
async fn fetch_api_key_and_cache(state: &AppState, hash: &str) -> AppResult<Option<CachedApiKey>> {
    match fetch_from_redis(state, hash).await {
        RedisLookup::NonExistent => return Err(invalid_credentials()),
        RedisLookup::Found(key) => return Ok(Some(key)),
        RedisLookup::Miss => {}
    }

    let row = query_api_key(state, "fast_hashed_secret_key", hash).await?;
    let Some(row) = row else {
        return Ok(None);
    };

    if row.fast_hashed_secret_key.is_some() {
        if let Ok(cached) = enrich(&state.config, &row) {
            add_to_redis(state, hash, &cached).await;
            return Ok(Some(cached));
        }
    }

    Ok(enrich(&state.config, &row).ok())
}

async fn fetch_from_redis(state: &AppState, hash: &str) -> RedisLookup {
    let (Some(redis), true) = (&state.redis, state.config.api_key_cache_enabled) else {
        return RedisLookup::Miss;
    };

    let key = CachedApiKey::redis_key(hash);
    let Some(raw) = redis
        .getex(&key, state.config.api_key_cache_ttl_seconds)
        .await
    else {
        return RedisLookup::Miss;
    };

    if let Ok(serde_json::Value::String(s)) = serde_json::from_str::<serde_json::Value>(&raw) {
        if s == API_KEY_NON_EXISTENT {
            return RedisLookup::NonExistent;
        }
    }

    match serde_json::from_str::<CachedApiKey>(&raw) {
        Ok(key) => RedisLookup::Found(key),
        Err(_) => {
            // Unparseable (e.g. written by a different version): drop and miss.
            redis.del(&key).await;
            RedisLookup::Miss
        }
    }
}

async fn add_to_redis(state: &AppState, hash: &str, key: &CachedApiKey) {
    let (Some(redis), true) = (&state.redis, state.config.api_key_cache_enabled) else {
        return;
    };
    if let Ok(payload) = serde_json::to_string(key) {
        redis
            .set_ex(
                &CachedApiKey::redis_key(hash),
                &payload,
                state.config.api_key_cache_ttl_seconds,
            )
            .await;
    }
}

async fn query_api_key(
    state: &AppState,
    column: &str,
    value: &str,
) -> AppResult<Option<ApiKeyRow>> {
    sqlx::query_as::<_, ApiKeyRow>(&select_by(column))
        .bind(value)
        .fetch_optional(&state.pg)
        .await
        .map_err(|e| AppError::Internal(e.into()))
}

fn extract_basic_credentials(encoded: &str) -> AppResult<(String, String)> {
    let decoded = STANDARD
        .decode(encoded.trim())
        .map_err(|_| AppError::Unauthorized("Invalid authorization header".into()))?;
    let decoded = String::from_utf8(decoded)
        .map_err(|_| AppError::Unauthorized("Invalid authorization header".into()))?;
    let (username, password) = decoded
        .split_once(':')
        .ok_or_else(|| AppError::Unauthorized("Invalid authorization header".into()))?;
    if username.is_empty() || password.is_empty() {
        return Err(AppError::Unauthorized(
            "Invalid authorization header".into(),
        ));
    }
    Ok((username.to_string(), password.to_string()))
}

fn invalid_credentials() -> AppError {
    AppError::Unauthorized("Invalid credentials".into())
}
