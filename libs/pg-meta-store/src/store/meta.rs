use chrono::Utc;
use commons::api::ResourceMetadata;
use commons::api::connection_types::{DataConnectionType, DataConnectionTypeResource, DataConnectionTypeStatus};
use commons::api::connections::{DataConnection, DataConnectionResource, DataConnectionState, DataConnectionStatus};
use commons::api::errors::MetaStoreError;
use commons::api::flight_discovery::{FlightService, FlightServiceResource};
use commons::api::storage::{FlightDiscoveryStore, MetaStore, MetaStoreReader};
use serde::Deserialize;
use sqlx::postgres::{PgConnectOptions, PgSslMode};
use sqlx::{PgPool, Row};
use sqlx_fips as sqlx;
use std::path::Path;
use std::str::FromStr;
use std::sync::Arc;
use tracing::{error, info, warn};
use url::Url;
use uuid::Uuid;

use commons::api::ResourceList;

#[derive(Debug, Deserialize, Clone)]
pub struct DatabaseConfig {
    pub url: DatabaseUrl,
}

/// DatabaseUrl holds a PostgreSQL connection string. Its Display and Debug
/// implementations render the URL with the password masked, so the string
/// cannot reach logs or debug output in plaintext. Code that needs the raw
/// URL (for example to open a connection) must call `expose`.
#[derive(Clone, Deserialize)]
#[serde(transparent)]
pub struct DatabaseUrl(String);

impl DatabaseUrl {
    /// expose returns the raw connection string. Call it only where the URL
    /// is consumed, such as building connection options; never for logging.
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl From<&str> for DatabaseUrl {
    fn from(url: &str) -> Self {
        Self(url.to_string())
    }
}

impl From<String> for DatabaseUrl {
    fn from(url: String) -> Self {
        Self(url)
    }
}

impl std::fmt::Display for DatabaseUrl {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&redact_db_url(&self.0))
    }
}

impl std::fmt::Debug for DatabaseUrl {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&redact_db_url(&self.0))
    }
}

/// redact_db_url masks credentials in a database connection URL so it can be
/// safely logged. The input is returned unchanged only when it parses
/// successfully and carries no userinfo or query-string password; a fixed
/// placeholder is returned if parsing or redaction fails.
fn redact_db_url(url: &str) -> String {
    let Ok(mut parsed) = Url::parse(url) else {
        return "[REDACTED DATABASE URL]".to_string();
    };
    if parsed.query_pairs().any(|(key, _)| key == "password") {
        return "[REDACTED DATABASE URL]".to_string();
    }
    if parsed.password().is_none() {
        return url.to_string();
    }
    if parsed.set_password(Some("***")).is_err() {
        return "[REDACTED DATABASE URL]".to_string();
    }
    parsed.into()
}

pub struct PgMetaStore {
    pool: PgPool,
    global_tenant_ids: Vec<String>,
}

const SECRETS_CA_CERT_PATH: &str = "/secrets/postgresql-ca.crt";

fn map_sqlx_error(e: sqlx::Error) -> MetaStoreError {
    if let sqlx::Error::Database(ref db_err) = e
        && db_err.code().as_deref() == Some("23505")
    {
        return MetaStoreError::Conflict("a resource with the same identity already exists".to_string());
    }
    error!("database query failed: {e}");
    MetaStoreError::Query("failed to execute database operation".to_string())
}

impl PgMetaStore {
    pub async fn new(config: DatabaseConfig, global_tenant_ids: Vec<String>) -> Result<Self, MetaStoreError> {
        let mut options = PgConnectOptions::from_str(config.url.expose()).map_err(|_| {
            // Driver parsing errors can echo connection-string values. Do not
            // log the error or the URL, even when configuration is invalid.
            error!("invalid database URL");
            MetaStoreError::Connection("invalid database URL".to_string())
        })?;

        let has_root_cert = std::env::var("PGSSLROOTCERT").is_ok()
            || url::Url::parse(config.url.expose()).is_ok_and(|u| {
                u.query_pairs()
                    .any(|(k, _)| matches!(k.as_ref(), "sslrootcert" | "ssl-root-cert" | "ssl-ca"))
            });

        if matches!(options.get_ssl_mode(), PgSslMode::VerifyCa | PgSslMode::VerifyFull) && !has_root_cert {
            if Path::new(SECRETS_CA_CERT_PATH).exists() {
                info!("auto-detected CA certificate at {SECRETS_CA_CERT_PATH}");
                options = options.ssl_root_cert(SECRETS_CA_CERT_PATH);
            } else {
                warn!(
                    "sslmode requires CA verification but no certificate found at {SECRETS_CA_CERT_PATH}; \
                     add a postgresql-ca.crt key to the dch-database-config secret"
                );
            }
        }

        let pool = PgPool::connect_with(options).await.map_err(|e| {
            error!("failed to connect to database: {e}");
            MetaStoreError::Connection("failed to connect to the metadata database".to_string())
        })?;

        Self::init_schema(&pool).await?;

        Ok(Self {
            pool,
            global_tenant_ids,
        })
    }

    async fn init_schema(pool: &PgPool) -> Result<(), MetaStoreError> {
        sqlx::raw_sql(include_str!("../../schema/connections.sql"))
            .execute(pool)
            .await
            .map_err(|e| {
                error!("schema initialization failed: {e}");
                MetaStoreError::Query("failed to initialize database schema".to_string())
            })?;
        Ok(())
    }

    #[tracing::instrument(
        skip_all,
        fields(
        db.system = "postgresql",
        db.operation = "SELECT",
        db.collection.name = "data_connection_types",
        tenant.id = %tenant_id,
        resource.id = %connection_type_id,
        )
    )]
    async fn validate_connection_type<'e, E: sqlx::Executor<'e, Database = sqlx::Postgres>>(
        executor: E,
        global_tenant_ids: &[String],
        tenant_id: &str,
        connection_type_id: &str,
    ) -> Result<(), MetaStoreError> {
        sqlx::query("SELECT 1 FROM data_connection_types WHERE data->'metadata'->>'id' = $1 AND (data->'metadata'->>'tenant_id' = $2 OR data->'metadata'->>'tenant_id' = ANY($3)) FOR SHARE")
            .bind(connection_type_id)
            .bind(tenant_id)
            .bind(global_tenant_ids)
            .fetch_one(executor)
            .await
            .map_err(|e| match e {
                sqlx::Error::RowNotFound => {
                    MetaStoreError::UnprocessableEntity(format!("connection type '{connection_type_id}' not found"))
                }
                e => {
                    error!("failed to validate connection type '{connection_type_id}': {e}");
                    MetaStoreError::Query("failed to validate connection type".to_string())
                }
            })?;
        Ok(())
    }
}

// connection_type_in_use_message renders the error returned when a connection type
// cannot be deleted because connections still reference it. Only the number of
// referencing connections is disclosed: a global connection type may be referenced
// from tenants the caller cannot otherwise see.
fn connection_type_in_use_message(uid: &str, count: i64) -> String {
    let subject = if count == 1 {
        "1 connection still references it".to_string()
    } else {
        format!("{count} connections still reference it")
    };
    format!("cannot delete connection type '{uid}': {subject}; delete the connections first")
}

// deserialize_connection_type deserializes a single stored connection type JSON blob,
// returning the parsed resource or None if it is malformed. A blob that fails to
// deserialize is logged and skipped so a single malformed row does not abort the
// whole listing.
fn deserialize_connection_type(
    value: serde_json::Value,
    global_tenant_ids: &[String],
) -> Option<DataConnectionTypeResource> {
    match serde_json::from_value::<DataConnectionTypeResource>(value.clone()) {
        Ok(mut dct) => {
            if let Some(tenant) = dct.metadata.tenant_id.as_ref()
                && global_tenant_ids.contains(tenant)
            {
                // Discard the tenant field for global connection types
                dct.metadata.tenant_id = None;
            }
            Some(dct)
        },
        Err(e) => {
            let id = value
                .get("metadata")
                .and_then(|m| m.get("id"))
                .and_then(|id| id.as_str())
                .unwrap_or("unknown");
            error!("failed to deserialize connection type {id}: {e}");
            None
        },
    }
}

#[async_trait::async_trait]
impl MetaStoreReader for PgMetaStore {
    #[tracing::instrument(
        skip_all,
        fields(
        db.system = "postgresql",
        db.operation = "SELECT",
        db.collection.name = "data_connections",
        tenant.id = %tenant_id,
        row_count = tracing::field::Empty,
        )
    )]
    async fn get_data_connections(
        &self,
        tenant_id: &str,
    ) -> Result<ResourceList<DataConnectionResource>, MetaStoreError> {
        let rows = sqlx::query("SELECT data FROM data_connections WHERE data->'metadata'->>'tenant_id' = $1")
            .bind(tenant_id)
            .fetch_all(&self.pool)
            .await
            .map_err(|e| {
                error!("failed to list data connections: {e}");
                MetaStoreError::Query("failed to list data connections".to_string())
            })?;

        let items: Vec<DataConnectionResource> = rows
            .iter()
            .map(|row| {
                let json_value: serde_json::Value = row.try_get("data").map_err(|e| {
                    error!("failed to read data connection column: {e}");
                    MetaStoreError::Query("failed to read data connection".to_string())
                })?;
                serde_json::from_value(json_value).map_err(|e| {
                    error!("failed to deserialize data connection: {e}");
                    MetaStoreError::Deserialization("failed to deserialize data connection".to_string())
                })
            })
            .collect::<Result<Vec<_>, _>>()?;

        tracing::Span::current().record("row_count", items.len());

        Ok(ResourceList {
            total_count: items.len(),
            items,
        })
    }

    #[tracing::instrument(
        skip_all,
        fields(
        db.system = "postgresql",
        db.operation = "SELECT",
        db.collection.name = "data_connections",
        tenant.id = %tenant_id,
        resource.id = %uid,
        )
    )]
    async fn get_data_connection(&self, tenant_id: &str, uid: &str) -> Result<DataConnectionResource, MetaStoreError> {
        let row = sqlx::query("SELECT data FROM data_connections WHERE data->'metadata'->>'id' = $1 AND data->'metadata'->>'tenant_id' = $2")
            .bind(uid)
            .bind(tenant_id)
            .fetch_one(&self.pool)
            .await
            .map_err(|e| match e {
                sqlx::Error::RowNotFound => MetaStoreError::ResourceNotFound(format!("data connection '{uid}' not found")),
                e => {
                    error!("failed to get data connection '{uid}': {e}");
                    MetaStoreError::Query("failed to retrieve data connection".to_string())
                }
            })?;

        let json_value: serde_json::Value = row.try_get("data").map_err(|e| {
            error!("failed to read data connection column: {e}");
            MetaStoreError::Query("failed to read data connection".to_string())
        })?;
        serde_json::from_value(json_value).map_err(|e| {
            error!("failed to deserialize data connection: {e}");
            MetaStoreError::Deserialization("failed to deserialize data connection".to_string())
        })
    }

    #[tracing::instrument(
        skip_all,
        fields(
        db.system = "postgresql",
        db.operation = "SELECT",
        db.collection.name = "data_connection_types",
        tenant.id = %tenant_id,
        row_count = tracing::field::Empty,
        )
    )]
    async fn get_data_connection_types(
        &self,
        tenant_id: &str,
    ) -> Result<ResourceList<DataConnectionTypeResource>, MetaStoreError> {
        let rows = sqlx::query("SELECT data FROM data_connection_types WHERE data->'metadata'->>'tenant_id' = $1 OR data->'metadata'->>'tenant_id' = ANY($2)")
            .bind(tenant_id)
            .bind(&self.global_tenant_ids)
            .fetch_all(&self.pool)
            .await
            .map_err(|e| {
                error!("failed to list connection types: {e}");
                MetaStoreError::Query("failed to list connection types".to_string())
            })?;

        let items: Vec<DataConnectionTypeResource> = rows
            .iter()
            .filter_map(|row| {
                let value: serde_json::Value = match row.try_get("data") {
                    Ok(value) => value,
                    Err(e) => {
                        error!("failed to read connection type column: {e}");
                        return None;
                    },
                };
                deserialize_connection_type(value, &self.global_tenant_ids)
            })
            .collect();

        tracing::Span::current().record("row_count", items.len());

        Ok(ResourceList {
            total_count: items.len(),
            items,
        })
    }

    #[tracing::instrument(
        skip_all,
        fields(
        db.system = "postgresql",
        db.operation = "SELECT",
        db.collection.name = "data_connection_types",
        tenant.id = %tenant_id,
        resource.id = %id,
        )
    )]
    async fn get_data_connection_type(
        &self,
        tenant_id: &str,
        id: &str,
    ) -> Result<DataConnectionTypeResource, MetaStoreError> {
        let row = sqlx::query("SELECT data FROM data_connection_types WHERE data->'metadata'->>'id' = $1 AND (data->'metadata'->>'tenant_id' = $2 OR data->'metadata'->>'tenant_id' = ANY($3))")
            .bind(id)
            .bind(tenant_id)
            .bind(&self.global_tenant_ids)
            .fetch_one(&self.pool)
            .await
            .map_err(|e| match e {
                sqlx::Error::RowNotFound => {
                    MetaStoreError::ResourceNotFound(format!("connection type '{id}' not found"))
                },
                e => {
                    error!("failed to get connection type '{id}': {e}");
                    MetaStoreError::Query("failed to retrieve connection type".to_string())
                }
            })?;

        let json_value: serde_json::Value = row.try_get("data").map_err(|e| {
            error!("failed to read connection type column: {e}");
            MetaStoreError::Query("failed to read connection type".to_string())
        })?;
        serde_json::from_value(json_value).map_err(|e| {
            error!("failed to deserialize connection type: {e}");
            MetaStoreError::Deserialization(
                "failed to deserialize connection type; see service logs for details".to_string(),
            )
        })
    }
}

#[async_trait::async_trait]
impl MetaStore for PgMetaStore {
    #[tracing::instrument(
        skip_all,
        fields(
        db.system = "postgresql",
        db.operation = "INSERT",
        db.collection.name = "data_connections",
        tenant.id = %tenant_id,
        )
    )]
    async fn create_data_connection(
        &self,
        tenant_id: &str,
        data_connection: &DataConnection,
    ) -> Result<DataConnectionResource, MetaStoreError> {
        let mut tx = self.pool.begin().await.map_err(|e| {
            error!("failed to begin transaction: {e}");
            MetaStoreError::Query("failed to create data connection".to_string())
        })?;

        Self::validate_connection_type(
            &mut *tx,
            &self.global_tenant_ids,
            tenant_id,
            &data_connection.data_connection_type_id,
        )
        .await?;

        let now = Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let resource = DataConnectionResource {
            metadata: ResourceMetadata {
                id: Uuid::new_v4().to_string(),
                tenant_id: Some(tenant_id.to_string()),
                created_at: now.clone(),
                updated_at: now.clone(),
            },
            resource: data_connection.clone(),
            status: DataConnectionStatus {
                state: DataConnectionState::NotReady,
                message: None,
                updated_at: Some(now.clone()),
            },
        };

        let json_value = serde_json::to_value(&resource).map_err(|e| {
            error!("failed to serialize data connection: {e}");
            MetaStoreError::Serialization("failed to serialize data connection".to_string())
        })?;

        sqlx::query("INSERT INTO data_connections (data) VALUES ($1)")
            .bind(&json_value)
            .execute(&mut *tx)
            .await
            .map_err(map_sqlx_error)?;

        tx.commit().await.map_err(|e| {
            error!("failed to commit transaction: {e}");
            MetaStoreError::Query("failed to create data connection".to_string())
        })?;

        Ok(resource)
    }

    #[tracing::instrument(
        skip_all,
        fields(
        db.system = "postgresql",
        db.operation = "UPDATE",
        db.collection.name = "data_connections",
        tenant.id = %tenant_id,
        resource.id = %uid,
        )
    )]
    async fn update_data_connection(
        &self,
        tenant_id: &str,
        uid: &str,
        update_fn: Arc<dyn Fn(DataConnection) -> Result<DataConnection, MetaStoreError> + Send + Sync>,
    ) -> Result<DataConnectionResource, MetaStoreError> {
        let mut tx = self.pool.begin().await.map_err(|e| {
            error!("failed to begin transaction: {e}");
            MetaStoreError::Query("failed to update data connection".to_string())
        })?;

        let row = sqlx::query("SELECT data FROM data_connections WHERE data->'metadata'->>'id' = $1 AND data->'metadata'->>'tenant_id' = $2 FOR UPDATE")
            .bind(uid)
            .bind(tenant_id)
            .fetch_one(&mut *tx)
            .await
            .map_err(|e| match e {
                sqlx::Error::RowNotFound => MetaStoreError::ResourceNotFound(format!("data connection '{uid}' not found")),
                e => {
                    error!("failed to get data connection '{uid}' for update: {e}");
                    MetaStoreError::Query("failed to update data connection".to_string())
                }
            })?;

        let json_value: serde_json::Value = row.try_get("data").map_err(|e| {
            error!("failed to read data connection column: {e}");
            MetaStoreError::Query("failed to read data connection".to_string())
        })?;
        let existing: DataConnectionResource = serde_json::from_value(json_value).map_err(|e| {
            error!("failed to deserialize data connection: {e}");
            MetaStoreError::Deserialization("failed to deserialize data connection".to_string())
        })?;

        let data_connection = update_fn(existing.resource)?;

        Self::validate_connection_type(
            &mut *tx,
            &self.global_tenant_ids,
            tenant_id,
            &data_connection.data_connection_type_id,
        )
        .await?;

        let now = Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);

        let resource = DataConnectionResource {
            metadata: ResourceMetadata {
                updated_at: now,
                ..existing.metadata
            },
            resource: data_connection,

            // TODO: For now we preserve the same status but since the connection changed we'll need to revalidate the connection and set the connection statud.
            status: existing.status.clone(),
        };

        let json_value = serde_json::to_value(&resource).map_err(|e| {
            error!("failed to serialize data connection: {e}");
            MetaStoreError::Serialization("failed to serialize data connection".to_string())
        })?;

        sqlx::query("UPDATE data_connections SET data = $1 WHERE data->'metadata'->>'id' = $2 AND data->'metadata'->>'tenant_id' = $3")
            .bind(&json_value)
            .bind(uid)
            .bind(tenant_id)
            .execute(&mut *tx)
            .await
            .map_err(|e| {
                error!("failed to update data connection '{uid}': {e}");
                MetaStoreError::Query("failed to update data connection".to_string())
            })?;

        tx.commit().await.map_err(|e| {
            error!("failed to commit transaction: {e}");
            MetaStoreError::Query("failed to update data connection".to_string())
        })?;

        Ok(resource)
    }

    #[tracing::instrument(
        skip_all,
        fields(
        db.system = "postgresql",
        db.operation = "UPDATE",
        db.collection.name = "data_connections",
        tenant.id = %tenant_id,
        resource.id = %uid,
        )
    )]
    async fn update_data_connection_status(
        &self,
        tenant_id: &str,
        uid: &str,
        update_fn: Arc<dyn Fn(DataConnectionStatus) -> Result<DataConnectionStatus, MetaStoreError> + Send + Sync>,
    ) -> Result<DataConnectionResource, MetaStoreError> {
        let mut tx = self.pool.begin().await.map_err(|e| {
            error!("failed to begin transaction: {e}");
            MetaStoreError::Query("failed to update data connection status".to_string())
        })?;

        let row = sqlx::query("SELECT data FROM data_connections WHERE data->'metadata'->>'id' = $1 AND data->'metadata'->>'tenant_id' = $2 FOR UPDATE")
            .bind(uid)
            .bind(tenant_id)
            .fetch_one(&mut *tx)
            .await
            .map_err(|e| match e {
                sqlx::Error::RowNotFound => {
                    MetaStoreError::ResourceNotFound(format!("data connection '{uid}' not found"))
                },
                e => {
                    error!("failed to get data connection '{uid}' for status update: {e}");
                    MetaStoreError::Query("failed to update data connection status".to_string())
                },
            })?;

        let json_value: serde_json::Value = row.try_get("data").map_err(|e| {
            error!("failed to read data connection column: {e}");
            MetaStoreError::Query("failed to read data connection".to_string())
        })?;
        let existing: DataConnectionResource = serde_json::from_value(json_value).map_err(|e| {
            error!("failed to deserialize data connection: {e}");
            MetaStoreError::Deserialization("failed to deserialize data connection".to_string())
        })?;

        let status = update_fn(existing.status)?;
        let now = Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let resource = DataConnectionResource {
            metadata: ResourceMetadata {
                updated_at: now,
                ..existing.metadata
            },
            resource: existing.resource,
            status,
        };

        let json_value = serde_json::to_value(&resource).map_err(|e| {
            error!("failed to serialize data connection: {e}");
            MetaStoreError::Serialization("failed to serialize data connection".to_string())
        })?;

        sqlx::query("UPDATE data_connections SET data = $1 WHERE data->'metadata'->>'id' = $2 AND data->'metadata'->>'tenant_id' = $3")
            .bind(&json_value)
            .bind(uid)
            .bind(tenant_id)
            .execute(&mut *tx)
            .await
            .map_err(|e| {
                error!("failed to update data connection status '{uid}': {e}");
                MetaStoreError::Query("failed to update data connection status".to_string())
            })?;

        tx.commit().await.map_err(|e| {
            error!("failed to commit transaction: {e}");
            MetaStoreError::Query("failed to update data connection status".to_string())
        })?;

        Ok(resource)
    }

    #[tracing::instrument(
        skip_all,
        fields(
        db.system = "postgresql",
        db.operation = "DELETE",
        db.collection.name = "data_connections",
        tenant.id = %tenant_id,
        resource.id = %uid,
        )
    )]
    async fn delete_data_connection(&self, tenant_id: &str, uid: &str) -> Result<(), MetaStoreError> {
        let result = sqlx::query(
            "DELETE FROM data_connections WHERE data->'metadata'->>'id' = $1 AND data->'metadata'->>'tenant_id' = $2",
        )
        .bind(uid)
        .bind(tenant_id)
        .execute(&self.pool)
        .await
        .map_err(|e| {
            error!("failed to delete data connection '{uid}': {e}");
            MetaStoreError::Query("failed to delete data connection".to_string())
        })?;

        if result.rows_affected() == 0 {
            return Err(MetaStoreError::ResourceNotFound(format!(
                "data connection '{uid}' not found"
            )));
        }

        Ok(())
    }

    #[tracing::instrument(
        skip_all,
        fields(
        db.system = "postgresql",
        db.operation = "SELECT",
        db.collection.name = "data_connection_types",
        row_count = tracing::field::Empty,
        )
    )]
    async fn get_all_data_connection_types(&self) -> Result<ResourceList<DataConnectionTypeResource>, MetaStoreError> {
        let rows = sqlx::query("SELECT data FROM data_connection_types")
            .fetch_all(&self.pool)
            .await
            .map_err(|e| {
                error!("failed to list connection types: {e}");
                MetaStoreError::Query("failed to list connection types".to_string())
            })?;

        let items: Vec<DataConnectionTypeResource> = rows
            .iter()
            .map(|row| {
                let json_value: serde_json::Value = row.try_get("data").map_err(|e| {
                    error!("failed to read connection type column: {e}");
                    MetaStoreError::Query("failed to read connection type".to_string())
                })?;
                let mut dct: DataConnectionTypeResource = serde_json::from_value(json_value).map_err(|e| {
                    error!("failed to deserialize connection type: {e}");
                    MetaStoreError::Deserialization(
                        "failed to deserialize connection type; see service logs for details".to_string(),
                    )
                })?;
                if let Some(tenant) = dct.metadata.tenant_id.as_ref()
                    && self.global_tenant_ids.contains(tenant)
                {
                    // Discard the tenant field for global connection types
                    dct.metadata.tenant_id = None;
                }
                Ok(dct)
            })
            .collect::<Result<Vec<_>, _>>()?;

        tracing::Span::current().record("row_count", items.len());

        Ok(ResourceList {
            total_count: items.len(),
            items,
        })
    }

    #[tracing::instrument(
        skip_all,
        fields(
        db.system = "postgresql",
        db.operation = "INSERT",
        db.collection.name = "data_connection_types",
        tenant.id = %tenant_id,
        )
    )]
    async fn create_data_connection_type(
        &self,
        tenant_id: &str,
        data_connection_type: &DataConnectionType,
    ) -> Result<DataConnectionTypeResource, MetaStoreError> {
        let now = Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let resource = DataConnectionTypeResource {
            metadata: ResourceMetadata {
                id: Uuid::new_v4().to_string(),
                tenant_id: Some(tenant_id.to_string()),
                created_at: now.clone(),
                updated_at: now,
            },
            resource: data_connection_type.clone(),
            status: Default::default(),
        };

        let json_value = serde_json::to_value(&resource).map_err(|e| {
            error!("failed to serialize connection type: {e}");
            MetaStoreError::Serialization("failed to serialize connection type".to_string())
        })?;

        sqlx::query("INSERT INTO data_connection_types (data) VALUES ($1)")
            .bind(&json_value)
            .execute(&self.pool)
            .await
            .map_err(|e| match map_sqlx_error(e) {
                MetaStoreError::Conflict(_) => MetaStoreError::Conflict(format!(
                    "a connection type named '{}' already exists for this tenant",
                    data_connection_type.name
                )),
                other => other,
            })?;

        Ok(resource)
    }

    #[tracing::instrument(
        skip_all,
        fields(
        db.system = "postgresql",
        db.operation = "UPDATE",
        db.collection.name = "data_connection_types",
        tenant.id = %tenant_id,
        resource.id = %uid,
        )
    )]
    async fn update_data_connection_type(
        &self,
        tenant_id: &str,
        uid: &str,
        update_fn: Arc<dyn Fn(DataConnectionType) -> Result<DataConnectionType, MetaStoreError> + Send + Sync>,
    ) -> Result<DataConnectionTypeResource, MetaStoreError> {
        let mut tx = self.pool.begin().await.map_err(|e| {
            error!("failed to begin transaction: {e}");
            MetaStoreError::Query("failed to update connection type".to_string())
        })?;

        let row = sqlx::query("SELECT data FROM data_connection_types WHERE data->'metadata'->>'id' = $1 AND data->'metadata'->>'tenant_id' = $2 FOR UPDATE")
            .bind(uid)
            .bind(tenant_id)
            .fetch_one(&mut *tx)
            .await
            .map_err(|e| match e {
                sqlx::Error::RowNotFound => MetaStoreError::ResourceNotFound(format!("connection type '{uid}' not found")),
                e => {
                    error!("failed to get connection type '{uid}' for update: {e}");
                    MetaStoreError::Query("failed to update connection type".to_string())
                }
            })?;

        let json_value: serde_json::Value = row.try_get("data").map_err(|e| {
            error!("failed to read connection type column: {e}");
            MetaStoreError::Query("failed to read connection type".to_string())
        })?;
        let existing: DataConnectionTypeResource = serde_json::from_value(json_value).map_err(|e| {
            error!("failed to deserialize connection type: {e}");
            MetaStoreError::Deserialization(
                "failed to deserialize connection type; see service logs for details".to_string(),
            )
        })?;

        let data_connection_type = update_fn(existing.resource)?;
        let now = Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);

        let resource = DataConnectionTypeResource {
            metadata: ResourceMetadata {
                updated_at: now,
                ..existing.metadata
            },
            resource: data_connection_type,
            status: existing.status.clone(),
        };

        let json_value = serde_json::to_value(&resource).map_err(|e| {
            error!("failed to serialize connection type: {e}");
            MetaStoreError::Serialization("failed to serialize connection type".to_string())
        })?;

        sqlx::query("UPDATE data_connection_types SET data = $1 WHERE data->'metadata'->>'id' = $2 AND data->'metadata'->>'tenant_id' = $3")
            .bind(&json_value)
            .bind(uid)
            .bind(tenant_id)
            .execute(&mut *tx)
            .await
            .map_err(|e| {
                error!("failed to update connection type '{uid}': {e}");
                MetaStoreError::Query("failed to update connection type".to_string())
            })?;

        tx.commit().await.map_err(|e| {
            error!("failed to commit transaction: {e}");
            MetaStoreError::Query("failed to update connection type".to_string())
        })?;

        Ok(resource)
    }

    #[tracing::instrument(
        skip_all,
        fields(
        db.system = "postgresql",
        db.operation = "UPDATE",
        db.collection.name = "data_connection_types",
        resource.id = %uid,
        )
    )]
    async fn update_data_connection_type_status(
        &self,
        uid: &str,
        update_fn: Arc<
            dyn Fn(DataConnectionTypeStatus) -> Result<DataConnectionTypeStatus, MetaStoreError> + Send + Sync,
        >,
    ) -> Result<DataConnectionTypeResource, MetaStoreError> {
        let mut tx = self.pool.begin().await.map_err(|e| {
            error!("failed to begin transaction: {e}");
            MetaStoreError::Query("failed to update connection type status".to_string())
        })?;

        let row = sqlx::query("SELECT data FROM data_connection_types WHERE data->'metadata'->>'id' = $1 FOR UPDATE")
            .bind(uid)
            .fetch_one(&mut *tx)
            .await
            .map_err(|e| match e {
                sqlx::Error::RowNotFound => {
                    MetaStoreError::ResourceNotFound(format!("connection type '{uid}' not found"))
                },
                e => {
                    error!("failed to get connection type '{uid}' for status update: {e}");
                    MetaStoreError::Query("failed to update connection type status".to_string())
                },
            })?;

        let json_value: serde_json::Value = row.try_get("data").map_err(|e| {
            error!("failed to read connection type column: {e}");
            MetaStoreError::Query("failed to read connection type".to_string())
        })?;
        let existing: DataConnectionTypeResource = serde_json::from_value(json_value).map_err(|e| {
            error!("failed to deserialize connection type: {e}");
            MetaStoreError::Deserialization(
                "failed to deserialize connection type; see service logs for details".to_string(),
            )
        })?;

        let status = update_fn(existing.status)?;
        let now = Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let resource = DataConnectionTypeResource {
            metadata: ResourceMetadata {
                updated_at: now,
                ..existing.metadata
            },
            resource: existing.resource,
            status,
        };

        let json_value = serde_json::to_value(&resource).map_err(|e| {
            error!("failed to serialize connection type: {e}");
            MetaStoreError::Serialization("failed to serialize connection type".to_string())
        })?;

        sqlx::query("UPDATE data_connection_types SET data = $1 WHERE data->'metadata'->>'id' = $2")
            .bind(&json_value)
            .bind(uid)
            .execute(&mut *tx)
            .await
            .map_err(|e| {
                error!("failed to update connection type status '{uid}': {e}");
                MetaStoreError::Query("failed to update connection type status".to_string())
            })?;

        tx.commit().await.map_err(|e| {
            error!("failed to commit transaction: {e}");
            MetaStoreError::Query("failed to update connection type status".to_string())
        })?;

        Ok(resource)
    }

    #[tracing::instrument(
        skip_all,
        fields(
        db.system = "postgresql",
        db.operation = "DELETE",
        db.collection.name = "data_connection_types",
        tenant.id = %tenant_id,
        resource.id = %uid,
        )
    )]
    // Refuses to delete a connection type while connections still reference it,
    // which would leave those connections pointing at a type that no longer exists.
    //
    // Locking the type row before counting is what makes the check race-free.
    // create_data_connection and update_data_connection both take FOR SHARE on the
    // row of the type they are about to reference, in the same transaction as the
    // write, so FOR UPDATE here is mutually exclusive with them:
    //
    //   - a create that commits first is visible to the count below, which then
    //     refuses the delete;
    //   - a create that arrives while this transaction holds the lock blocks, and
    //     once this transaction commits its FOR SHARE matches no row, so it fails
    //     validation with "connection type not found" instead of writing an orphan.
    //
    // The count therefore has to run inside this transaction and after the lock.
    // It relies on READ COMMITTED (the default): each statement takes a fresh
    // snapshot, so the count sees connections committed while we waited on the lock.
    async fn delete_data_connection_type(&self, tenant_id: &str, uid: &str) -> Result<(), MetaStoreError> {
        let mut tx = self.pool.begin().await.map_err(|e| {
            error!("failed to begin transaction: {e}");
            MetaStoreError::Query("failed to delete connection type".to_string())
        })?;

        sqlx::query(
            "SELECT 1 FROM data_connection_types \
             WHERE data->'metadata'->>'id' = $1 AND data->'metadata'->>'tenant_id' = $2 FOR UPDATE",
        )
        .bind(uid)
        .bind(tenant_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| match e {
            sqlx::Error::RowNotFound => MetaStoreError::ResourceNotFound(format!("connection type '{uid}' not found")),
            e => {
                error!("failed to lock connection type '{uid}' for delete: {e}");
                MetaStoreError::Query("failed to delete connection type".to_string())
            },
        })?;

        // Deliberately not filtered by tenant. A global connection type is visible to
        // every tenant, so the connections referencing it may live in any of them;
        // scoping this to the caller's tenant would let a global type be deleted out
        // from under other tenants' connections.
        let count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM data_connections WHERE data->'resource'->>'data_connection_type_id' = $1",
        )
        .bind(uid)
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| {
            error!("failed to count connections referencing connection type '{uid}': {e}");
            MetaStoreError::Query("failed to delete connection type".to_string())
        })?;

        if count > 0 {
            return Err(MetaStoreError::Conflict(connection_type_in_use_message(uid, count)));
        }

        let result = sqlx::query(
            "DELETE FROM data_connection_types WHERE data->'metadata'->>'id' = $1 AND data->'metadata'->>'tenant_id' = $2",
        )
        .bind(uid)
        .bind(tenant_id)
        .execute(&mut *tx)
        .await
        .map_err(|e| {
            error!("failed to delete connection type '{uid}': {e}");
            MetaStoreError::Query("failed to delete connection type".to_string())
        })?;

        if result.rows_affected() == 0 {
            return Err(MetaStoreError::ResourceNotFound(format!(
                "connection type '{uid}' not found"
            )));
        }

        tx.commit().await.map_err(|e| {
            error!("failed to commit transaction: {e}");
            MetaStoreError::Query("failed to delete connection type".to_string())
        })?;

        Ok(())
    }
}

#[async_trait::async_trait]
impl FlightDiscoveryStore for PgMetaStore {
    async fn create_flight_service(
        &self,
        flight_service: &FlightService,
    ) -> Result<FlightServiceResource, MetaStoreError> {
        let now = Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let resource = FlightServiceResource {
            metadata: ResourceMetadata {
                id: Uuid::new_v4().to_string(),
                tenant_id: None,
                created_at: now.clone(),
                updated_at: now,
            },
            resource: flight_service.clone(),
        };

        let json_value = serde_json::to_value(&resource).map_err(|e| {
            error!("failed to serialize flight service: {e}");
            MetaStoreError::Serialization("failed to serialize flight service".to_string())
        })?;

        sqlx::query("INSERT INTO flight_services (data) VALUES ($1)")
            .bind(&json_value)
            .execute(&self.pool)
            .await
            .map_err(|e| match map_sqlx_error(e) {
                MetaStoreError::Conflict(_) => MetaStoreError::Conflict(format!(
                    "a flight service named '{}' already exists in namespace '{}'",
                    flight_service.name, flight_service.namespace
                )),
                other => other,
            })?;

        Ok(resource)
    }

    async fn get_all_flight_services(&self) -> Result<ResourceList<FlightServiceResource>, MetaStoreError> {
        let rows = sqlx::query("SELECT data FROM flight_services")
            .fetch_all(&self.pool)
            .await
            .map_err(|e| {
                error!("failed to list flight services: {e}");
                MetaStoreError::Query("failed to list flight services".to_string())
            })?;

        let items: Vec<FlightServiceResource> = rows
            .iter()
            .map(|row| {
                let json_value: serde_json::Value = row.try_get("data").map_err(|e| {
                    error!("failed to read flight service column: {e}");
                    MetaStoreError::Query("failed to read flight service".to_string())
                })?;
                serde_json::from_value(json_value).map_err(|e| {
                    error!("failed to deserialize flight service: {e}");
                    MetaStoreError::Deserialization("failed to deserialize flight service".to_string())
                })
            })
            .collect::<Result<Vec<_>, _>>()?;

        Ok(ResourceList {
            total_count: items.len(),
            items,
        })
    }

    async fn get_flight_service_by_connector(&self, connector: &str) -> Result<FlightServiceResource, MetaStoreError> {
        let row =
            sqlx::query("SELECT data FROM flight_services WHERE data->'resource'->'supported_connectors' @> $1::jsonb")
                .bind(serde_json::json!([connector]))
                .fetch_one(&self.pool)
                .await
                .map_err(|e| match e {
                    sqlx::Error::RowNotFound => {
                        MetaStoreError::ResourceNotFound(format!("no flight service supports connector '{connector}'"))
                    },
                    e => {
                        error!("failed to find flight service for connector '{connector}': {e}");
                        MetaStoreError::Query("failed to retrieve flight service".to_string())
                    },
                })?;

        let json_value: serde_json::Value = row.try_get("data").map_err(|e| {
            error!("failed to read flight service column: {e}");
            MetaStoreError::Query("failed to read flight service".to_string())
        })?;
        serde_json::from_value(json_value).map_err(|e| {
            error!("failed to deserialize flight service: {e}");
            MetaStoreError::Deserialization("failed to deserialize flight service".to_string())
        })
    }

    async fn get_flight_service(&self, id: &str) -> Result<FlightServiceResource, MetaStoreError> {
        let row = sqlx::query("SELECT data FROM flight_services WHERE data->'metadata'->>'id' = $1")
            .bind(id)
            .fetch_one(&self.pool)
            .await
            .map_err(|e| match e {
                sqlx::Error::RowNotFound => {
                    MetaStoreError::ResourceNotFound(format!("flight service '{id}' not found"))
                },
                e => {
                    error!("failed to get flight service '{id}': {e}");
                    MetaStoreError::Query("failed to retrieve flight service".to_string())
                },
            })?;

        let json_value: serde_json::Value = row.try_get("data").map_err(|e| {
            error!("failed to read flight service column: {e}");
            MetaStoreError::Query("failed to read flight service".to_string())
        })?;
        serde_json::from_value(json_value).map_err(|e| {
            error!("failed to deserialize flight service: {e}");
            MetaStoreError::Deserialization("failed to deserialize flight service".to_string())
        })
    }

    async fn update_flight_service(
        &self,
        id: &str,
        update_fn: Arc<dyn Fn(FlightService) -> Result<FlightService, MetaStoreError> + Send + Sync>,
    ) -> Result<FlightServiceResource, MetaStoreError> {
        let mut tx = self.pool.begin().await.map_err(|e| {
            error!("failed to begin transaction: {e}");
            MetaStoreError::Query("failed to update flight service".to_string())
        })?;

        let row = sqlx::query("SELECT data FROM flight_services WHERE data->'metadata'->>'id' = $1 FOR UPDATE")
            .bind(id)
            .fetch_one(&mut *tx)
            .await
            .map_err(|e| match e {
                sqlx::Error::RowNotFound => {
                    MetaStoreError::ResourceNotFound(format!("flight service '{id}' not found"))
                },
                e => {
                    error!("failed to get flight service '{id}' for update: {e}");
                    MetaStoreError::Query("failed to update flight service".to_string())
                },
            })?;

        let json_value: serde_json::Value = row.try_get("data").map_err(|e| {
            error!("failed to read flight service column: {e}");
            MetaStoreError::Query("failed to read flight service".to_string())
        })?;
        let mut existing: FlightServiceResource = serde_json::from_value(json_value).map_err(|e| {
            error!("failed to deserialize flight service: {e}");
            MetaStoreError::Deserialization("failed to deserialize flight service".to_string())
        })?;

        let id = existing.metadata.id.clone();
        let service = update_fn(existing.resource)?;

        let now = Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        existing.metadata.updated_at = now;
        existing.resource = service;

        let json_value = serde_json::to_value(&existing).map_err(|e| {
            error!("failed to serialize flight service: {e}");
            MetaStoreError::Serialization("failed to serialize flight service".to_string())
        })?;

        sqlx::query("UPDATE flight_services SET data = $1 WHERE data->'metadata'->>'id' = $2")
            .bind(&json_value)
            .bind(&id)
            .execute(&mut *tx)
            .await
            .map_err(|e| {
                error!("failed to update flight service '{id}': {e}");
                MetaStoreError::Query("failed to update flight service".to_string())
            })?;

        tx.commit().await.map_err(|e| {
            error!("failed to commit transaction: {e}");
            MetaStoreError::Query("failed to update flight service".to_string())
        })?;

        Ok(existing)
    }

    async fn delete_flight_service(&self, id: &str) -> Result<FlightServiceResource, MetaStoreError> {
        let row = sqlx::query("DELETE FROM flight_services WHERE data->'metadata'->>'id' = $1 RETURNING data")
            .bind(id)
            .fetch_one(&self.pool)
            .await
            .map_err(|e| match e {
                sqlx::Error::RowNotFound => {
                    MetaStoreError::ResourceNotFound(format!("flight service '{id}' not found"))
                },
                e => {
                    error!("failed to delete flight service '{id}': {e}");
                    MetaStoreError::Query("failed to delete flight service".to_string())
                },
            })?;

        let json_value: serde_json::Value = row.try_get("data").map_err(|e| {
            error!("failed to read flight service column: {e}");
            MetaStoreError::Query("failed to read flight service".to_string())
        })?;
        serde_json::from_value(json_value).map_err(|e| {
            error!("failed to deserialize flight service: {e}");
            MetaStoreError::Deserialization("failed to deserialize flight service".to_string())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Clone, Default)]
    struct CaptureWriter(Arc<std::sync::Mutex<Vec<u8>>>);

    impl std::io::Write for CaptureWriter {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn test_invalid_database_url_does_not_log_credentials() {
        use tracing::instrument::WithSubscriber;

        let captured = CaptureWriter::default();
        let writer = captured.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_max_level(tracing::Level::TRACE)
            .with_writer(move || writer.clone())
            .finish();
        // SQLx includes the invalid sslmode value in its parsing error. A
        // misplaced credential must not be echoed into service or test logs.
        let config = DatabaseConfig {
            url: DatabaseUrl::from("postgresql://user@localhost/db?sslmode=dummy-credential-sentinel"),
        };
        let result = PgMetaStore::new(config, vec![]).with_subscriber(subscriber).await;
        assert!(matches!(result, Err(MetaStoreError::Connection(_))));

        let output = String::from_utf8(captured.0.lock().unwrap().clone()).unwrap();
        assert!(output.contains("invalid database URL"));
        assert!(
            !output.contains("dummy-credential-sentinel"),
            "database URL parsing leaked a credential"
        );
    }

    #[test]
    fn test_database_config_deserialize_json() {
        let json = r#"{"url": "postgresql://user:pass@localhost:5432/testdb"}"#;
        let config: DatabaseConfig = serde_json::from_str(json).unwrap();
        assert_eq!(config.url.expose(), "postgresql://user:pass@localhost:5432/testdb");
    }

    #[test]
    fn test_database_config_deserialize_missing_url() {
        let json = r#"{}"#;
        let result = serde_json::from_str::<DatabaseConfig>(json);
        assert!(result.is_err());
        let err = result.unwrap_err().to_string();
        assert!(err.contains("url"), "expected error about 'url', got: {err}");
    }

    #[test]
    fn test_database_config_debug() {
        let config = DatabaseConfig {
            url: DatabaseUrl::from("postgresql://localhost/db"),
        };
        let debug = format!("{:?}", config);
        assert!(debug.contains("DatabaseConfig"));
        assert!(debug.contains("postgresql://localhost/db"));
    }

    #[test]
    fn test_database_url_display_and_debug_mask_password() {
        let url = DatabaseUrl::from("postgresql://user:secret@localhost:5432/db");
        assert_eq!(url.to_string(), "postgresql://user:***@localhost:5432/db");
        assert_eq!(format!("{url:?}"), "postgresql://user:***@localhost:5432/db");
        assert_eq!(url.expose(), "postgresql://user:secret@localhost:5432/db");
    }

    #[test]
    fn test_database_config_debug_masks_password() {
        let config = DatabaseConfig {
            url: DatabaseUrl::from("postgresql://user:secret@localhost:5432/db"),
        };
        let debug = format!("{:?}", config);
        assert!(debug.contains("user:***@localhost"));
        assert!(!debug.contains("secret"));
    }

    #[test]
    fn test_redact_db_url_masks_password() {
        assert_eq!(
            redact_db_url("postgresql://user:secret@localhost:5432/db"),
            "postgresql://user:***@localhost:5432/db"
        );
    }

    #[test]
    fn test_redact_db_url_masks_unparsable_url() {
        assert_eq!(
            redact_db_url("postgresql://user:secret@localhost:invalid/db"),
            "[REDACTED DATABASE URL]"
        );
    }

    #[test]
    fn test_redact_db_url_masks_query_password() {
        assert_eq!(
            redact_db_url("postgresql://localhost/db?password=secret"),
            "[REDACTED DATABASE URL]"
        );
    }

    #[test]
    fn test_redact_db_url_masks_percent_encoded_query_password_key() {
        assert_eq!(
            redact_db_url("postgresql://localhost/db?pass%77ord=secret"),
            "[REDACTED DATABASE URL]"
        );
    }

    #[test]
    fn test_redact_db_url_masks_userinfo_and_query_password() {
        assert_eq!(
            redact_db_url("postgresql://user:secret@localhost/db?password=query-secret"),
            "[REDACTED DATABASE URL]"
        );
    }

    #[test]
    fn test_redact_db_url_without_password() {
        assert_eq!(
            redact_db_url("postgresql://user@localhost:5432/db"),
            "postgresql://user@localhost:5432/db"
        );
    }

    #[test]
    fn test_redact_db_url_without_userinfo() {
        assert_eq!(
            redact_db_url("postgresql://localhost:5432/db"),
            "postgresql://localhost:5432/db"
        );
    }

    #[test]
    fn test_redact_db_url_at_in_query_is_not_userinfo() {
        assert_eq!(
            redact_db_url("postgresql://localhost:5432/db?x:y@z"),
            "postgresql://localhost:5432/db?x:y@z"
        );
    }

    #[test]
    fn test_redact_db_url_at_in_path_is_not_userinfo() {
        assert_eq!(
            redact_db_url("postgresql://localhost:5432/d:b@x"),
            "postgresql://localhost:5432/d:b@x"
        );
    }

    #[test]
    fn test_redact_db_url_at_in_fragment_is_not_userinfo() {
        assert_eq!(
            redact_db_url("postgresql://localhost:5432/db#a:b@c"),
            "postgresql://localhost:5432/db#a:b@c"
        );
    }

    #[test]
    fn test_redact_db_url_masks_password_with_at_in_query() {
        assert_eq!(
            redact_db_url("postgresql://user:pass@host:5432/db?a:b@c"),
            "postgresql://user:***@host:5432/db?a:b@c"
        );
    }

    fn valid_connection_type_json(id: &str, tenant_id: Option<&str>) -> serde_json::Value {
        let mut metadata = serde_json::json!({
            "id": id,
            "created_at": "2024-01-01T00:00:00Z",
            "updated_at": "2024-01-01T00:00:00Z",
        });
        if let Some(tenant) = tenant_id {
            metadata["tenant_id"] = serde_json::json!(tenant);
        }
        serde_json::json!({
            "metadata": metadata,
            "resource": {
                "name": "pg",
                "provider": "postgres",
                "credentials_fields": [],
            },
        })
    }

    #[test]
    fn test_deserialize_connection_type_valid() {
        let a = deserialize_connection_type(valid_connection_type_json("a", None), &["global".to_string()]);
        let b = deserialize_connection_type(valid_connection_type_json("b", None), &["global".to_string()]);
        assert!(a.is_some());
        assert!(b.is_some());
    }

    #[test]
    fn test_deserialize_connection_type_skips_invalid() {
        // Blob is missing the required `resource.name` field.
        let invalid = serde_json::json!({
            "metadata": {
                "id": "bad-1",
                "created_at": "2024-01-01T00:00:00Z",
                "updated_at": "2024-01-01T00:00:00Z",
            },
            "resource": {
                "provider": "postgres",
                "credentials_fields": [],
            },
        });
        assert!(deserialize_connection_type(invalid, &["global".to_string()]).is_none());

        let good = deserialize_connection_type(valid_connection_type_json("good-1", None), &["global".to_string()]);
        assert_eq!(good.unwrap().metadata.id, "good-1");
    }

    #[test]
    fn test_connection_type_in_use_message_singular() {
        let msg = connection_type_in_use_message("ct-1", 1);
        assert!(msg.contains("ct-1"), "got: {msg}");
        assert!(msg.contains("1 connection still references it"), "got: {msg}");
        assert!(msg.contains("delete the connections first"), "got: {msg}");
    }

    #[test]
    fn test_connection_type_in_use_message_plural() {
        let msg = connection_type_in_use_message("ct-1", 3);
        assert!(msg.contains("3 connections still reference it"), "got: {msg}");
    }

    #[test]
    fn test_connection_type_in_use_message_discloses_no_connection_names() {
        // The count alone: a global connection type may be referenced from tenants
        // the caller cannot otherwise see.
        let msg = connection_type_in_use_message("ct-1", 2);
        assert!(!msg.contains('('), "expected no name list, got: {msg}");
    }

    #[test]
    fn test_deserialize_connection_type_scrubs_global_tenants() {
        let globals = ["dch".to_string(), "global".to_string()];
        let service = deserialize_connection_type(valid_connection_type_json("s", Some("dch")), &globals);
        let global = deserialize_connection_type(valid_connection_type_json("g", Some("global")), &globals);
        let tenant = deserialize_connection_type(valid_connection_type_json("t", Some("tenant-a")), &globals);
        assert_eq!(service.unwrap().metadata.tenant_id, None);
        assert_eq!(global.unwrap().metadata.tenant_id, None);
        assert_eq!(tenant.unwrap().metadata.tenant_id, Some("tenant-a".to_string()));
    }
}
