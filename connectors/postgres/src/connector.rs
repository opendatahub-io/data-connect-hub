use std::sync::Arc;

use arrow::array::ArrayRef;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use commons::api::connections::DataConnectionResource;
use commons::api::connector::{DataReader, QueryOutput, TableInfo};
use commons::api::connector::{Query, QueryOptions};
use commons::api::errors::ConnectorError;

use futures::StreamExt;

use commons::api::connector::CredentialsResolver;
use commons::api::connector::FlightConnector;
use commons::utils::config::ConnectorConfig;
use moka::future::Cache;
use sqlx::Acquire;
use sqlx::postgres::{PgColumn, PgConnectOptions, PgRow, PgSslMode};
use sqlx::{AssertSqlSafe, SqlSafeStr};
use sqlx::{Column, Executor, PgPool, Row, Statement, TypeInfo};
use sqlx_fips as sqlx;
use std::collections::HashMap;
use std::str::FromStr;
use std::time::Duration;
use tracing::info;

use crate::types;

const PG_READ_ONLY_SQL_TRANSACTION: &str = "25006";
const PG_QUERY_CANCELED: &str = "57014";
const KEY_URI: &str = "URI";
const KEY_CA_CERT: &str = "CA_CERT";
const KEY_CLIENT_CERT: &str = "CLIENT_CERT";
const KEY_CLIENT_KEY: &str = "CLIENT_KEY";

pub(crate) fn map_sqlx_error(e: sqlx::Error) -> ConnectorError {
    if let sqlx::Error::Database(ref db_err) = e
        && db_err.code().as_deref() == Some(PG_READ_ONLY_SQL_TRANSACTION)
    {
        return ConnectorError::InvalidRequest("data source is read-only".to_string());
    }
    if let sqlx::Error::Database(ref db_err) = e
        && db_err.code().as_deref() == Some(PG_QUERY_CANCELED)
        && db_err.message().contains("statement timeout")
    {
        return ConnectorError::InvalidRequest("query exceeded the statement timeout".to_string());
    }
    ConnectorError::SQLError(e.to_string())
}

pub struct PgConnector {
    pools: Cache<String, PgPool>,
    config: ConnectorConfig,
}

fn pg_connect_options(
    credentials: &HashMap<String, String>,
    config: &ConnectorConfig,
) -> Result<PgConnectOptions, ConnectorError> {
    let url = credentials
        .get(KEY_URI)
        .filter(|url| !url.is_empty())
        .ok_or_else(|| ConnectorError::ConnectionError(format!("'{KEY_URI}' credential is required")))?;

    let parsed_url = url::Url::parse(url.as_str())
        .map_err(|e| ConnectorError::ConnectionError(format!("invalid PostgreSQL URL: {e}")))?;
    if parsed_url.password().is_some() || parsed_url.query_pairs().any(|(key, _)| key == "password") {
        return Err(ConnectorError::ConnectionError(
            "'URI' must not contain a password; use CLIENT_CERT and CLIENT_KEY instead".to_string(),
        ));
    }

    let mut options = PgConnectOptions::from_str(url.as_str())
        .map_err(|e| ConnectorError::ConnectionError(format!("invalid PostgreSQL URL: {e}")))?;

    if !matches!(options.get_ssl_mode(), PgSslMode::VerifyFull) {
        return Err(ConnectorError::ConnectionError(
            "'URI' must set sslmode=verify-full".to_string(),
        ));
    }

    let ca_cert = credentials
        .get(KEY_CA_CERT)
        .filter(|cert| !cert.is_empty())
        .ok_or_else(|| ConnectorError::ConnectionError(format!("'{KEY_CA_CERT}' credential is required")))?;
    options = options.ssl_root_cert_from_pem(ca_cert.as_bytes().to_vec());

    let client_cert = credentials.get(KEY_CLIENT_CERT).filter(|cert| !cert.is_empty());
    let client_key = credentials.get(KEY_CLIENT_KEY).filter(|key| !key.is_empty());

    match (client_cert, client_key) {
        (Some(cert), Some(key)) => {
            options = options
                .ssl_client_cert_from_pem(cert.as_bytes())
                .ssl_client_key_from_pem(key.as_bytes());
        },
        (None, None) => {},
        (Some(_), None) => {
            return Err(ConnectorError::ConnectionError(format!(
                "'{KEY_CLIENT_CERT}' and '{KEY_CLIENT_KEY}' must be provided together"
            )));
        },
        (None, Some(_)) => {
            return Err(ConnectorError::ConnectionError(format!(
                "'{KEY_CLIENT_CERT}' and '{KEY_CLIENT_KEY}' must be provided together"
            )));
        },
    }

    // Appended last so it wins over any `options` in the URI; 0 disables it.
    // Deliberately no idle_in_transaction_session_timeout: PostgreSQL goes idle
    // once the result tail fits in socket buffers, so it would abort readers
    // that are still making progress. Flight's idle timeout bounds stalls.
    options = options.options([(
        "statement_timeout",
        format!("{}ms", config.request_timeout().as_millis()),
    )]);

    Ok(options)
}

const PROVIDER: &str = "postgres";

impl PgConnector {
    pub fn new(cache_ttl: Duration, cache_idle: Duration, cache_max_capacity: u64, config: ConnectorConfig) -> Self {
        Self {
            pools: Cache::builder()
                .time_to_live(cache_ttl)
                .time_to_idle(cache_idle)
                .max_capacity(cache_max_capacity)
                .build(),
            config,
        }
    }
}
#[async_trait::async_trait]
impl FlightConnector for PgConnector {
    fn provider(&self) -> String {
        PROVIDER.to_string()
    }

    fn description(&self) -> String {
        "PostgreSQL connector".to_string()
    }

    #[tracing::instrument(
        skip_all,
        fields(
        connector.provider = PROVIDER,
        connection.id = %data_connection.metadata.id,
        )
    )]
    async fn get_reader(
        &self,
        data_connection: &DataConnectionResource,
        credentials_resolver: &dyn CredentialsResolver,
    ) -> Result<Arc<dyn DataReader>, ConnectorError> {
        info!("Creating Postgres reader");

        let connection_timeout = self.config.connection_timeout();
        let config = self.config.clone();
        let cache_key = data_connection.metadata.id.clone();

        let pool = self
            .pools
            .try_get_with(cache_key, async {
                let credentials = credentials_resolver.resolve(data_connection).await?;
                let options = pg_connect_options(&credentials, &config)?;

                sqlx::pool::PoolOptions::<sqlx::Postgres>::new()
                    .acquire_timeout(connection_timeout)
                    .connect_with(options)
                    .await
                    .map_err(|e| ConnectorError::ConnectionError(format!("unable to connect to PostgreSQL: {e}")))
            })
            .await
            .map_err(|e| Arc::try_unwrap(e).unwrap_or_else(|arc| (*arc).clone()))?;

        Ok(Arc::new(PgReader { pool }))
    }
}

pub struct PgReader {
    pool: PgPool,
}

// SQLx pings a returned connection, which drains any pending PostgreSQL rows
// before freeing the pool slot. Retire a read dropped with rows still in
// flight instead. After the last row or a server error, nothing is pending.
struct ReadGuard {
    connection: sqlx::pool::PoolConnection<sqlx::Postgres>,
    reusable: bool,
}

impl Drop for ReadGuard {
    fn drop(&mut self) {
        if !self.reusable {
            self.connection.close_on_drop();
        }
    }
}

fn read_error(reusable: &mut bool, error: sqlx::Error) -> ConnectorError {
    *reusable = matches!(error, sqlx::Error::Database(_));
    map_sqlx_error(error)
}

#[async_trait::async_trait]
impl DataReader for PgReader {
    fn provider(&self) -> String {
        PROVIDER.to_string()
    }

    #[tracing::instrument(skip_all, fields(connector.provider = PROVIDER))]
    async fn schema(&self, query: &str) -> Result<Arc<Query>, ConnectorError> {
        let statement = self
            .pool
            .prepare(AssertSqlSafe(query.to_string()).into_sql_str())
            .await
            .map_err(map_sqlx_error)?;

        let fields: Vec<Field> = statement
            .columns()
            .iter()
            .map(|col| {
                column_arrow_type(col)
                    .map(|data_type| Field::new(col.name(), data_type, true))
                    .ok_or_else(|| types::unsupported_type_error(col.name(), col.type_info().name()))
            })
            .collect::<Result<_, _>>()?;

        Ok(Arc::new(Query::new(query.to_owned(), Arc::new(Schema::new(fields)))))
    }

    #[tracing::instrument(skip_all, fields(connector.provider = PROVIDER, batch_size = options.batch_size))]
    async fn read_tabular(&self, query: Arc<Query>, options: &QueryOptions) -> QueryOutput {
        let pool = self.pool.clone();
        let schema = query.schema.clone();
        let query = query.query.clone();
        let batch_size = options.batch_size;

        let stream = async_stream::try_stream! {
            let mut guard = ReadGuard {
                connection: pool.acquire().await.map_err(|e| ConnectorError::ConnectionError(e.to_string()))?,
                reusable: false,
            };
            let mut tx = guard.connection.begin().await.map_err(|e| read_error(&mut guard.reusable, e))?;
            sqlx::query("SET TRANSACTION READ ONLY")
                .execute(&mut *tx)
                .await
                .map_err(|e| read_error(&mut guard.reusable, e))?;

            {
                let mut rows = sqlx::query(AssertSqlSafe(query)).fetch(&mut *tx);
                let mut chunk = Vec::with_capacity(batch_size);

                while let Some(row) = rows.next().await {
                    chunk.push(row.map_err(|e| read_error(&mut guard.reusable, e))?);

                    if chunk.len() >= batch_size {
                        yield rows_to_batch(&schema, &chunk)?;
                        chunk.clear();
                    }
                }
                guard.reusable = true;

                if !chunk.is_empty() {
                    yield rows_to_batch(&schema, &chunk)?;
                }
            }

            tx.commit().await.map_err(map_sqlx_error)?;
        };

        Ok(Box::pin(stream))
    }

    #[tracing::instrument(skip_all, fields(connector.provider = PROVIDER))]
    async fn check_connection(&self) -> Result<(), ConnectorError> {
        sqlx::query("SELECT 1")
            .execute(&self.pool)
            .await
            .map_err(|_| ConnectorError::ConnectionError("PostgreSQL connection check failed".to_string()))?;
        Ok(())
    }

    #[tracing::instrument(
        skip_all,
        fields(
        connector.provider = PROVIDER,
        include_schema = include_schema,
        row_count = tracing::field::Empty,
        )
    )]
    async fn list_tables(
        &self,
        table_name_filter: Option<&str>,
        include_schema: bool,
    ) -> Result<Vec<TableInfo>, ConnectorError> {
        let rows: Vec<(String, String, String, String)> = match table_name_filter {
            Some(pattern) => sqlx::query_as(
                "SELECT table_catalog, table_schema, table_name, table_type \
                     FROM information_schema.tables \
                     WHERE table_schema NOT IN ('information_schema', 'pg_catalog') \
                     AND table_name LIKE $1 \
                     ORDER BY table_schema, table_name",
            )
            .bind(pattern)
            .fetch_all(&self.pool)
            .await
            .map_err(map_sqlx_error)?,
            None => sqlx::query_as(
                "SELECT table_catalog, table_schema, table_name, table_type \
                     FROM information_schema.tables \
                     WHERE table_schema NOT IN ('information_schema', 'pg_catalog') \
                     ORDER BY table_schema, table_name",
            )
            .fetch_all(&self.pool)
            .await
            .map_err(map_sqlx_error)?,
        };

        let mut tables = Vec::with_capacity(rows.len());
        for (catalog, schema_name, table_name, table_type) in rows {
            let table_schema = if include_schema {
                let qualified = format!(
                    "\"{}\".\"{}\"",
                    schema_name.replace('"', "\"\""),
                    table_name.replace('"', "\"\"")
                );
                let query = format!("SELECT * FROM {} LIMIT 0", qualified);
                let statement = self
                    .pool
                    .prepare(AssertSqlSafe(query).into_sql_str())
                    .await
                    .map_err(map_sqlx_error)?;

                // Listing must not fail on one unreadable column; Utf8 is what
                // the column becomes once the user casts it to text.
                let fields: Vec<Field> = statement
                    .columns()
                    .iter()
                    .map(|col| Field::new(col.name(), column_arrow_type(col).unwrap_or(DataType::Utf8), true))
                    .collect();
                Schema::new(fields)
            } else {
                Schema::empty()
            };

            tables.push(TableInfo {
                catalog,
                schema_name,
                table_name,
                table_type,
                table_schema,
            });
        }

        tracing::Span::current().record("row_count", tables.len());
        Ok(tables)
    }
}

fn column_arrow_type(col: &PgColumn) -> Option<DataType> {
    types::resolve(col.type_info()).arrow_type()
}

fn rows_to_batch(schema: &Arc<Schema>, rows: &[PgRow]) -> Result<RecordBatch, ConnectorError> {
    let arrays: Vec<ArrayRef> = rows[0]
        .columns()
        .iter()
        .enumerate()
        .map(|(col_idx, col)| types::resolve(col.type_info()).build_array(rows, col_idx))
        .collect::<Result<_, _>>()?;

    RecordBatch::try_new(Arc::clone(schema), arrays).map_err(|e| ConnectorError::SQLError(e.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_pg_connector_new() {
        let connector = PgConnector::new(
            Duration::from_secs(300),
            Duration::from_secs(60),
            100,
            ConnectorConfig::default(),
        );
        assert_eq!(connector.provider(), "postgres");
    }

    #[test]
    fn test_client_credentials_are_optional() {
        let credentials = HashMap::from([
            (
                KEY_URI.to_string(),
                "postgresql://user@localhost/db?sslmode=verify-full".to_string(),
            ),
            (KEY_CA_CERT.to_string(), "CA certificate".to_string()),
        ]);

        let options = pg_connect_options(&credentials, &ConnectorConfig::default())
            .expect("client credentials should be optional");
        assert!(matches!(options.get_ssl_mode(), PgSslMode::VerifyFull));
    }

    #[test]
    fn test_client_credentials_must_be_provided_together() {
        let credentials = HashMap::from([
            (
                KEY_URI.to_string(),
                "postgresql://user@localhost/db?sslmode=verify-full".to_string(),
            ),
            (KEY_CA_CERT.to_string(), "CA certificate".to_string()),
            (KEY_CLIENT_CERT.to_string(), "client certificate".to_string()),
        ]);
        let error = pg_connect_options(&credentials, &ConnectorConfig::default()).unwrap_err();
        assert!(error.to_string().contains(KEY_CLIENT_CERT));
        assert!(error.to_string().contains(KEY_CLIENT_KEY));

        let credentials = HashMap::from([
            (
                KEY_URI.to_string(),
                "postgresql://user@localhost/db?sslmode=verify-full".to_string(),
            ),
            (KEY_CA_CERT.to_string(), "CA certificate".to_string()),
            (KEY_CLIENT_KEY.to_string(), "client key".to_string()),
        ]);
        let error = pg_connect_options(&credentials, &ConnectorConfig::default()).unwrap_err();
        assert!(error.to_string().contains(KEY_CLIENT_CERT));
        assert!(error.to_string().contains(KEY_CLIENT_KEY));
    }

    #[test]
    fn test_verify_full_is_required() {
        for uri in [
            "postgresql://user@localhost/db",
            "postgresql://user@localhost/db?sslmode=disable",
            "postgresql://user@localhost/db?sslmode=allow",
            "postgresql://user@localhost/db?sslmode=prefer",
            "postgresql://user@localhost/db?sslmode=require",
            "postgresql://user@localhost/db?sslmode=verify-ca",
        ] {
            let credentials = HashMap::from([
                (KEY_URI.to_string(), uri.to_string()),
                (KEY_CA_CERT.to_string(), "CA certificate".to_string()),
            ]);
            let error = pg_connect_options(&credentials, &ConnectorConfig::default()).unwrap_err();
            assert!(error.to_string().contains("sslmode=verify-full"));
        }
    }

    #[test]
    fn test_ca_certificate_is_required() {
        let credentials = HashMap::from([(
            KEY_URI.to_string(),
            "postgresql://user@localhost/db?sslmode=verify-full".to_string(),
        )]);
        let error = pg_connect_options(&credentials, &ConnectorConfig::default()).unwrap_err();
        assert!(error.to_string().contains(KEY_CA_CERT));
    }

    #[test]
    fn test_url_password_is_rejected() {
        let credentials = HashMap::from([
            (
                KEY_URI.to_string(),
                "postgresql://user:secret@localhost/db?sslmode=verify-full".to_string(),
            ),
            (KEY_CA_CERT.to_string(), "CA certificate".to_string()),
        ]);
        let error = pg_connect_options(&credentials, &ConnectorConfig::default()).unwrap_err();
        assert!(error.to_string().contains("must not contain a password"));
    }

    #[test]
    fn test_query_parameter_password_is_rejected() {
        let credentials = HashMap::from([
            (
                KEY_URI.to_string(),
                "postgresql://user@localhost/db?sslmode=verify-full&password=secret".to_string(),
            ),
            (KEY_CA_CERT.to_string(), "CA certificate".to_string()),
        ]);
        let error = pg_connect_options(&credentials, &ConnectorConfig::default()).unwrap_err();
        assert!(error.to_string().contains("must not contain a password"));
    }

    #[test]
    fn test_statement_timeouts_are_set_from_config() {
        let credentials = HashMap::from([
            (
                KEY_URI.to_string(),
                "postgresql://user@localhost/db?sslmode=verify-full".to_string(),
            ),
            (KEY_CA_CERT.to_string(), "CA certificate".to_string()),
        ]);
        let config = ConnectorConfig {
            request_timeout_secs: 45,
            read_timeout_secs: 15,
            ..ConnectorConfig::default()
        };

        let options = pg_connect_options(&credentials, &config).expect("options should build");
        let startup_options = options.get_options().expect("timeout options should be set");
        assert!(startup_options.contains("-c statement_timeout=45000ms"));
        assert!(!startup_options.contains("idle_in_transaction_session_timeout"));
    }

    #[test]
    fn test_statement_timeouts_default_to_config_defaults() {
        let credentials = HashMap::from([
            (
                KEY_URI.to_string(),
                "postgresql://user@localhost/db?sslmode=verify-full".to_string(),
            ),
            (KEY_CA_CERT.to_string(), "CA certificate".to_string()),
        ]);

        let options = pg_connect_options(&credentials, &ConnectorConfig::default()).expect("options should build");
        let startup_options = options.get_options().expect("timeout options should be set");
        assert!(startup_options.contains("-c statement_timeout=30000ms"));
        assert!(!startup_options.contains("idle_in_transaction_session_timeout"));
    }

    #[test]
    fn test_statement_timeouts_zero_disables() {
        let credentials = HashMap::from([
            (
                KEY_URI.to_string(),
                "postgresql://user@localhost/db?sslmode=verify-full".to_string(),
            ),
            (KEY_CA_CERT.to_string(), "CA certificate".to_string()),
        ]);
        let config = ConnectorConfig {
            request_timeout_secs: 0,
            read_timeout_secs: 0,
            ..ConnectorConfig::default()
        };

        let options = pg_connect_options(&credentials, &config).expect("options should build");
        let startup_options = options.get_options().expect("timeout options should be set");
        assert!(startup_options.contains("-c statement_timeout=0ms"));
        assert!(!startup_options.contains("idle_in_transaction_session_timeout"));
    }

    #[derive(Debug)]
    struct FakeDbError {
        code: &'static str,
        message: String,
    }

    impl FakeDbError {
        fn new(code: &'static str, message: &str) -> Self {
            Self {
                code,
                message: message.to_string(),
            }
        }
    }

    impl std::fmt::Display for FakeDbError {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "{}", self.message)
        }
    }

    impl std::error::Error for FakeDbError {}

    impl sqlx::error::DatabaseError for FakeDbError {
        fn message(&self) -> &str {
            &self.message
        }

        fn code(&self) -> Option<std::borrow::Cow<'_, str>> {
            Some(std::borrow::Cow::Borrowed(self.code))
        }

        fn as_error(&self) -> &(dyn std::error::Error + Send + Sync + 'static) {
            self
        }

        fn as_error_mut(&mut self) -> &mut (dyn std::error::Error + Send + Sync + 'static) {
            self
        }

        fn into_error(self: Box<Self>) -> Box<dyn std::error::Error + Send + Sync + 'static> {
            self
        }

        fn kind(&self) -> sqlx::error::ErrorKind {
            sqlx::error::ErrorKind::Other
        }
    }

    #[test]
    fn test_map_sqlx_error_read_only() {
        let error = map_sqlx_error(sqlx::Error::Database(Box::new(FakeDbError::new(
            PG_READ_ONLY_SQL_TRANSACTION,
            "cannot execute DROP TABLE in a read-only transaction",
        ))));
        assert!(error.to_string().contains("data source is read-only"));
    }

    #[test]
    fn test_map_sqlx_error_statement_timeout() {
        let error = map_sqlx_error(sqlx::Error::Database(Box::new(FakeDbError::new(
            PG_QUERY_CANCELED,
            "canceling statement due to statement timeout",
        ))));
        assert!(error.to_string().contains("query exceeded the statement timeout"));
    }

    #[test]
    fn test_map_sqlx_error_other_cancellation_is_sql_error() {
        let error = map_sqlx_error(sqlx::Error::Database(Box::new(FakeDbError::new(
            PG_QUERY_CANCELED,
            "canceling statement due to user request",
        ))));
        assert!(matches!(error, ConnectorError::SQLError(_)));
    }

    #[test]
    fn test_map_sqlx_error_other_is_sql_error() {
        let error = map_sqlx_error(sqlx::Error::Database(Box::new(FakeDbError::new(
            "42601",
            "syntax error at or near \"FROM\"",
        ))));
        assert!(matches!(error, ConnectorError::SQLError(_)));
    }
}
