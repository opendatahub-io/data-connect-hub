use std::sync::Arc;

use arrow::array::{
    ArrayRef, BinaryArray, BooleanArray, Date32Array, Float32Array, Float64Array, Int16Array, Int32Array, Int64Array,
    StringArray, Time64MicrosecondArray, TimestampMicrosecondArray,
};
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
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
use sqlx::postgres::{PgConnectOptions, PgRow, PgSslMode};
use sqlx::{AssertSqlSafe, SqlSafeStr};
use sqlx::{Column, Executor, PgPool, Row, Statement, TypeInfo};
use sqlx_fips as sqlx;
use std::collections::HashMap;
use std::str::FromStr;
use std::time::Duration;
use tracing::info;

use crate::pgvector;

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

    // statement_timeout bounds each statement. lc_messages is pinned so
    // map_sqlx_error can classify statement timeouts by message text regardless
    // of the server's locale. Appended last so they win over any `options` in
    // the URI; a timeout of 0 disables it, matching the HTTP connectors.
    options = options.options([
        (
            "statement_timeout",
            format!("{}ms", config.request_timeout().as_millis()),
        ),
        ("lc_messages", "C".to_string()),
    ]);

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
        let config = self.config;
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

impl PgReader {}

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
            .map(|col| Field::new(col.name(), pg_type_to_arrow(col.type_info().name()), true))
            .collect();

        Ok(Arc::new(Query::new(query.to_owned(), Arc::new(Schema::new(fields)))))
    }

    #[tracing::instrument(skip_all, fields(connector.provider = PROVIDER, batch_size = options.batch_size))]
    async fn read_tabular(&self, query: Arc<Query>, options: &QueryOptions) -> QueryOutput {
        let pool = self.pool.clone();
        let schema = query.schema.clone();
        let query = query.query.clone();
        let batch_size = options.batch_size;

        let stream = async_stream::try_stream! {
            let mut conn = pool.acquire().await.map_err(|e| ConnectorError::ConnectionError(e.to_string()))?;
            let mut tx = conn.begin().await.map_err(map_sqlx_error)?;
            sqlx::query("SET TRANSACTION READ ONLY")
                .execute(&mut *tx)
                .await
                .map_err(map_sqlx_error)?;

            {
                let mut rows = sqlx::query(AssertSqlSafe(query)).fetch(&mut *tx);
                let mut chunk = Vec::with_capacity(batch_size);

                while let Some(row) = rows.next().await {
                    chunk.push(row.map_err(map_sqlx_error)?);

                    if chunk.len() >= batch_size {
                        yield rows_to_batch(&schema, &chunk)?;
                        chunk.clear();
                    }
                }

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

                let fields: Vec<Field> = statement
                    .columns()
                    .iter()
                    .map(|col| Field::new(col.name(), pg_type_to_arrow(col.type_info().name()), true))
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

fn rows_to_batch(schema: &Arc<Schema>, rows: &[PgRow]) -> Result<RecordBatch, ConnectorError> {
    let columns = rows[0].columns();
    let arrays: Vec<ArrayRef> = (0..columns.len())
        .map(|col_idx| {
            let col = &columns[col_idx];
            build_array(col.type_info().name(), rows, col_idx)
        })
        .collect::<Result<_, _>>()?;

    RecordBatch::try_new(Arc::clone(schema), arrays).map_err(|e| ConnectorError::SQLError(e.to_string()))
}

/// Strip the schema qualifier and identifier quotes from a type name.
///
/// sqlx names extension types via `oid::regtype::text`, which is
/// schema-qualified (e.g. `ext.vector`, `"my schema".vector`) when the
/// type's schema is not on the session `search_path`. Built-in names never
/// contain a dot, so they pass through unchanged. Only a schema qualifier is
/// stripped; a quoted identifier that itself contains a dot (e.g. `"a.b"`)
/// is not supported.
fn unqualified_type_name(pg_type: &str) -> &str {
    pg_type
        .rsplit_once('.')
        .map_or(pg_type, |(_, name)| name)
        .trim_matches('"')
}

fn pg_type_to_arrow(pg_type: &str) -> DataType {
    match unqualified_type_name(pg_type) {
        "BOOL" => DataType::Boolean,
        "INT2" | "SMALLINT" | "SMALLSERIAL" => DataType::Int16,
        "INT4" | "INT" | "INTEGER" | "SERIAL" => DataType::Int32,
        "INT8" | "BIGINT" | "BIGSERIAL" => DataType::Int64,
        "FLOAT4" | "REAL" => DataType::Float32,
        "FLOAT8" | "DOUBLE PRECISION" => DataType::Float64,
        "BYTEA" => DataType::Binary,
        "TIMESTAMP" => DataType::Timestamp(TimeUnit::Microsecond, None),
        "TIMESTAMPTZ" => DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        "DATE" => DataType::Date32,
        "TIME" => DataType::Time64(TimeUnit::Microsecond),
        "NUMERIC" => DataType::Utf8,
        "UUID" | "JSON" | "JSONB" => DataType::Utf8,
        // pgvector extension types. Dimension lives in the column typmod,
        // which sqlx does not expose, so a variable-size list is used.
        pgvector::VECTOR | pgvector::HALFVEC => pgvector::list_type(),
        pgvector::SPARSEVEC => DataType::Utf8,
        _ => DataType::Utf8,
    }
}

fn timestamp_to_micros(dt: chrono::NaiveDateTime) -> i64 {
    dt.and_utc().timestamp_micros()
}

fn timestamptz_to_micros(dt: chrono::DateTime<chrono::Utc>) -> i64 {
    dt.timestamp_micros()
}

fn date_to_days(d: chrono::NaiveDate) -> i32 {
    d.signed_duration_since(chrono::NaiveDate::from_ymd_opt(1970, 1, 1).unwrap())
        .num_days() as i32
}

fn time_to_micros(t: chrono::NaiveTime) -> i64 {
    use chrono::Timelike;
    t.num_seconds_from_midnight() as i64 * 1_000_000 + t.nanosecond() as i64 / 1_000
}

fn build_array(pg_type: &str, rows: &[PgRow], col_idx: usize) -> Result<ArrayRef, ConnectorError> {
    let err = map_sqlx_error;
    match unqualified_type_name(pg_type) {
        "BOOL" => {
            let vals: Vec<Option<bool>> = rows
                .iter()
                .map(|r| r.try_get(col_idx))
                .collect::<Result<_, _>>()
                .map_err(err)?;
            Ok(Arc::new(BooleanArray::from(vals)))
        },
        "INT2" | "SMALLINT" | "SMALLSERIAL" => {
            let vals: Vec<Option<i16>> = rows
                .iter()
                .map(|r| r.try_get(col_idx))
                .collect::<Result<_, _>>()
                .map_err(err)?;
            Ok(Arc::new(Int16Array::from(vals)))
        },
        "INT4" | "INT" | "INTEGER" | "SERIAL" => {
            let vals: Vec<Option<i32>> = rows
                .iter()
                .map(|r| r.try_get(col_idx))
                .collect::<Result<_, _>>()
                .map_err(err)?;
            Ok(Arc::new(Int32Array::from(vals)))
        },
        "INT8" | "BIGINT" | "BIGSERIAL" => {
            let vals: Vec<Option<i64>> = rows
                .iter()
                .map(|r| r.try_get(col_idx))
                .collect::<Result<_, _>>()
                .map_err(err)?;
            Ok(Arc::new(Int64Array::from(vals)))
        },
        "FLOAT4" | "REAL" => {
            let vals: Vec<Option<f32>> = rows
                .iter()
                .map(|r| r.try_get(col_idx))
                .collect::<Result<_, _>>()
                .map_err(err)?;
            Ok(Arc::new(Float32Array::from(vals)))
        },
        "FLOAT8" | "DOUBLE PRECISION" => {
            let vals: Vec<Option<f64>> = rows
                .iter()
                .map(|r| r.try_get(col_idx))
                .collect::<Result<_, _>>()
                .map_err(err)?;
            Ok(Arc::new(Float64Array::from(vals)))
        },
        "BYTEA" => {
            let vals: Vec<Option<Vec<u8>>> = rows
                .iter()
                .map(|r| r.try_get(col_idx))
                .collect::<Result<_, _>>()
                .map_err(err)?;
            let vals: Vec<Option<&[u8]>> = vals.iter().map(|v| v.as_deref()).collect();
            Ok(Arc::new(BinaryArray::from(vals)))
        },
        "TIMESTAMP" => {
            let vals: Vec<Option<chrono::NaiveDateTime>> = rows
                .iter()
                .map(|r| r.try_get(col_idx))
                .collect::<Result<_, _>>()
                .map_err(err)?;
            let micros: Vec<Option<i64>> = vals.iter().map(|v| v.map(timestamp_to_micros)).collect();
            Ok(Arc::new(TimestampMicrosecondArray::from(micros)))
        },
        "TIMESTAMPTZ" => {
            let vals: Vec<Option<chrono::DateTime<chrono::Utc>>> = rows
                .iter()
                .map(|r| r.try_get(col_idx))
                .collect::<Result<_, _>>()
                .map_err(err)?;
            let micros: Vec<Option<i64>> = vals.iter().map(|v| v.map(timestamptz_to_micros)).collect();
            Ok(Arc::new(TimestampMicrosecondArray::from(micros).with_timezone("UTC")))
        },
        "DATE" => {
            let vals: Vec<Option<chrono::NaiveDate>> = rows
                .iter()
                .map(|r| r.try_get(col_idx))
                .collect::<Result<_, _>>()
                .map_err(err)?;
            let days: Vec<Option<i32>> = vals.iter().map(|v| v.map(date_to_days)).collect();
            Ok(Arc::new(Date32Array::from(days)))
        },
        "TIME" => {
            let vals: Vec<Option<chrono::NaiveTime>> = rows
                .iter()
                .map(|r| r.try_get(col_idx))
                .collect::<Result<_, _>>()
                .map_err(err)?;
            let micros: Vec<Option<i64>> = vals.iter().map(|v| v.map(time_to_micros)).collect();
            Ok(Arc::new(Time64MicrosecondArray::from(micros)))
        },
        "UUID" => {
            let vals: Vec<Option<uuid::Uuid>> = rows
                .iter()
                .map(|r| r.try_get(col_idx))
                .collect::<Result<_, _>>()
                .map_err(err)?;
            let strs: Vec<Option<String>> = vals.iter().map(|v| v.map(|u| u.to_string())).collect();
            Ok(Arc::new(StringArray::from(strs)))
        },
        "JSON" | "JSONB" => {
            let vals: Vec<Option<serde_json::Value>> = rows
                .iter()
                .map(|r| r.try_get(col_idx))
                .collect::<Result<_, _>>()
                .map_err(err)?;
            let strs: Vec<Option<String>> = vals.into_iter().map(|v| v.map(|j| j.to_string())).collect();
            Ok(Arc::new(StringArray::from(strs)))
        },
        "NUMERIC" => {
            let vals: Vec<Option<bigdecimal::BigDecimal>> = rows
                .iter()
                .map(|r| r.try_get(col_idx))
                .collect::<Result<_, _>>()
                .map_err(err)?;
            let strs: Vec<Option<String>> = vals.into_iter().map(|v| v.map(|d| d.to_string())).collect();
            Ok(Arc::new(StringArray::from(strs)))
        },
        pgvector::VECTOR => pgvector::build_vector_array(rows, col_idx),
        pgvector::HALFVEC => pgvector::build_halfvec_array(rows, col_idx),
        pgvector::SPARSEVEC => pgvector::build_sparsevec_array(rows, col_idx),
        _ => {
            let vals: Vec<Option<String>> = rows
                .iter()
                .map(|r| r.try_get(col_idx))
                .collect::<Result<_, _>>()
                .map_err(err)?;
            Ok(Arc::new(StringArray::from(vals)))
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_pg_type_to_arrow_bool() {
        assert_eq!(pg_type_to_arrow("BOOL"), DataType::Boolean);
    }

    #[test]
    fn test_pg_type_to_arrow_int16() {
        assert_eq!(pg_type_to_arrow("INT2"), DataType::Int16);
        assert_eq!(pg_type_to_arrow("SMALLINT"), DataType::Int16);
        assert_eq!(pg_type_to_arrow("SMALLSERIAL"), DataType::Int16);
    }

    #[test]
    fn test_pg_type_to_arrow_int32() {
        assert_eq!(pg_type_to_arrow("INT4"), DataType::Int32);
        assert_eq!(pg_type_to_arrow("INT"), DataType::Int32);
        assert_eq!(pg_type_to_arrow("INTEGER"), DataType::Int32);
        assert_eq!(pg_type_to_arrow("SERIAL"), DataType::Int32);
    }

    #[test]
    fn test_pg_type_to_arrow_int64() {
        assert_eq!(pg_type_to_arrow("INT8"), DataType::Int64);
        assert_eq!(pg_type_to_arrow("BIGINT"), DataType::Int64);
        assert_eq!(pg_type_to_arrow("BIGSERIAL"), DataType::Int64);
    }

    #[test]
    fn test_pg_type_to_arrow_float32() {
        assert_eq!(pg_type_to_arrow("FLOAT4"), DataType::Float32);
        assert_eq!(pg_type_to_arrow("REAL"), DataType::Float32);
    }

    #[test]
    fn test_pg_type_to_arrow_float64() {
        assert_eq!(pg_type_to_arrow("FLOAT8"), DataType::Float64);
        assert_eq!(pg_type_to_arrow("DOUBLE PRECISION"), DataType::Float64);
    }

    #[test]
    fn test_pg_type_to_arrow_binary() {
        assert_eq!(pg_type_to_arrow("BYTEA"), DataType::Binary);
    }

    #[test]
    fn test_pg_type_to_arrow_timestamp() {
        assert_eq!(
            pg_type_to_arrow("TIMESTAMP"),
            DataType::Timestamp(TimeUnit::Microsecond, None)
        );
    }

    #[test]
    fn test_pg_type_to_arrow_timestamptz() {
        assert_eq!(
            pg_type_to_arrow("TIMESTAMPTZ"),
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
        );
    }

    #[test]
    fn test_pg_type_to_arrow_date() {
        assert_eq!(pg_type_to_arrow("DATE"), DataType::Date32);
    }

    #[test]
    fn test_pg_type_to_arrow_time() {
        assert_eq!(pg_type_to_arrow("TIME"), DataType::Time64(TimeUnit::Microsecond));
    }

    #[test]
    fn test_pg_type_to_arrow_pgvector() {
        assert_eq!(pg_type_to_arrow("vector"), pgvector::list_type());
        assert_eq!(pg_type_to_arrow("halfvec"), pgvector::list_type());
        assert_eq!(pg_type_to_arrow("sparsevec"), DataType::Utf8);
    }

    #[test]
    fn test_pg_type_to_arrow_pgvector_schema_qualified() {
        assert_eq!(pg_type_to_arrow("public.vector"), pgvector::list_type());
        assert_eq!(pg_type_to_arrow("ext.halfvec"), pgvector::list_type());
        assert_eq!(pg_type_to_arrow("\"my schema\".vector"), pgvector::list_type());
        assert_eq!(pg_type_to_arrow("\"My.Schema\".halfvec"), pgvector::list_type());
    }

    #[test]
    fn test_unqualified_type_name() {
        assert_eq!(unqualified_type_name("INT4"), "INT4");
        assert_eq!(unqualified_type_name("DOUBLE PRECISION"), "DOUBLE PRECISION");
        assert_eq!(unqualified_type_name("vector"), "vector");
        assert_eq!(unqualified_type_name("public.vector"), "vector");
        assert_eq!(unqualified_type_name("\"my schema\".vector"), "vector");
    }

    #[test]
    fn test_pg_type_to_arrow_fallback() {
        assert_eq!(pg_type_to_arrow("TEXT"), DataType::Utf8);
        assert_eq!(pg_type_to_arrow("VARCHAR"), DataType::Utf8);
        assert_eq!(pg_type_to_arrow("UUID"), DataType::Utf8);
        assert_eq!(pg_type_to_arrow("JSON"), DataType::Utf8);
        assert_eq!(pg_type_to_arrow("JSONB"), DataType::Utf8);
        assert_eq!(pg_type_to_arrow("NUMERIC"), DataType::Utf8);
    }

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

    #[test]
    fn test_lc_messages_is_pinned_to_c() {
        let credentials = HashMap::from([
            (
                KEY_URI.to_string(),
                "postgresql://user@localhost/db?sslmode=verify-full".to_string(),
            ),
            (KEY_CA_CERT.to_string(), "CA certificate".to_string()),
        ]);

        let options = pg_connect_options(&credentials, &ConnectorConfig::default()).expect("options should build");
        let startup_options = options.get_options().expect("lc_messages should be set");
        assert!(startup_options.contains("-c lc_messages=C"));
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

    #[test]
    fn test_timestamp_to_micros() {
        let dt = chrono::NaiveDate::from_ymd_opt(2025, 6, 15)
            .unwrap()
            .and_hms_micro_opt(10, 30, 0, 123_456)
            .unwrap();
        assert_eq!(timestamp_to_micros(dt), 1_749_983_400_123_456);
    }

    #[test]
    fn test_timestamp_to_micros_epoch() {
        let dt = chrono::NaiveDate::from_ymd_opt(1970, 1, 1)
            .unwrap()
            .and_hms_opt(0, 0, 0)
            .unwrap();
        assert_eq!(timestamp_to_micros(dt), 0);
    }

    #[test]
    fn test_timestamp_to_micros_before_epoch() {
        let dt = chrono::NaiveDate::from_ymd_opt(1969, 12, 31)
            .unwrap()
            .and_hms_opt(23, 59, 59)
            .unwrap();
        assert_eq!(timestamp_to_micros(dt), -1_000_000);
    }

    #[test]
    fn test_timestamptz_to_micros() {
        use chrono::TimeZone;
        let dt = chrono::Utc.with_ymd_and_hms(2025, 6, 15, 10, 30, 0).unwrap();
        assert_eq!(timestamptz_to_micros(dt), 1_749_983_400_000_000);
    }

    #[test]
    fn test_date_to_days() {
        let d = chrono::NaiveDate::from_ymd_opt(1970, 1, 1).unwrap();
        assert_eq!(date_to_days(d), 0);

        let d = chrono::NaiveDate::from_ymd_opt(2025, 6, 15).unwrap();
        assert_eq!(date_to_days(d), 20_254);

        let d = chrono::NaiveDate::from_ymd_opt(1969, 12, 31).unwrap();
        assert_eq!(date_to_days(d), -1);
    }

    #[test]
    fn test_time_to_micros() {
        let t = chrono::NaiveTime::from_hms_opt(0, 0, 0).unwrap();
        assert_eq!(time_to_micros(t), 0);

        let t = chrono::NaiveTime::from_hms_micro_opt(13, 45, 30, 123_456).unwrap();
        assert_eq!(time_to_micros(t), 49_530_123_456);

        let t = chrono::NaiveTime::from_hms_micro_opt(23, 59, 59, 999_999).unwrap();
        assert_eq!(time_to_micros(t), 86_399_999_999);
    }
}
