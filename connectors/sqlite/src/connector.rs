use std::ffi::{CStr, c_char, c_int, c_void};
use std::ptr;
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};

use arrow::array::{ArrayRef, BinaryArray, BooleanArray, Float64Array, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;

use commons::api::connector::{DataReader, QueryOutput, TableInfo};
use commons::api::connector::{Query, QueryOptions};
use commons::api::errors::ConnectorError;

use futures::StreamExt;

use commons::api::connections::DataConnectionResource;
use commons::api::connector::CredentialsResolver;
use commons::api::connector::FlightConnector;
use commons::utils::config::ConnectorConfig;
use moka::future::Cache;
use sqlx::sqlite::{SqliteConnection, SqliteRow};
use sqlx::{AssertSqlSafe, Column, Executor, Row, SqlSafeStr, SqlitePool, Statement, TypeInfo};
use sqlx_fips_sqlite as sqlx;

const KEY_URI: &str = "URI";
const SQLITE_INTERRUPT_CODE: &str = "9";

pub(crate) fn map_sqlx_error(e: sqlx::Error) -> ConnectorError {
    // SQLITE_INTERRUPT originates from the progress handler: the statement
    // exceeded the execution-time cap.
    if let sqlx::Error::Database(ref db_err) = e
        && db_err.code().as_deref() == Some(SQLITE_INTERRUPT_CODE)
    {
        return ConnectorError::InvalidRequest("query exceeded the statement timeout".to_string());
    }
    ConnectorError::SQLError(e.to_string())
}

pub struct SqliteConnector {
    pools: Cache<String, SqlitePool>,
    config: ConnectorConfig,
}

impl SqliteConnector {
    pub fn new(config: ConnectorConfig) -> Self {
        Self {
            pools: Cache::builder().max_capacity(2).build(),
            config,
        }
    }
}

const PROVIDER: &str = "sqlite";

#[async_trait::async_trait]
impl FlightConnector for SqliteConnector {
    fn provider(&self) -> String {
        PROVIDER.to_string()
    }

    fn description(&self) -> String {
        "SQLite connector".to_string()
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
        let connection_timeout = self.config.connection_timeout();
        let cache_key = data_connection.metadata.id.clone();

        let pool = self
            .pools
            .try_get_with(cache_key, async {
                let credentials = credentials_resolver.resolve(data_connection).await?;

                let url = credentials
                    .get(KEY_URI)
                    .ok_or_else(|| ConnectorError::ConnectionError(format!("'{KEY_URI}' credential is required")))?;

                sqlx::pool::PoolOptions::<sqlx::Sqlite>::new()
                    .acquire_timeout(connection_timeout)
                    .after_connect(|conn, _| {
                        Box::pin(async move {
                            let mut locked = conn.lock_handle().await?;
                            install_authorizer(locked.as_raw_handle())?;
                            Ok(())
                        })
                    })
                    .connect(url.as_str())
                    .await
                    .map_err(|e| ConnectorError::ConnectionError(format!("unable to connect to SQLite: {e}")))
            })
            .await
            .map_err(|e| Arc::try_unwrap(e).unwrap_or_else(|arc| (*arc).clone()))?;

        Ok(Arc::new(SqliteReader {
            pool,
            statement_timeout: self.config.request_timeout(),
        }))
    }
}

#[allow(unsafe_code)]
unsafe extern "C" fn authorize(
    _user_data: *mut c_void,
    action_code: c_int,
    _arg1: *const c_char,
    arg2: *const c_char,
    _database_name: *const c_char,
    _trigger_name: *const c_char,
) -> c_int {
    if action_code == libsqlite3_sys::SQLITE_FUNCTION && !arg2.is_null() {
        let function_name = unsafe { CStr::from_ptr(arg2) }.to_bytes();
        if function_name.eq_ignore_ascii_case(b"random") || function_name.eq_ignore_ascii_case(b"randomblob") {
            return libsqlite3_sys::SQLITE_DENY;
        }
    }

    libsqlite3_sys::SQLITE_OK
}

pub struct SqliteReader {
    pool: SqlitePool,
    statement_timeout: Duration,
}

#[allow(unsafe_code)]
fn install_authorizer(handle: std::ptr::NonNull<libsqlite3_sys::sqlite3>) -> Result<(), sqlx::Error> {
    let result = unsafe { libsqlite3_sys::sqlite3_set_authorizer(handle.as_ptr(), Some(authorize), ptr::null_mut()) };
    if result != libsqlite3_sys::SQLITE_OK {
        return Err(sqlx::Error::Configuration(
            format!("unable to install SQLite authorizer: {result}").into(),
        ));
    }

    Ok(())
}

/// Monotonic clock base for encoding statement deadlines as progress-handler
/// user data; see `on_progress`.
static MONOTONIC_BASE: LazyLock<Instant> = LazyLock::new(Instant::now);

fn monotonic_nanos(instant: Instant) -> u64 {
    instant
        .checked_duration_since(*MONOTONIC_BASE)
        .map_or(0, |elapsed| elapsed.as_nanos() as u64)
}

/// VM opcodes between progress-handler invocations. Each invocation is a
/// single monotonic-clock comparison, so frequent checks stay cheap. The
/// check runs only between VM opcodes: a single built-in function call,
/// such as `hex(zeroblob(N))`, runs to completion before the handler can
/// abort it.
const PROGRESS_HANDLER_PERIOD: c_int = 1000;

/// Aborts the running statement once it exceeds the deadline encoded in the
/// `user_data` pointer value. SQLite provides no destructor for
/// progress-handler user data, so the deadline travels as the pointer value
/// itself — monotonic nanoseconds since `MONOTONIC_BASE` — and is never
/// dereferenced, which avoids both leaks and dangling pointers.
#[allow(unsafe_code)]
unsafe extern "C" fn on_progress(user_data: *mut c_void) -> c_int {
    let deadline = user_data as usize as u64;
    if monotonic_nanos(Instant::now()) >= deadline {
        // Non-zero aborts the statement with SQLITE_INTERRUPT.
        return 1;
    }
    0
}

/// Arms the per-statement execution-time cap on a connection: a statement
/// running longer than `budget` is aborted with `SQLITE_INTERRUPT`. The cap is
/// wall-clock from arming, so on a streamed read the time the client spends
/// consuming rows counts toward it. Every statement site arms a fresh deadline
/// before executing, which also supersedes any deadline left by a previous
/// statement. A zero budget disables the cap.
async fn arm_statement_timeout(conn: &mut SqliteConnection, budget: Duration) -> Result<(), ConnectorError> {
    if budget.is_zero() {
        return Ok(());
    }
    // A budget beyond the monotonic clock's range is effectively unlimited.
    let Some(deadline) = Instant::now().checked_add(budget) else {
        return Ok(());
    };

    let mut locked = conn
        .lock_handle()
        .await
        .map_err(|e| ConnectorError::ConnectionError(e.to_string()))?;
    // SAFETY: `locked` owns the SQLite connection lock for the duration of the
    // call, `on_progress` never dereferences user_data, and the handle belongs
    // to `conn`, which outlives the guarded call.
    #[allow(unsafe_code)]
    unsafe {
        libsqlite3_sys::sqlite3_progress_handler(
            locked.as_raw_handle().as_ptr(),
            PROGRESS_HANDLER_PERIOD,
            Some(on_progress),
            monotonic_nanos(deadline) as usize as *mut c_void,
        );
    }
    Ok(())
}

#[async_trait::async_trait]
impl DataReader for SqliteReader {
    fn provider(&self) -> String {
        PROVIDER.to_string()
    }

    #[tracing::instrument(skip_all, fields(connector.provider = PROVIDER))]
    async fn schema(&self, query: &str) -> Result<Arc<Query>, ConnectorError> {
        let mut conn = self
            .pool
            .acquire()
            .await
            .map_err(|e| ConnectorError::ConnectionError(e.to_string()))?;
        arm_statement_timeout(&mut conn, self.statement_timeout).await?;

        let statement = conn
            .prepare(AssertSqlSafe(query.to_string()).into_sql_str())
            .await
            .map_err(map_sqlx_error)?;

        let fields: Vec<Field> = statement
            .columns()
            .iter()
            .map(|col| Field::new(col.name(), sqlite_type_to_arrow(col.type_info().name()), true))
            .collect();

        Ok(Arc::new(Query::new(query.to_owned(), Arc::new(Schema::new(fields)))))
    }

    #[tracing::instrument(skip_all, fields(connector.provider = PROVIDER, batch_size = options.batch_size))]
    async fn read_tabular(&self, view: Arc<Query>, options: &QueryOptions) -> QueryOutput {
        let pool = self.pool.clone();
        let schema = view.schema.clone();
        let query = view.query.clone();
        let batch_size = options.batch_size;
        let statement_timeout = self.statement_timeout;

        let stream = async_stream::try_stream! {
            let mut conn = pool.acquire().await.map_err(|e| ConnectorError::ConnectionError(e.to_string()))?;
            arm_statement_timeout(&mut conn, statement_timeout).await?;

            sqlx::query("PRAGMA query_only = ON")
                .execute(&mut *conn)
                .await
                .map_err(map_sqlx_error)?;

            let mut rows = sqlx::query(AssertSqlSafe(query)).fetch(&mut *conn);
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
        };

        Ok(Box::pin(stream))
    }

    #[tracing::instrument(skip_all, fields(connector.provider = PROVIDER))]
    async fn check_connection(&self) -> Result<(), ConnectorError> {
        let mut conn = self
            .pool
            .acquire()
            .await
            .map_err(|e| ConnectorError::ConnectionError(e.to_string()))?;
        arm_statement_timeout(&mut conn, self.statement_timeout).await?;

        sqlx::query("SELECT 1")
            .execute(&mut *conn)
            .await
            .map_err(|e| ConnectorError::ConnectionError(format!("SQLite connection check failed: {e}")))?;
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
        let mut conn = self
            .pool
            .acquire()
            .await
            .map_err(|e| ConnectorError::ConnectionError(e.to_string()))?;
        arm_statement_timeout(&mut conn, self.statement_timeout).await?;

        let rows: Vec<(String, String)> = match table_name_filter {
            Some(pattern) => sqlx::query_as(
                "SELECT name, type FROM sqlite_master \
                     WHERE type IN ('table', 'view') AND name NOT LIKE 'sqlite_%' \
                     AND name LIKE ?1 \
                     ORDER BY name",
            )
            .bind(pattern)
            .fetch_all(&mut *conn)
            .await
            .map_err(map_sqlx_error)?,
            None => sqlx::query_as(
                "SELECT name, type FROM sqlite_master \
                     WHERE type IN ('table', 'view') AND name NOT LIKE 'sqlite_%' \
                     ORDER BY name",
            )
            .fetch_all(&mut *conn)
            .await
            .map_err(map_sqlx_error)?,
        };

        let mut tables = Vec::with_capacity(rows.len());
        for (table_name, table_type) in rows {
            let table_schema = if include_schema {
                let query = format!("SELECT * FROM \"{}\" LIMIT 0", table_name.replace('"', "\"\""));
                let statement = conn
                    .prepare(AssertSqlSafe(query).into_sql_str())
                    .await
                    .map_err(map_sqlx_error)?;

                let fields: Vec<Field> = statement
                    .columns()
                    .iter()
                    .map(|col| Field::new(col.name(), sqlite_type_to_arrow(col.type_info().name()), true))
                    .collect();
                Schema::new(fields)
            } else {
                Schema::empty()
            };

            tables.push(TableInfo {
                catalog: String::new(),
                schema_name: String::new(),
                table_name,
                table_type: table_type.to_uppercase(),
                table_schema,
            });
        }

        tracing::Span::current().record("row_count", tables.len());
        Ok(tables)
    }
}

fn rows_to_batch(schema: &Arc<Schema>, rows: &[SqliteRow]) -> Result<RecordBatch, ConnectorError> {
    let columns = rows[0].columns();
    let arrays: Vec<ArrayRef> = (0..columns.len())
        .map(|col_idx| {
            let col = &columns[col_idx];
            build_array(col.type_info().name(), rows, col_idx)
        })
        .collect::<Result<_, _>>()?;

    RecordBatch::try_new(Arc::clone(schema), arrays).map_err(|e| ConnectorError::SQLError(e.to_string()))
}

fn sqlite_type_to_arrow(sqlite_type: &str) -> DataType {
    match sqlite_type {
        "BOOLEAN" => DataType::Boolean,
        "INTEGER" => DataType::Int64,
        "REAL" => DataType::Float64,
        "BLOB" => DataType::Binary,
        _ => DataType::Utf8,
    }
}

fn build_array(sqlite_type: &str, rows: &[SqliteRow], col_idx: usize) -> Result<ArrayRef, ConnectorError> {
    let err = |e: sqlx::Error| ConnectorError::SQLError(e.to_string());
    match sqlite_type {
        "BOOLEAN" => {
            let vals: Vec<Option<bool>> = rows
                .iter()
                .map(|r| r.try_get(col_idx))
                .collect::<Result<_, _>>()
                .map_err(err)?;
            Ok(Arc::new(BooleanArray::from(vals)))
        },
        "INTEGER" => {
            let vals: Vec<Option<i64>> = rows
                .iter()
                .map(|r| r.try_get(col_idx))
                .collect::<Result<_, _>>()
                .map_err(err)?;
            Ok(Arc::new(Int64Array::from(vals)))
        },
        "REAL" => {
            let vals: Vec<Option<f64>> = rows
                .iter()
                .map(|r| r.try_get(col_idx))
                .collect::<Result<_, _>>()
                .map_err(err)?;
            Ok(Arc::new(Float64Array::from(vals)))
        },
        "BLOB" => {
            let vals: Vec<Option<Vec<u8>>> = rows
                .iter()
                .map(|r| r.try_get(col_idx))
                .collect::<Result<_, _>>()
                .map_err(err)?;
            let vals: Vec<Option<&[u8]>> = vals.iter().map(|v| v.as_deref()).collect();
            Ok(Arc::new(BinaryArray::from(vals)))
        },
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
    use commons::api::ResourceMetadata;
    use commons::api::connections::{
        CredentialsRef, DataConnection, DataConnectionResource, DataConnectionState, DataConnectionStatus, DataFormat,
    };
    use commons::api::connector::CredentialsResolver;
    use std::collections::HashMap;

    #[test]
    fn test_sqlite_type_to_arrow_boolean() {
        assert_eq!(sqlite_type_to_arrow("BOOLEAN"), DataType::Boolean);
    }

    #[test]
    fn test_sqlite_type_to_arrow_integer() {
        assert_eq!(sqlite_type_to_arrow("INTEGER"), DataType::Int64);
    }

    #[test]
    fn test_sqlite_type_to_arrow_real() {
        assert_eq!(sqlite_type_to_arrow("REAL"), DataType::Float64);
    }

    #[test]
    fn test_sqlite_type_to_arrow_blob() {
        assert_eq!(sqlite_type_to_arrow("BLOB"), DataType::Binary);
    }

    #[test]
    fn test_sqlite_type_to_arrow_text() {
        assert_eq!(sqlite_type_to_arrow("TEXT"), DataType::Utf8);
    }

    #[test]
    fn test_sqlite_type_to_arrow_fallback() {
        assert_eq!(sqlite_type_to_arrow("VARCHAR"), DataType::Utf8);
        assert_eq!(sqlite_type_to_arrow("DATETIME"), DataType::Utf8);
        assert_eq!(sqlite_type_to_arrow("NUMERIC"), DataType::Utf8);
        assert_eq!(sqlite_type_to_arrow("NULL"), DataType::Utf8);
    }

    #[test]
    fn test_sqlite_connector_new() {
        let connector = SqliteConnector::new(ConnectorConfig::default());
        assert_eq!(connector.provider(), "sqlite");
    }

    struct TestCredentialsResolver {
        uri: String,
    }

    #[async_trait::async_trait]
    impl CredentialsResolver for TestCredentialsResolver {
        async fn resolve(
            &self,
            _connection: &DataConnectionResource,
        ) -> Result<HashMap<String, String>, ConnectorError> {
            Ok(HashMap::from([(KEY_URI.to_string(), self.uri.clone())]))
        }
    }

    fn sqlite_connection() -> DataConnectionResource {
        DataConnectionResource {
            metadata: ResourceMetadata {
                id: "sqlite-test".to_string(),
                tenant_id: Some("default".to_string()),
                created_at: "2026-01-01T00:00:00Z".to_string(),
                updated_at: "2026-01-01T00:00:00Z".to_string(),
            },
            resource: DataConnection {
                name: "SQLite test".to_string(),
                description: None,
                data_connection_type_id: PROVIDER.to_string(),
                format: DataFormat::Tabular,
                credentials_ref: CredentialsRef {
                    secret: "fake".to_string(),
                },
                properties: HashMap::new(),
            },
            status: DataConnectionStatus {
                state: DataConnectionState::NotReady,
                message: None,
                updated_at: None,
            },
        }
    }

    async fn sqlite_reader(connector: &SqliteConnector, uri: &str) -> Arc<dyn DataReader> {
        connector
            .get_reader(&sqlite_connection(), &TestCredentialsResolver { uri: uri.to_string() })
            .await
            .unwrap()
    }

    fn single_column_query(query: &str, data_type: DataType) -> Arc<Query> {
        Arc::new(Query::new(
            query.to_string(),
            Arc::new(Schema::new(vec![Field::new("value", data_type, true)])),
        ))
    }

    #[tokio::test]
    async fn test_normal_sqlite_query_remains_available() {
        let database = tempfile::NamedTempFile::new().unwrap();
        let uri = format!("sqlite://{}?mode=rwc", database.path().display());
        let connector = SqliteConnector::new(ConnectorConfig::default());
        let reader = sqlite_reader(&connector, &uri).await;

        reader.schema("SELECT 1").await.unwrap();
    }

    #[tokio::test]
    async fn test_random_sql_functions_are_denied() {
        let database = tempfile::NamedTempFile::new().unwrap();
        let uri = format!("sqlite://{}?mode=rwc", database.path().display());
        let connector = SqliteConnector::new(ConnectorConfig::default());
        let reader = sqlite_reader(&connector, &uri).await;

        for query in [
            "SELECT random()",
            "SELECT RANDOM()",
            "SELECT randomblob(16)",
            "SELECT RandomBlob(16)",
            "SELECT hex(randomblob(16))",
        ] {
            let error = match reader.schema(query).await {
                Err(error) => error,
                Ok(_) => panic!("{query} unexpectedly succeeded"),
            };
            assert!(error.to_string().contains("not authorized"), "{query}: {error}");
        }
    }

    #[tokio::test]
    async fn test_random_sql_functions_are_denied_when_reading_rows() {
        let database = tempfile::NamedTempFile::new().unwrap();
        let uri = format!("sqlite://{}?mode=rwc", database.path().display());
        let connector = SqliteConnector::new(ConnectorConfig::default());
        let reader = sqlite_reader(&connector, &uri).await;

        let queries = [
            single_column_query("SELECT random()", DataType::Int64),
            single_column_query("SELECT randomblob(16)", DataType::Binary),
        ];

        for query in queries {
            let mut stream = reader.read_tabular(query, &QueryOptions::default()).await.unwrap();
            let error = stream.next().await.unwrap().unwrap_err();
            assert!(error.to_string().contains("not authorized"), "{error}");
        }
    }

    #[tokio::test]
    async fn test_non_random_sql_functions_remain_available_when_reading_rows() {
        let database = tempfile::NamedTempFile::new().unwrap();
        let uri = format!("sqlite://{}?mode=rwc", database.path().display());
        let connector = SqliteConnector::new(ConnectorConfig::default());
        let reader = sqlite_reader(&connector, &uri).await;

        for query in ["SELECT hex('abc') || ''", "SELECT length('abc') || ''"] {
            reader.schema(query).await.unwrap();
        }

        let queries = [
            single_column_query("SELECT hex('abc') || ''", DataType::Utf8),
            single_column_query("SELECT length('abc') || ''", DataType::Utf8),
        ];

        for query in queries {
            let mut stream = reader.read_tabular(query, &QueryOptions::default()).await.unwrap();
            let batch = stream.next().await.unwrap().unwrap();
            assert_eq!(batch.num_rows(), 1);
        }
    }

    #[tokio::test]
    async fn test_random_sql_functions_are_denied_on_multiple_connections() {
        let database = tempfile::NamedTempFile::new().unwrap();
        let uri = format!("sqlite://{}?mode=rwc", database.path().display());
        let connector = SqliteConnector::new(ConnectorConfig::default());
        let reader = sqlite_reader(&connector, &uri).await;

        let (first, second) = tokio::join!(reader.schema("SELECT random()"), reader.schema("SELECT randomblob(16)"),);

        for result in [first, second] {
            let error = match result {
                Err(error) => error,
                Ok(_) => panic!("random SQL function unexpectedly succeeded"),
            };
            assert!(error.to_string().contains("not authorized"), "{error}");
        }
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
    fn test_map_sqlx_error_statement_timeout() {
        let error = map_sqlx_error(sqlx::Error::Database(Box::new(FakeDbError::new(
            SQLITE_INTERRUPT_CODE,
            "interrupted",
        ))));
        assert!(error.to_string().contains("query exceeded the statement timeout"));
    }

    #[test]
    fn test_map_sqlx_error_other_is_sql_error() {
        let error = map_sqlx_error(sqlx::Error::Database(Box::new(FakeDbError::new(
            "23",
            "not authorized",
        ))));
        assert!(matches!(error, ConnectorError::SQLError(_)));
    }

    const INFINITE_RECURSIVE_CTE: &str =
        "WITH RECURSIVE cnt(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM cnt) SELECT sum(x) FROM cnt";

    #[tokio::test]
    async fn test_query_exceeding_the_statement_timeout_is_interrupted() {
        let database = tempfile::NamedTempFile::new().unwrap();
        let uri = format!("sqlite://{}?mode=rwc", database.path().display());
        let config = ConnectorConfig {
            request_timeout_secs: 1,
            ..ConnectorConfig::default()
        };
        let connector = SqliteConnector::new(config);
        let reader = sqlite_reader(&connector, &uri).await;

        let query = single_column_query(INFINITE_RECURSIVE_CTE, DataType::Int64);
        let mut stream = reader.read_tabular(query, &QueryOptions::default()).await.unwrap();
        let error = stream.next().await.unwrap().unwrap_err();
        assert!(
            error.to_string().contains("query exceeded the statement timeout"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn test_connection_remains_usable_after_statement_timeout() {
        let database = tempfile::NamedTempFile::new().unwrap();
        let uri = format!("sqlite://{}?mode=rwc", database.path().display());
        let config = ConnectorConfig {
            request_timeout_secs: 1,
            ..ConnectorConfig::default()
        };
        let connector = SqliteConnector::new(config);
        let reader = sqlite_reader(&connector, &uri).await;

        let query = single_column_query(INFINITE_RECURSIVE_CTE, DataType::Int64);
        let mut stream = reader.read_tabular(query, &QueryOptions::default()).await.unwrap();
        let error = stream.next().await.unwrap().unwrap_err();
        assert!(
            error.to_string().contains("query exceeded the statement timeout"),
            "{error}"
        );

        // The pooled connection must remain usable, and the follow-up query
        // must not be interrupted by the previous statement's stale deadline.
        let query = single_column_query("SELECT hex(42)", DataType::Utf8);
        let mut stream = reader.read_tabular(query, &QueryOptions::default()).await.unwrap();
        let batch = stream.next().await.unwrap().unwrap();
        assert_eq!(batch.num_rows(), 1);
    }

    #[tokio::test]
    async fn test_zero_request_timeout_disables_the_statement_cap() {
        let database = tempfile::NamedTempFile::new().unwrap();
        let uri = format!("sqlite://{}?mode=rwc", database.path().display());
        let config = ConnectorConfig {
            request_timeout_secs: 0,
            ..ConnectorConfig::default()
        };
        let connector = SqliteConnector::new(config);
        let reader = sqlite_reader(&connector, &uri).await;

        let query = single_column_query(
            "WITH RECURSIVE cnt(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM cnt LIMIT 500000) SELECT hex(sum(x)) FROM cnt",
            DataType::Utf8,
        );
        let mut stream = reader.read_tabular(query, &QueryOptions::default()).await.unwrap();
        let batch = stream.next().await.unwrap().unwrap();
        assert_eq!(batch.num_rows(), 1);
    }
}
