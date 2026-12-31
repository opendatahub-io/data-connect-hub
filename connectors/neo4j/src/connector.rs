use std::collections::HashMap;
use std::hash::{BuildHasher, RandomState};
use std::io::Write;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow::array::{
    ArrayRef, BinaryArray, BooleanArray, Date32Array, Float64Array, Int64Array, StringArray, TimestampMillisecondArray,
};
use arrow::datatypes::{DataType as ArrowDataType, Field, Schema, TimeUnit};
use arrow::record_batch::RecordBatch;
use commons::api::connections::DataConnectionResource;
use commons::api::connector::CredentialsResolver;
use commons::api::connector::{DataReader, FlightConnector, Query, QueryOptions, QueryOutput};
use commons::api::errors::ConnectorError;
use commons::utils::config::ConnectorConfig;
use futures::Stream;
use moka::future::Cache;
use neo4rs::{BoltType, Graph, RowStream, Txn};
use tempfile::NamedTempFile;
use tokio::sync::{mpsc, oneshot};
use tracing::Instrument;

use crate::types;

const KEY_URI: &str = "URI";
const KEY_USERNAME: &str = "USERNAME";
const KEY_PASSWORD: &str = "PASSWORD";
const KEY_DATABASE: &str = "DATABASE";
const KEY_CA_CERT: &str = "CA_CERT";

pub struct Neo4jConnector {
    graphs: Cache<String, Graph>,
    config: ConnectorConfig,
}

impl Neo4jConnector {
    pub fn new(cache_ttl: Duration, cache_idle: Duration, cache_max_capacity: u64, config: ConnectorConfig) -> Self {
        Self {
            graphs: Cache::builder()
                .time_to_live(cache_ttl)
                .time_to_idle(cache_idle)
                .max_capacity(cache_max_capacity)
                .build(),
            config,
        }
    }
}

async fn build_graph(
    credentials: &HashMap<String, String>,
    connection_timeout: Duration,
) -> Result<Graph, ConnectorError> {
    let uri = credentials
        .get(KEY_URI)
        .ok_or_else(|| ConnectorError::ConnectionError(format!("'{KEY_URI}' credential is required")))?;
    let username = credentials
        .get(KEY_USERNAME)
        .cloned()
        .unwrap_or_else(|| "neo4j".to_string());
    let password = credentials
        .get(KEY_PASSWORD)
        .ok_or_else(|| ConnectorError::ConnectionError(format!("'{KEY_PASSWORD}' credential is required")))?;
    let database = credentials
        .get(KEY_DATABASE)
        .cloned()
        .unwrap_or_else(|| "neo4j".to_string());

    // The URI scheme selects the TLS mode of the Bolt connection:
    //   * `neo4j://`     -> plaintext (no TLS)
    //   * `neo4j+s://`   -> TLS, verify the server certificate against the
    //                       trust store (system roots plus any CA provided below)
    //   * `neo4j+ssc://` -> TLS; neo4rs 0.8 still verifies the server
    //                       certificate
    // The connector does not force a scheme here; the operator supplies the
    // appropriate `URI`. For a private/custom CA, use `neo4j+s` and
    // provide it through `CA_CERT`.
    let mut builder = neo4rs::ConfigBuilder::default()
        .uri(uri)
        .user(&username)
        .password(password)
        .db(database.as_str());

    // neo4rs 0.8 accepts a CA certificate path, while credentials from the
    // Kubernetes Secret contain the PEM contents. Keep the temporary file
    // alive until Graph::connect has built its TLS connector and loaded the
    // certificate; NamedTempFile then removes it automatically.
    let _ca_cert_file = if let Some(ca_cert_pem) = credentials.get(KEY_CA_CERT) {
        let mut file = NamedTempFile::new()
            .map_err(|e| ConnectorError::IOError(format!("Failed to create temporary Neo4j CA certificate: {e}")))?;
        file.write_all(ca_cert_pem.as_bytes())
            .map_err(|e| ConnectorError::IOError(format!("Failed to write temporary Neo4j CA certificate: {e}")))?;
        builder = builder.with_client_certificate(file.path());
        Some(file)
    } else {
        None
    };

    let config = builder
        .build()
        .map_err(|e| ConnectorError::ConnectionError(format!("Invalid Neo4j config: {e}")))?;

    tokio::time::timeout(connection_timeout, Graph::connect(config))
        .await
        .map_err(|_| ConnectorError::ConnectionError("Connection timeout".to_string()))?
        .map_err(|e| ConnectorError::ConnectionError(format!("Failed to connect to Neo4j: {e}")))
}

const PROVIDER: &str = "neo4j";

#[async_trait::async_trait]
impl FlightConnector for Neo4jConnector {
    fn provider(&self) -> String {
        PROVIDER.to_string()
    }

    fn description(&self) -> String {
        "Neo4j graph database connector".to_string()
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

        let graph = self
            .graphs
            .try_get_with(cache_key, async {
                let credentials = credentials_resolver.resolve(data_connection).await?;
                build_graph(&credentials, connection_timeout).await
            })
            .await
            .map_err(|e| Arc::try_unwrap(e).unwrap_or_else(|arc| (*arc).clone()))?;

        Ok(Arc::new(Neo4jReader { graph }))
    }
}

pub struct Neo4jReader {
    graph: Graph,
}

#[async_trait::async_trait]
impl DataReader for Neo4jReader {
    fn provider(&self) -> String {
        PROVIDER.to_string()
    }

    #[tracing::instrument(skip_all, fields(connector.provider = PROVIDER))]
    async fn schema(&self, query: &str) -> Result<Arc<Query>, ConnectorError> {
        let first = ReadTxn::spawn(self.graph.clone(), query.to_owned(), 1)
            .next_chunk()
            .await?
            .and_then(|rows| rows.into_iter().next());
        let row = match first {
            Some(row) => row,
            None => {
                return Ok(Arc::new(Query::new(query.to_owned(), Arc::new(Schema::empty()))));
            },
        };

        let json_row: serde_json::Value = row
            .to()
            .map_err(|e| ConnectorError::SQLError(format!("Failed to deserialize row: {e}")))?;

        let obj = json_row
            .as_object()
            .ok_or_else(|| ConnectorError::SQLError("Expected row to be a JSON object".to_string()))?;

        let fields: Vec<Field> = obj
            .keys()
            .map(|key| {
                let arrow_type = match row.get::<BoltType>(key) {
                    Ok(bt) => types::bolt_type_to_arrow(&bt),
                    Err(_) => ArrowDataType::Utf8,
                };
                Field::new(key, arrow_type, true)
            })
            .collect();

        Ok(Arc::new(Query::new(query.to_owned(), Arc::new(Schema::new(fields)))))
    }

    #[tracing::instrument(skip_all, fields(connector.provider = PROVIDER, batch_size = options.batch_size))]
    async fn read_tabular(&self, query: Arc<Query>, options: &QueryOptions) -> QueryOutput {
        let graph = self.graph.clone();
        let schema = query.schema.clone();
        let query = query.query.clone();
        let batch_size = options.batch_size;

        let stream = async_stream::try_stream! {
            let mut txn = ReadTxn::spawn(graph, query, batch_size);
            while let Some(rows) = txn.next_chunk().await? {
                yield rows_to_record_batch(&schema, &rows)?;
            }
        };

        Ok(Box::pin(stream)
            as Pin<
                Box<dyn Stream<Item = Result<RecordBatch, ConnectorError>> + Send>,
            >)
    }

    #[tracing::instrument(skip_all, fields(connector.provider = PROVIDER))]
    async fn check_connection(&self) -> Result<(), ConnectorError> {
        let mut result = self
            .graph
            .execute(neo4rs::query("RETURN 1"))
            .await
            .map_err(map_neo4j_error)?;

        result.next().await.map_err(map_neo4j_error)?;
        Ok(())
    }
}

// neo4rs retries Graph::execute with exponential backoff until a delay would
// exceed 60 seconds, but does not retry transactions.
const RETRY_BUDGET: Duration = Duration::from_secs(60);
const RETRY_INITIAL_DELAY: Duration = Duration::from_millis(1);

type Chunk = Result<(Vec<neo4rs::Row>, bool), ConnectorError>;

// Graph::execute runs an auto-commit query. When its stream is dropped early,
// e.g. on a Flight idle timeout, the connection returns to the pool with the
// result still open, and the server keeps that transaction until the pool's
// RESET on the next checkout. An explicit transaction is rolled back at once.
//
// neo4rs reads Bolt messages with cancel-unsafe reads and cannot evict a
// pooled connection, so dropping a read mid-exchange would return a connection
// whose next reply belongs to the abandoned request. A task therefore owns the
// transaction, completes every exchange it starts, and rolls back once the
// reader stops asking for rows.
struct ReadTxn {
    requests: mpsc::Sender<oneshot::Sender<Chunk>>,
    done: bool,
}

impl ReadTxn {
    fn spawn(graph: Graph, query: String, batch_size: usize) -> Self {
        let (requests, receiver) = mpsc::channel(1);
        tokio::spawn(serve_read(graph, query, batch_size.max(1), receiver).in_current_span());
        Self { requests, done: false }
    }

    async fn next_chunk(&mut self) -> Result<Option<Vec<neo4rs::Row>>, ConnectorError> {
        if self.done {
            return Ok(None);
        }
        let (reply, response) = oneshot::channel();
        let chunk = match self.requests.send(reply).await {
            Ok(()) => response.await.ok(),
            Err(_) => None,
        };
        let (rows, last) = match chunk {
            Some(Ok(chunk)) => chunk,
            Some(Err(e)) => {
                self.done = true;
                return Err(e);
            },
            None => {
                self.done = true;
                return Err(ConnectorError::SQLError(
                    "Neo4j read task stopped unexpectedly".to_string(),
                ));
            },
        };
        self.done = last;
        Ok((!rows.is_empty()).then_some(rows))
    }
}

async fn serve_read(
    graph: Graph,
    query: String,
    batch_size: usize,
    mut requests: mpsc::Receiver<oneshot::Sender<Chunk>>,
) {
    let Some(mut reply) = requests.recv().await else {
        return;
    };
    let (mut txn, mut rows) = match start_read(&graph, &query, &mut reply).await {
        Ok(Some(started)) => started,
        Ok(None) => return,
        Err(e) => {
            let _ = reply.send(Err(e));
            return;
        },
    };
    loop {
        let mut chunk = Vec::with_capacity(batch_size);
        let last = loop {
            if reply.is_closed() {
                return rollback(txn).await;
            }
            match rows.next(&mut txn).await {
                Ok(Some(row)) => {
                    chunk.push(row);
                    if chunk.len() >= batch_size {
                        break false;
                    }
                },
                Ok(None) => break true,
                Err(e) => {
                    let _ = reply.send(Err(map_neo4j_error(e)));
                    return rollback(txn).await;
                },
            }
        };
        if last {
            let result = txn.commit().await.map_err(map_neo4j_error);
            let _ = reply.send(result.map(|()| (chunk, true)));
            return;
        }
        if reply.send(Ok((chunk, false))).is_err() {
            break;
        }
        match requests.recv().await {
            Some(next) => reply = next,
            None => break,
        }
    }
    rollback(txn).await;
}

// Returns None when the reader goes away while a retry is pending.
async fn start_read(
    graph: &Graph,
    query: &str,
    reply: &mut oneshot::Sender<Chunk>,
) -> Result<Option<(Txn, RowStream)>, ConnectorError> {
    let started = Instant::now();
    let mut delay = RETRY_INITIAL_DELAY;
    loop {
        if reply.is_closed() {
            return Ok(None);
        }
        let e = match try_start_read(graph, query, reply).await {
            Ok(read) => return Ok(read),
            Err(e) => e,
        };
        let wait = jitter(delay);
        if !is_retryable(&e) || started.elapsed() + wait > RETRY_BUDGET {
            return Err(map_neo4j_error(e));
        }
        tracing::warn!(
            retry_in_ms = wait.as_millis(),
            "Retrying Neo4j query after transient error: {e}"
        );
        tokio::select! {
            () = tokio::time::sleep(wait) => {},
            () = reply.closed() => return Ok(None),
        }
        delay = delay.saturating_mul(2);
    }
}

// start_txn waits for a pooled connection and then sends BEGIN, and cannot be
// raced against the reader without risking an interrupted BEGIN. A reader that
// left meanwhile is caught before RUN instead.
async fn try_start_read(
    graph: &Graph,
    query: &str,
    reply: &oneshot::Sender<Chunk>,
) -> neo4rs::Result<Option<(Txn, RowStream)>> {
    let mut txn = graph.start_txn().await?;
    if reply.is_closed() {
        rollback(txn).await;
        return Ok(None);
    }
    let rows = txn.execute(neo4rs::query(query)).await?;
    Ok(Some((txn, rows)))
}

async fn rollback(txn: Txn) {
    // A failed rollback leaves cleanup to the pool's RESET on the next checkout.
    if let Err(e) = txn.rollback().await {
        tracing::debug!("Neo4j rollback failed: {e}");
    }
}

fn jitter(delay: Duration) -> Duration {
    let unit = RandomState::new().hash_one(()) as f64 / u64::MAX as f64;
    delay.mul_f64(0.58 + 0.84 * unit)
}

fn is_retryable(e: &neo4rs::Error) -> bool {
    use neo4rs::{Neo4jClientErrorKind as Client, Neo4jErrorKind as Kind, Neo4jSecurityErrorKind as Security};
    let kind = match e {
        neo4rs::Error::Neo4j(e) => e.kind(),
        neo4rs::Error::UnexpectedMessage(msg) => match begin_failure_code(msg) {
            Some(code) => Kind::from(code),
            None => return false,
        },
        _ => return false,
    };
    matches!(
        kind,
        Kind::Transient | Kind::Client(Client::SessionExpired | Client::Security(Security::AuthorizationExpired))
    )
}

// Txn::new reports a failed BEGIN as UnexpectedMessage carrying the Debug
// output of the Bolt FAILURE, so its Neo4j status code is only available as text.
fn begin_failure_code(msg: &str) -> Option<&str> {
    let failure = msg.strip_prefix("unexpected response for BEGIN: Failure")?;
    let code = &failure[failure.find("\"Neo.")? + 1..];
    Some(&code[..code.find('"')?])
}

fn map_neo4j_error(e: neo4rs::Error) -> ConnectorError {
    let msg = e.to_string().to_lowercase();
    if msg.contains("permission")
        || msg.contains("not allowed")
        || msg.contains("read only")
        || msg.contains("write operations are not allowed")
    {
        return ConnectorError::InvalidRequest("Data source is read-only".to_string());
    }
    ConnectorError::SQLError(e.to_string())
}

fn rows_to_record_batch(schema: &Arc<Schema>, rows: &[neo4rs::Row]) -> Result<RecordBatch, ConnectorError> {
    let arrays: Vec<ArrayRef> = schema
        .fields()
        .iter()
        .map(|field| build_column_array(field.name(), field.data_type(), rows))
        .collect::<Result<_, _>>()?;

    RecordBatch::try_new(Arc::clone(schema), arrays).map_err(|e| ConnectorError::SQLError(e.to_string()))
}

fn build_column_array(
    field_name: &str,
    data_type: &ArrowDataType,
    rows: &[neo4rs::Row],
) -> Result<ArrayRef, ConnectorError> {
    match data_type {
        ArrowDataType::Boolean => {
            let vals: Vec<Option<bool>> = rows
                .iter()
                .map(|r| r.get::<Option<bool>>(field_name).ok().flatten())
                .collect();
            Ok(Arc::new(BooleanArray::from(vals)))
        },
        ArrowDataType::Int64 => {
            let vals: Vec<Option<i64>> = rows
                .iter()
                .map(|r| r.get::<Option<i64>>(field_name).ok().flatten())
                .collect();
            Ok(Arc::new(Int64Array::from(vals)))
        },
        ArrowDataType::Float64 => {
            let vals: Vec<Option<f64>> = rows
                .iter()
                .map(|r| r.get::<Option<f64>>(field_name).ok().flatten())
                .collect();
            Ok(Arc::new(Float64Array::from(vals)))
        },
        ArrowDataType::Date32 => {
            let epoch = chrono::NaiveDate::from_ymd_opt(1970, 1, 1).unwrap();
            let vals: Vec<Option<i32>> = rows
                .iter()
                .map(|r| {
                    r.get::<chrono::NaiveDate>(field_name)
                        .ok()
                        .map(|d| (d - epoch).num_days() as i32)
                })
                .collect();
            Ok(Arc::new(Date32Array::from(vals)))
        },
        ArrowDataType::Timestamp(TimeUnit::Millisecond, tz) => {
            let vals: Vec<Option<i64>> = rows
                .iter()
                .map(|r| {
                    r.get::<BoltType>(field_name).ok().and_then(|bt| match bt {
                        BoltType::DateTime(dt) => {
                            let chrono_dt: chrono::DateTime<chrono::FixedOffset> = dt.try_into().ok()?;
                            Some(chrono_dt.timestamp_millis())
                        },
                        BoltType::DateTimeZoneId(_) => r
                            .get::<chrono::DateTime<chrono::FixedOffset>>(field_name)
                            .ok()
                            .map(|dt| dt.timestamp_millis()),
                        BoltType::LocalDateTime(dt) => {
                            let chrono_dt: chrono::NaiveDateTime = dt.try_into().ok()?;
                            Some(chrono_dt.and_utc().timestamp_millis())
                        },
                        _ => None,
                    })
                })
                .collect();
            let arr = TimestampMillisecondArray::from(vals);
            if let Some(tz) = tz {
                Ok(Arc::new(arr.with_timezone(tz.as_ref())))
            } else {
                Ok(Arc::new(arr))
            }
        },
        ArrowDataType::Binary => {
            let bolt_vals: Vec<Option<Vec<u8>>> = rows.iter().map(|r| r.get::<Vec<u8>>(field_name).ok()).collect();
            let refs: Vec<Option<&[u8]>> = bolt_vals.iter().map(|v| v.as_deref()).collect();
            Ok(Arc::new(BinaryArray::from(refs)))
        },
        _ => {
            let vals: Vec<Option<String>> = rows.iter().map(|r| extract_as_string(r, field_name)).collect();
            Ok(Arc::new(StringArray::from(vals)))
        },
    }
}

fn extract_as_string(row: &neo4rs::Row, key: &str) -> Option<String> {
    if let Ok(Some(s)) = row.get::<Option<String>>(key) {
        return Some(s);
    }
    if let Ok(bolt) = row.get::<BoltType>(key) {
        return match bolt {
            BoltType::Null(_) => None,
            other => Some(types::bolt_value_to_json(&other).to_string()),
        };
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Array;

    #[test]
    fn test_connector_provider() {
        let connector = Neo4jConnector::new(
            Duration::from_secs(300),
            Duration::from_secs(60),
            100,
            ConnectorConfig::default(),
        );
        assert_eq!(connector.provider(), "neo4j");
    }

    #[test]
    fn test_connector_description() {
        let connector = Neo4jConnector::new(
            Duration::from_secs(300),
            Duration::from_secs(60),
            100,
            ConnectorConfig::default(),
        );
        assert_eq!(connector.description(), "Neo4j graph database connector");
    }

    #[test]
    fn test_map_neo4j_error_permission_denied() {
        let err = map_neo4j_error(neo4rs::Error::UnsupportedScheme("permission denied".into()));
        assert!(matches!(err, ConnectorError::InvalidRequest(_)));
    }

    #[test]
    fn test_build_column_array_boolean() {
        let fields = neo4rs::BoltList::from(vec![BoltType::String("active".into())]);
        let data1 = neo4rs::BoltList::from(vec![BoltType::Boolean(neo4rs::BoltBoolean { value: true })]);
        let data2 = neo4rs::BoltList::from(vec![BoltType::Boolean(neo4rs::BoltBoolean { value: false })]);
        let rows = vec![
            neo4rs::Row::new(fields.clone(), data1),
            neo4rs::Row::new(fields.clone(), data2),
        ];
        let arr = build_column_array("active", &ArrowDataType::Boolean, &rows).unwrap();
        let bool_arr = arr.as_any().downcast_ref::<BooleanArray>().unwrap();
        assert_eq!(bool_arr.len(), 2);
        assert!(bool_arr.value(0));
        assert!(!bool_arr.value(1));
    }

    #[test]
    fn test_build_column_array_int64() {
        let fields = neo4rs::BoltList::from(vec![BoltType::String("count".into())]);
        let data1 = neo4rs::BoltList::from(vec![BoltType::Integer(neo4rs::BoltInteger { value: 42 })]);
        let data2 = neo4rs::BoltList::from(vec![BoltType::Null(neo4rs::BoltNull)]);
        let rows = vec![
            neo4rs::Row::new(fields.clone(), data1),
            neo4rs::Row::new(fields.clone(), data2),
        ];
        let arr = build_column_array("count", &ArrowDataType::Int64, &rows).unwrap();
        let int_arr = arr.as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(int_arr.value(0), 42);
        assert!(int_arr.is_null(1));
    }

    #[test]
    fn test_build_column_array_float64() {
        let fields = neo4rs::BoltList::from(vec![BoltType::String("score".into())]);
        let data = neo4rs::BoltList::from(vec![BoltType::Float(neo4rs::BoltFloat { value: 2.72 })]);
        let rows = vec![neo4rs::Row::new(fields, data)];
        let arr = build_column_array("score", &ArrowDataType::Float64, &rows).unwrap();
        let f_arr = arr.as_any().downcast_ref::<Float64Array>().unwrap();
        assert!((f_arr.value(0) - 2.72).abs() < f64::EPSILON);
    }

    #[test]
    fn test_build_column_array_utf8_fallback() {
        let fields = neo4rs::BoltList::from(vec![BoltType::String("name".into())]);
        let data = neo4rs::BoltList::from(vec![BoltType::String("Alice".into())]);
        let rows = vec![neo4rs::Row::new(fields, data)];
        let arr = build_column_array("name", &ArrowDataType::Utf8, &rows).unwrap();
        let str_arr = arr.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(str_arr.value(0), "Alice");
    }

    #[test]
    fn test_rows_to_record_batch() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("name", ArrowDataType::Utf8, true),
            Field::new("age", ArrowDataType::Int64, true),
        ]));
        let fields = neo4rs::BoltList::from(vec![BoltType::String("name".into()), BoltType::String("age".into())]);
        let data1 = neo4rs::BoltList::from(vec![
            BoltType::String("Alice".into()),
            BoltType::Integer(neo4rs::BoltInteger { value: 30 }),
        ]);
        let data2 = neo4rs::BoltList::from(vec![
            BoltType::String("Bob".into()),
            BoltType::Integer(neo4rs::BoltInteger { value: 25 }),
        ]);
        let rows = vec![
            neo4rs::Row::new(fields.clone(), data1),
            neo4rs::Row::new(fields.clone(), data2),
        ];
        let batch = rows_to_record_batch(&schema, &rows).unwrap();
        assert_eq!(batch.num_rows(), 2);
        assert_eq!(batch.num_columns(), 2);

        let name_arr = batch.column(0).as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(name_arr.value(0), "Alice");
        assert_eq!(name_arr.value(1), "Bob");

        let age_arr = batch.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(age_arr.value(0), 30);
        assert_eq!(age_arr.value(1), 25);
    }
}

#[cfg(test)]
mod txn_tests {
    use super::*;
    use futures::StreamExt;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::Notify;
    use tokio::time::timeout;

    const QUERY: &str = "RETURN 1 AS n";
    const TRANSIENT: &str = "Neo.TransientError.General.DatabaseUnavailable";

    // A Bolt 4.1 server that answers every query with one row. It can hold the
    // first reply to one message, or fail the first instance of one message.
    #[derive(Default)]
    struct Bolt {
        ops: Mutex<Vec<&'static str>>,
        hold: Option<&'static str>,
        held: Notify,
        release: Notify,
        holding: AtomicBool,
        fail: Option<(&'static str, &'static str)>,
        failed: AtomicBool,
    }

    impl Bolt {
        fn holding(op: &'static str) -> Arc<Self> {
            Arc::new(Self {
                hold: Some(op),
                ..Self::default()
            })
        }

        fn failing(op: &'static str, code: &'static str) -> Arc<Self> {
            Arc::new(Self {
                fail: Some((op, code)),
                ..Self::default()
            })
        }

        fn ops(&self) -> Vec<&'static str> {
            self.ops.lock().unwrap().clone()
        }

        fn count(&self, op: &str) -> usize {
            self.ops().iter().filter(|o| **o == op).count()
        }

        async fn serve(self: Arc<Self>, mut s: TcpStream) -> std::io::Result<()> {
            s.read_exact(&mut [0; 20]).await?;
            s.write_all(&[0, 0, 1, 4]).await?;
            loop {
                let mut message = vec![];
                loop {
                    let len = s.read_u16().await? as usize;
                    if len == 0 {
                        break;
                    }
                    let mut chunk = vec![0; len];
                    s.read_exact(&mut chunk).await?;
                    message.extend(chunk);
                }
                let op = match message[1] {
                    0x01 => "HELLO",
                    0x0f => "RESET",
                    0x10 => "RUN",
                    0x11 => "BEGIN",
                    0x12 => "COMMIT",
                    0x13 => "ROLLBACK",
                    0x3f => "PULL",
                    other => panic!("unexpected Bolt message {other:#x}"),
                };
                self.ops.lock().unwrap().push(op);
                if self.hold == Some(op) && !self.holding.swap(true, Ordering::SeqCst) {
                    self.held.notify_one();
                    self.release.notified().await;
                }
                let reply = match (self.fail, op) {
                    (Some((fail, code)), _) if fail == op && !self.failed.swap(true, Ordering::SeqCst) => {
                        frame(&failure(code))
                    },
                    (_, "RUN") => frame(&[
                        0xB1, 0x70, 0xA1, 0x86, b'f', b'i', b'e', b'l', b'd', b's', 0x91, 0x81, b'n',
                    ]),
                    (_, "PULL") => [frame(&[0xB1, 0x71, 0x91, 1]), frame(&[0xB1, 0x70, 0xA0])].concat(),
                    _ => frame(&[0xB1, 0x70, 0xA0]),
                };
                s.write_all(&reply).await?;
            }
        }
    }

    fn frame(message: &[u8]) -> Vec<u8> {
        let len = u16::try_from(message.len()).unwrap();
        [&len.to_be_bytes()[..], message, &[0, 0]].concat()
    }

    fn failure(code: &str) -> Vec<u8> {
        let mut message = vec![0xB1, 0x7F, 0xA2, 0x84];
        message.extend(b"code");
        message.extend([0xD0, u8::try_from(code.len()).unwrap()]);
        message.extend(code.as_bytes());
        message.push(0x87);
        message.extend(b"message");
        message.push(0x86);
        message.extend(b"failed");
        message
    }

    async fn reader(bolt: &Arc<Bolt>) -> Neo4jReader {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = neo4rs::ConfigBuilder::default()
            .uri(format!("bolt://{}", listener.local_addr().unwrap()))
            .user("neo4j")
            .password("neo4j")
            .max_connections(1)
            .build()
            .unwrap();
        let bolt = bolt.clone();
        tokio::spawn(async move {
            loop {
                let (s, _) = listener.accept().await.unwrap();
                tokio::spawn(bolt.clone().serve(s));
            }
        });
        Neo4jReader {
            graph: Graph::connect(config).await.unwrap(),
        }
    }

    fn query() -> Arc<Query> {
        let schema = Schema::new(vec![Field::new("n", ArrowDataType::Int64, true)]);
        Arc::new(Query::new(QUERY.to_owned(), Arc::new(schema)))
    }

    async fn assert_next_query_reads_row(reader: &Neo4jReader) {
        let schema = reader.schema(QUERY).await.unwrap().schema.clone();
        assert_eq!(schema.fields().len(), 1);
        assert_eq!(schema.field(0).name(), "n");
        let mut stream = reader.read_tabular(query(), &QueryOptions::default()).await.unwrap();
        let batch = stream.next().await.unwrap().unwrap();
        assert_eq!(
            batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0),
            1
        );
        assert!(stream.next().await.is_none());
    }

    async fn wait_for(bolt: &Bolt, ops: &[&str]) {
        timeout(Duration::from_secs(5), async {
            while !bolt.ops().starts_with(ops) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("expected {ops:?}, server saw {:?}", bolt.ops()));
    }

    // The server must see the held exchange complete before the rollback.
    async fn cancel_read_while_held(op: &'static str, expected: &[&str]) {
        let bolt = Bolt::holding(op);
        let reader = reader(&bolt).await;
        let mut stream = reader.read_tabular(query(), &QueryOptions::default()).await.unwrap();
        tokio::select! {
            () = bolt.held.notified() => {},
            _ = stream.next() => panic!("read finished while the server held {op}"),
        }
        drop(stream);
        bolt.release.notify_one();
        assert_next_query_reads_row(&reader).await;
        wait_for(&bolt, expected).await;
    }

    #[tokio::test]
    async fn read_cancelled_during_pull_keeps_connection_usable() {
        let expected = ["HELLO", "BEGIN", "RUN", "PULL", "ROLLBACK", "RESET", "BEGIN"];
        timeout(Duration::from_secs(10), cancel_read_while_held("PULL", &expected))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn read_cancelled_during_run_keeps_connection_usable() {
        let expected = ["HELLO", "BEGIN", "RUN", "ROLLBACK", "RESET", "BEGIN"];
        timeout(Duration::from_secs(10), cancel_read_while_held("RUN", &expected))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn read_cancelled_during_begin_keeps_connection_usable() {
        let expected = ["HELLO", "BEGIN", "ROLLBACK", "RESET", "BEGIN"];
        timeout(Duration::from_secs(10), cancel_read_while_held("BEGIN", &expected))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn reads_cancelled_while_waiting_for_the_pool_skip_run() {
        timeout(Duration::from_secs(10), async {
            let bolt = Bolt::holding("PULL");
            let reader = reader(&bolt).await;
            let mut busy = reader.read_tabular(query(), &QueryOptions::default()).await.unwrap();
            tokio::select! {
                () = bolt.held.notified() => {},
                _ = busy.next() => panic!("read finished while the server held PULL"),
            }
            for _ in 0..3 {
                let mut queued = reader.read_tabular(query(), &QueryOptions::default()).await.unwrap();
                assert!(timeout(Duration::from_millis(50), queued.next()).await.is_err());
            }
            drop(busy);
            bolt.release.notify_one();
            assert_next_query_reads_row(&reader).await;
            // The busy read, the three queued reads and the one-row schema
            // probe roll back. RUN comes only from the busy read and the
            // schema probe and read in assert_next_query_reads_row.
            timeout(Duration::from_secs(5), async {
                while bolt.count("ROLLBACK") < 5 {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap_or_else(|_| panic!("server saw {:?}", bolt.ops()));
            assert_eq!(bolt.count("RUN"), 3, "server saw {:?}", bolt.ops());
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn schema_cancelled_during_pull_keeps_connection_usable() {
        timeout(Duration::from_secs(10), async {
            let bolt = Bolt::holding("PULL");
            let reader = reader(&bolt).await;
            tokio::select! {
                () = bolt.held.notified() => {},
                _ = reader.schema(QUERY) => panic!("schema finished while the server held PULL"),
            }
            bolt.release.notify_one();
            assert_next_query_reads_row(&reader).await;
            wait_for(&bolt, &["HELLO", "BEGIN", "RUN", "PULL", "ROLLBACK", "RESET", "BEGIN"]).await;
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn abandoned_read_rolls_back() {
        timeout(Duration::from_secs(10), async {
            let bolt = Arc::new(Bolt::default());
            let reader = reader(&bolt).await;
            let mut stream = reader
                .read_tabular(query(), &QueryOptions { batch_size: 1 })
                .await
                .unwrap();
            assert_eq!(stream.next().await.unwrap().unwrap().num_rows(), 1);
            drop(stream);
            wait_for(&bolt, &["HELLO", "BEGIN", "RUN", "PULL", "ROLLBACK"]).await;
            assert_eq!(bolt.count("COMMIT"), 0);
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn completed_read_commits() {
        timeout(Duration::from_secs(10), async {
            let bolt = Arc::new(Bolt::default());
            let reader = reader(&bolt).await;
            let mut stream = reader.read_tabular(query(), &QueryOptions::default()).await.unwrap();
            assert_eq!(stream.next().await.unwrap().unwrap().num_rows(), 1);
            assert!(stream.next().await.is_none());
            assert_eq!(bolt.ops(), ["HELLO", "BEGIN", "RUN", "PULL", "COMMIT"]);
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn transient_failures_are_retried() {
        for op in ["BEGIN", "RUN"] {
            let bolt = Bolt::failing(op, TRANSIENT);
            let reader = reader(&bolt).await;
            timeout(Duration::from_secs(10), assert_next_query_reads_row(&reader))
                .await
                .unwrap();
            assert!(bolt.failed.load(Ordering::SeqCst));
            // One retry for schema, plus one attempt for the read.
            assert_eq!(bolt.count(op), 3, "{op}: {:?}", bolt.ops());
        }
    }

    #[tokio::test]
    async fn other_failures_are_not_retried() {
        for op in ["BEGIN", "RUN"] {
            let bolt = Bolt::failing(op, "Neo.ClientError.Statement.SyntaxError");
            let reader = reader(&bolt).await;
            let result = timeout(Duration::from_secs(10), reader.schema(QUERY)).await.unwrap();
            assert!(result.is_err(), "{op}");
            assert_eq!(bolt.count(op), 1, "{op}: {:?}", bolt.ops());
        }
    }

    #[test]
    fn begin_failure_code_parses_failure_debug_output() {
        let msg = r#"unexpected response for BEGIN: Failure(Failure { metadata: BoltMap { value: {BoltString { value: "message" }: String(BoltString { value: "failed" }), BoltString { value: "code" }: String(BoltString { value: "Neo.TransientError.General.DatabaseUnavailable" })} } })"#;
        assert_eq!(begin_failure_code(msg), Some(TRANSIENT));
        assert_eq!(begin_failure_code("unexpected response for RUN: Failure(..)"), None);
        assert_eq!(begin_failure_code("unexpected response for BEGIN: Record(..)"), None);
    }
}
