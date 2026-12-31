use std::sync::Arc;
use std::time::Instant;

use arrow::array::{ArrayRef, BinaryArray, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use commons::api::connections::{DataConnectionResource, DataFormat};
use commons::api::connector::{
    BinaryQuery, CredentialsResolver, DataReader, FlightConnector, Query, QueryOptions, QueryOutput, TableInfo,
};
use commons::api::errors::ConnectorError;
use commons::utils::audit::AuditConfig;

const PROVIDER: &str = "sample";
const TABLE_NAME: &str = "sample_data";
/// The one path the sample serves through `read_binary`.
const SAMPLE_BINARY_PATH: &str = "sample-data.bin";
/// The payload served for `SAMPLE_BINARY_PATH`.
const SAMPLE_BINARY_DATA: &[u8] = b"hello from the sample connector binary download\n";
/// SAMPLE_CHUNK_SIZE re-cuts the payload the way a real connector re-cuts its
/// transport stream into `chunk_size`-sized pieces (from its
/// `[connectors.<provider>]` config) so a single batch stays bounded.
const SAMPLE_CHUNK_SIZE: usize = 16;

/// MAX_AUDIT_QUERY_LEN bounds the query in the sample's audit records,
/// mirroring the flight service's own bound so a large statement cannot
/// flood the audit stream.
const MAX_AUDIT_QUERY_LEN: usize = 4096;

/// audit_query returns the query text for an audit record when query
/// logging is enabled, truncated to MAX_AUDIT_QUERY_LEN.
fn audit_query(audit: AuditConfig, query: &str) -> Option<String> {
    if !audit.log_queries {
        return None;
    }
    if query.chars().count() <= MAX_AUDIT_QUERY_LEN {
        return Some(query.to_string());
    }
    Some(format!(
        "{}...[truncated]",
        query.chars().take(MAX_AUDIT_QUERY_LEN).collect::<String>()
    ))
}

/// sql_like_match reports whether `value` matches a SQL LIKE-style pattern
/// (`%` matches any run of characters, `_` matches exactly one). The Flight
/// service passes the CommandGetTables pattern through verbatim and does not
/// re-filter results, so a connector must apply it itself — see
/// `S3Reader::list_tables` for the same matcher against object keys.
fn sql_like_match(value: &str, pattern: &str) -> bool {
    let value: Vec<char> = value.chars().collect();
    let pattern: Vec<char> = pattern.chars().collect();

    let (mut vi, mut pi) = (0usize, 0usize);
    let (mut star_pi, mut star_vi): (Option<usize>, usize) = (None, 0);

    while vi < value.len() {
        if pi < pattern.len() && (pattern[pi] == '_' || pattern[pi] == value[vi]) {
            vi += 1;
            pi += 1;
        } else if pi < pattern.len() && pattern[pi] == '%' {
            star_pi = Some(pi);
            pi += 1;
            star_vi = vi;
        } else if let Some(sp) = star_pi {
            pi = sp + 1;
            star_vi += 1;
            vi = star_vi;
        } else {
            return false;
        }
    }

    while pi < pattern.len() && pattern[pi] == '%' {
        pi += 1;
    }
    pi == pattern.len()
}

/// The factory half of a connector: given a connection (with its
/// credentials), produce a [`DataReader`] that talks to that data source.
/// It carries the process audit configuration read from AUDIT_ENABLED and
/// AUDIT_LOG_QUERIES so the sample can emit its own records with the same
/// `audit` target the flight service uses for its RPC-level records.
pub struct SampleConnector {
    audit: AuditConfig,
}

impl SampleConnector {
    /// Creates a connector that emits audit records when `audit` enables them.
    pub fn new(audit: AuditConfig) -> Self {
        Self { audit }
    }
}

#[async_trait::async_trait]
impl FlightConnector for SampleConnector {
    fn provider(&self) -> String {
        PROVIDER.to_string()
    }

    fn description(&self) -> String {
        "Serves a small static table; a starting point for custom connectors".to_string()
    }

    fn supported_formats(&self) -> Vec<DataFormat> {
        // The sample serves both formats: typed rows through `read_tabular`
        // and its object through `read_binary`, like the s3 and uri
        // connectors do.
        vec![DataFormat::Tabular, DataFormat::Binary]
    }

    async fn get_reader(
        &self,
        data_connection: &DataConnectionResource,
        credentials_resolver: &dyn CredentialsResolver,
    ) -> Result<Arc<dyn DataReader>, ConnectorError> {
        // The sample resolves credentials the way a real connector would but
        // does not connect anywhere; it logs only the URI's length, never its
        // value.
        let started = Instant::now();
        let credentials = credentials_resolver.resolve(data_connection).await?;
        match credentials.get("URI") {
            Some(uri) => tracing::info!(
                connection.id = %data_connection.metadata.id,
                connection.name = %data_connection.resource.name,
                uri_length = uri.len(),
                "URI credential found in connection credentials; value not logged"
            ),
            None => tracing::info!(
                connection.id = %data_connection.metadata.id,
                connection.name = %data_connection.resource.name,
                "URI credential not found in connection credentials"
            ),
        }
        // The flight service already audits every RPC; this connector-level
        // record shows a custom connector emitting its own records with the
        // same audit target and field names, gated on the same AUDIT_ENABLED
        // flag the controller sets from spec.audit.
        if self.audit.enabled {
            tracing::info!(
                target: "audit",
                resource_id = %data_connection.metadata.id,
                audit.tenant_id = %data_connection.metadata.tenant_id.as_deref().unwrap_or_default(),
                audit.resource = "connection",
                audit.action = "get_reader",
                duration_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
                "Sample connector resolved connection credentials"
            );
        }
        Ok(Arc::new(SampleReader::new(
            data_connection.resource.name.clone(),
            data_connection.metadata.id.clone(),
            data_connection.metadata.tenant_id.clone().unwrap_or_default(),
            self.audit,
        )))
    }
}

/// The data-access half of a connector: describe queries and stream their
/// results as Arrow `RecordBatch`es. It carries the connection's tenant and
/// id plus the audit configuration so its records can identify what was
/// accessed, the same way the flight service's records do.
pub struct SampleReader {
    connection_name: String,
    connection_id: String,
    tenant_id: String,
    audit: AuditConfig,
}

impl SampleReader {
    /// Creates a reader bound to one connection.
    pub fn new(connection_name: String, connection_id: String, tenant_id: String, audit: AuditConfig) -> Self {
        Self {
            connection_name,
            connection_id,
            tenant_id,
            audit,
        }
    }

    fn table_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("message", DataType::Utf8, true),
        ]))
    }

    fn record_batch(&self, schema: SchemaRef) -> Result<RecordBatch, ConnectorError> {
        let ids: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3]));
        let messages: ArrayRef = Arc::new(StringArray::from(vec![
            "hello from the sample connector".to_string(),
            format!("served for connection '{}'", self.connection_name),
            "replace these rows with data from your source".to_string(),
        ]));

        RecordBatch::try_new(schema, vec![ids, messages]).map_err(|e| ConnectorError::SQLError(e.to_string()))
    }
}

#[async_trait::async_trait]
impl DataReader for SampleReader {
    fn provider(&self) -> String {
        PROVIDER.to_string()
    }

    async fn schema(&self, query: &str) -> Result<Arc<Query>, ConnectorError> {
        // A real connector asks its data source to describe the query and
        // maps the result columns to Arrow types. The sample ignores the
        // query text and always returns the static table's schema.
        tracing::debug!(query_length = query.len(), "Describing sample connector query");
        Ok(Arc::new(Query::new(query.to_string(), Self::table_schema())))
    }

    async fn read_tabular(&self, query: Arc<Query>, _options: &QueryOptions) -> QueryOutput {
        // A real connector runs `query.query` against its data source and
        // streams rows in `RecordBatch`es of at most `options.batch_size`
        // rows instead of collecting the whole result in memory. The
        // sample yields a single batch built from static data.
        let batch = self.record_batch(Arc::clone(&query.schema))?;
        if self.audit.enabled {
            tracing::info!(
                target: "audit",
                resource_id = %self.connection_id,
                audit.tenant_id = %self.tenant_id,
                audit.resource = "connection",
                audit.action = "query",
                audit.query = audit_query(self.audit, &query.query).as_deref(),
                "Sample connector read data"
            );
        }
        tracing::debug!(rows = batch.num_rows(), "Reading sample connector data");
        Ok(Box::pin(futures::stream::iter(vec![Ok(batch)])))
    }

    async fn check_connection(&self) -> Result<(), ConnectorError> {
        // A real connector runs a cheap round-trip here, e.g. SELECT 1.
        if self.audit.enabled {
            tracing::info!(
                target: "audit",
                resource_id = %self.connection_id,
                audit.tenant_id = %self.tenant_id,
                audit.resource = "connection",
                audit.action = "check_connection",
                "Sample connector checked connection readiness"
            );
        }
        tracing::debug!("Checking sample connector connection");
        Ok(())
    }

    async fn list_tables(
        &self,
        table_name_filter: Option<&str>,
        include_schema: bool,
    ) -> Result<Vec<TableInfo>, ConnectorError> {
        if self.audit.enabled {
            tracing::info!(
                target: "audit",
                resource_id = %self.connection_id,
                audit.tenant_id = %self.tenant_id,
                audit.resource = "connection",
                audit.action = "list_tables",
                "Sample connector listed tables"
            );
        }
        tracing::debug!(include_schema, "Listing sample connector tables");
        // The platform does not re-filter: applying the pattern here is the
        // connector's job, or client-side filtering silently does nothing.
        if let Some(pattern) = table_name_filter
            && !sql_like_match(TABLE_NAME, pattern)
        {
            return Ok(vec![]);
        }
        let table_schema = if include_schema {
            Self::table_schema().as_ref().clone()
        } else {
            Schema::empty()
        };

        Ok(vec![TableInfo {
            catalog: self.connection_name.clone(),
            schema_name: "main".to_string(),
            table_name: TABLE_NAME.to_string(),
            table_type: "TABLE".to_string(),
            table_schema,
        }])
    }

    async fn can_read_binary(&self, query: Arc<BinaryQuery>) -> Result<(), ConnectorError> {
        // A real connector validates the path and any limits here —
        // existence, permissions, size against `max_binary_response_bytes`.
        // This runs during GetFlightInfo, the last chance for a clean error
        // before any bytes move: once the first batch is yielded the client
        // already has a 200, and later errors only truncate the transfer.
        if query.path == SAMPLE_BINARY_PATH {
            Ok(())
        } else {
            Err(ConnectorError::NotFound("unknown sample binary path".to_string()))
        }
    }

    async fn read_binary(&self, query: Arc<BinaryQuery>) -> QueryOutput {
        // Re-check even though can_read_binary ran: the two calls bracket
        // GetFlightInfo and DoGet, so a real source can change in between.
        if query.path != SAMPLE_BINARY_PATH {
            return Err(ConnectorError::NotFound("unknown sample binary path".to_string()));
        }
        if self.audit.enabled {
            tracing::info!(
                target: "audit",
                resource_id = %self.connection_id,
                audit.tenant_id = %self.tenant_id,
                audit.resource = "connection",
                audit.action = "download_binary",
                audit.query = audit_query(self.audit, &query.path).as_deref(),
                "Sample connector served a binary download"
            );
        }
        // Every batch carries exactly one non-nullable Binary column named
        // "data", re-cut to SAMPLE_CHUNK_SIZE so a single batch stays
        // bounded — the contract the REST download route expects.
        let schema = Arc::new(Schema::new(vec![Field::new("data", DataType::Binary, false)]));
        let batches = SAMPLE_BINARY_DATA
            .chunks(SAMPLE_CHUNK_SIZE)
            .map(|piece| {
                let array = BinaryArray::from_vec(vec![piece]);
                RecordBatch::try_new(schema.clone(), vec![Arc::new(array)])
                    .map_err(|e| ConnectorError::IOError(format!("failed to create batch: {e}")))
            })
            .collect::<Vec<_>>();
        Ok(Box::pin(futures::stream::iter(batches)))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use arrow::array::Array;
    use commons::api::ResourceMetadata;
    use commons::api::connections::{CredentialsRef, DataConnection, DataConnectionStatus};
    use futures::StreamExt;

    use super::*;

    fn reader() -> SampleReader {
        SampleReader::new(
            "my-connection".to_string(),
            "conn-1".to_string(),
            "tenant-1".to_string(),
            AuditConfig::default(),
        )
    }

    fn audited_reader() -> SampleReader {
        SampleReader::new(
            "my-connection".to_string(),
            "conn-1".to_string(),
            "tenant-1".to_string(),
            AuditConfig {
                enabled: true,
                log_queries: true,
            },
        )
    }

    fn sample_connector() -> SampleConnector {
        SampleConnector::new(AuditConfig {
            enabled: true,
            log_queries: true,
        })
    }

    struct StaticResolver {
        credentials: HashMap<String, String>,
    }

    #[async_trait::async_trait]
    impl CredentialsResolver for StaticResolver {
        async fn resolve(
            &self,
            _connection: &DataConnectionResource,
        ) -> Result<HashMap<String, String>, ConnectorError> {
            Ok(self.credentials.clone())
        }
    }

    fn resolver_with(pairs: &[(&str, &str)]) -> StaticResolver {
        StaticResolver {
            credentials: pairs
                .iter()
                .map(|(key, value)| ((*key).to_string(), (*value).to_string()))
                .collect(),
        }
    }

    fn connection_resource() -> DataConnectionResource {
        DataConnectionResource {
            metadata: ResourceMetadata {
                id: "conn-1".to_string(),
                tenant_id: Some("tenant-1".to_string()),
                created_at: "2026-01-01T00:00:00Z".to_string(),
                updated_at: "2026-01-01T00:00:00Z".to_string(),
            },
            resource: DataConnection {
                name: "my-connection".to_string(),
                description: None,
                data_connection_type_id: "type-1".to_string(),
                format: DataFormat::Tabular,
                credentials_ref: CredentialsRef {
                    // The name of a fake Kubernetes Secret object in a test
                    // fixture, not a credential value.
                    secret: "my-secret".to_string(), // nosemgrep: generic-hardcoded-secret
                },
                properties: HashMap::new(),
            },
            status: DataConnectionStatus::default(),
        }
    }

    #[test]
    fn supported_formats_advertises_tabular_and_binary() {
        // The advertisement flows into the connection type's
        // supported_formats status; dropping Binary here makes downloads
        // unreachable even on the direct Flight path.
        assert_eq!(
            sample_connector().supported_formats(),
            vec![DataFormat::Tabular, DataFormat::Binary]
        );
    }

    #[tokio::test]
    async fn get_reader_serves_the_connection_when_uri_is_present() {
        let resolver = resolver_with(&[("URI", "sample://user@sample-host:1234/db")]);

        let reader = sample_connector()
            .get_reader(&connection_resource(), &resolver)
            .await
            .unwrap();

        assert_eq!(reader.provider(), PROVIDER);
        let tables = reader.list_tables(None, false).await.unwrap();
        assert_eq!(tables[0].catalog, "my-connection");
    }

    #[tokio::test]
    async fn get_reader_serves_the_connection_when_uri_is_absent() {
        let resolver = resolver_with(&[]);

        let reader = sample_connector()
            .get_reader(&connection_resource(), &resolver)
            .await
            .unwrap();

        assert_eq!(reader.provider(), PROVIDER);
    }

    #[tokio::test]
    async fn schema_returns_the_static_table_schema() {
        let query = reader().schema("SELECT * FROM sample_data").await.unwrap();

        assert_eq!(query.query, "SELECT * FROM sample_data");
        assert_eq!(query.schema.fields().len(), 2);
        assert_eq!(query.schema.field(0).name(), "id");
        assert_eq!(*query.schema.field(0).data_type(), DataType::Int64);
        assert_eq!(query.schema.field(1).name(), "message");
        assert_eq!(*query.schema.field(1).data_type(), DataType::Utf8);
    }

    #[tokio::test]
    async fn read_tabular_streams_a_single_batch() {
        let reader = reader();
        let query = reader.schema("SELECT * FROM sample_data").await.unwrap();

        let mut stream = reader.read_tabular(query, &QueryOptions::default()).await.unwrap();
        let batch = stream.next().await.unwrap().unwrap();

        assert_eq!(batch.num_rows(), 3);
        assert_eq!(batch.num_columns(), 2);
        assert!(stream.next().await.is_none());
    }

    #[tokio::test]
    async fn list_tables_reports_the_static_table() {
        let tables = reader().list_tables(None, true).await.unwrap();

        assert_eq!(tables.len(), 1);
        assert_eq!(tables[0].catalog, "my-connection");
        assert_eq!(tables[0].table_name, "sample_data");
        assert_eq!(tables[0].table_schema.fields().len(), 2);
    }

    #[tokio::test]
    async fn list_tables_honors_the_name_filter() {
        let reader = reader();

        let tables = reader.list_tables(Some("sample_%"), true).await.unwrap();
        assert_eq!(tables.len(), 1);
        assert_eq!(tables[0].table_name, "sample_data");

        let tables = reader.list_tables(Some("sample_dat_"), true).await.unwrap();
        assert_eq!(tables.len(), 1);

        let tables = reader.list_tables(Some("nomatch%"), true).await.unwrap();
        assert!(tables.is_empty());

        let tables = reader.list_tables(Some("%data"), true).await.unwrap();
        assert_eq!(tables.len(), 1);
    }

    #[test]
    fn sql_like_match_follows_like_semantics() {
        assert!(sql_like_match("sample_data", "sample_data"));
        assert!(sql_like_match("sample_data", "sample%"));
        assert!(sql_like_match("sample_data", "%data"));
        assert!(sql_like_match("sample_data", "sample_dat_"));
        assert!(sql_like_match("sample_data", "%"));
        assert!(!sql_like_match("sample_data", "sample"));
        assert!(!sql_like_match("sample_data", "other_%"));
        assert!(!sql_like_match("sample_data", "_data"));
    }

    #[tokio::test]
    async fn can_read_binary_accepts_only_the_sample_path() {
        let reader = reader();

        reader
            .can_read_binary(Arc::new(BinaryQuery::new(SAMPLE_BINARY_PATH.to_string())))
            .await
            .unwrap();

        let error = reader
            .can_read_binary(Arc::new(BinaryQuery::new("other.bin".to_string())))
            .await
            .unwrap_err();
        assert!(matches!(error, ConnectorError::NotFound(_)));
    }

    #[tokio::test]
    async fn read_binary_streams_single_column_chunks() {
        let reader = reader();
        let mut stream = reader
            .read_binary(Arc::new(BinaryQuery::new(SAMPLE_BINARY_PATH.to_string())))
            .await
            .unwrap();

        let mut data = Vec::new();
        let mut batches = 0;
        while let Some(batch) = stream.next().await {
            let batch = batch.unwrap();
            batches += 1;
            assert_eq!(batch.num_columns(), 1);
            assert_eq!(batch.schema().field(0).name(), "data");
            assert_eq!(*batch.schema().field(0).data_type(), DataType::Binary);
            let column = batch.column(0).as_any().downcast_ref::<BinaryArray>().unwrap();
            for i in 0..column.len() {
                data.extend_from_slice(column.value(i));
            }
        }

        // The payload is re-cut into bounded chunks, not one giant batch.
        assert!(batches > 1);
        assert_eq!(data, SAMPLE_BINARY_DATA);
    }

    #[tokio::test]
    async fn read_binary_rejects_unknown_path() {
        let reader = reader();

        let error = match reader
            .read_binary(Arc::new(BinaryQuery::new("nope.bin".to_string())))
            .await
        {
            Err(e) => e,
            Ok(_) => panic!("expected the unknown path to be rejected"),
        };
        assert!(matches!(error, ConnectorError::NotFound(_)));
    }

    #[tokio::test]
    async fn check_connection_succeeds() {
        reader().check_connection().await.unwrap();
    }

    #[tokio::test]
    async fn audit_records_do_not_change_reader_behavior() {
        let reader = audited_reader();

        let query = reader.schema("SELECT * FROM sample_data").await.unwrap();
        let mut stream = reader.read_tabular(query, &QueryOptions::default()).await.unwrap();
        let batch = stream.next().await.unwrap().unwrap();
        assert_eq!(batch.num_rows(), 3);

        let tables = reader.list_tables(None, true).await.unwrap();
        assert_eq!(tables.len(), 1);

        reader.check_connection().await.unwrap();

        let mut binary = Vec::new();
        let mut binary_stream = reader
            .read_binary(Arc::new(BinaryQuery::new(SAMPLE_BINARY_PATH.to_string())))
            .await
            .unwrap();
        while let Some(batch) = binary_stream.next().await {
            let batch = batch.unwrap();
            let column = batch.column(0).as_any().downcast_ref::<BinaryArray>().unwrap();
            for i in 0..column.len() {
                binary.extend_from_slice(column.value(i));
            }
        }
        assert_eq!(binary, SAMPLE_BINARY_DATA);
    }

    #[test]
    fn audit_query_honors_the_log_queries_flag() {
        let disabled = AuditConfig {
            enabled: true,
            log_queries: false,
        };
        let enabled = AuditConfig {
            enabled: true,
            log_queries: true,
        };

        assert_eq!(audit_query(disabled, "SELECT 1"), None);
        assert_eq!(audit_query(enabled, "SELECT 1").as_deref(), Some("SELECT 1"));
    }

    #[test]
    fn audit_query_truncates_long_queries() {
        let enabled = AuditConfig {
            enabled: true,
            log_queries: true,
        };
        let query = "x".repeat(MAX_AUDIT_QUERY_LEN + 10);

        let bounded = audit_query(enabled, &query).unwrap();

        assert!(bounded.ends_with("...[truncated]"));
        let kept = bounded.strip_suffix("...[truncated]").unwrap();
        assert_eq!(kept.chars().count(), MAX_AUDIT_QUERY_LEN);
        assert!(kept.chars().all(|c| c == 'x'));
    }
}
