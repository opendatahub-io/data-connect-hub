use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow::array::{Array, StringArray};
use arrow_flight::sql::{
    Any, Command, CommandStatementQuery, ProstMessageExt, TicketStatementQuery, server::FlightSqlService,
};
use arrow_flight::{
    FlightDescriptor, Ticket, flight_service_server::FlightServiceServer, sql::client::FlightSqlServiceClient,
};
use commons::api::ResourceList;
use commons::api::ResourceMetadata;
use commons::api::connection_types::DataConnectionType;
use commons::api::connection_types::DataConnectionTypeResource;
use commons::api::connection_types::Field;
use commons::api::connections::DataConnectionResource;
use commons::api::connections::DataConnectionState;
use commons::api::connections::DataConnectionStatus;
use commons::api::connections::DataFormat;
use commons::api::connections::{CredentialsRef, DataConnection};
use commons::api::errors::MetaStoreError;
use commons::api::secret::Secret;
use commons::api::storage::{MetaStore, MetaStoreReader};
use commons::utils::audit::AuditConfig;

use commons::api::{X_DATA_CONNECTION_ID, X_TENANT_ID};
use flight_service::flight::registry::ConnectorsRegistry;
use flight_service::flight::service::DataIngestionService;
use flight_service::utils::ConnectorsConfig;
mod common;
use common::InMemorySecretStore;
use futures::TryStreamExt;
use prost::Message;
use sqlite_connector::SqliteConnector;
use sqlx_fips_sqlite as sqlx;
use std::collections::HashMap;
use tokio::net::TcpListener;
use tonic::transport::{Channel, Server};
use tonic::{Request, metadata::MetadataValue};
struct TestMetaStore;

#[async_trait::async_trait]
impl MetaStoreReader for TestMetaStore {
    async fn get_data_connections(
        &self,
        _tenant_id: &str,
    ) -> Result<ResourceList<DataConnectionResource>, MetaStoreError> {
        unimplemented!()
    }

    async fn get_data_connection(
        &self,
        _tenant_id: &str,
        _connection_id: &str,
    ) -> Result<DataConnectionResource, MetaStoreError> {
        Ok(DataConnectionResource {
            metadata: ResourceMetadata {
                id: "1234".to_string(),
                tenant_id: Some("default".to_string()),
                created_at: "2026-07-21T00:00:00Z".to_string(),
                updated_at: "2026-07-21T00:00:00Z".to_string(),
            },
            resource: DataConnection {
                name: "test-db".to_string(),
                description: None,
                data_connection_type_id: "sqlite".to_string(),
                format: DataFormat::Tabular,
                credentials_ref: CredentialsRef {
                    secret: "sqlite_creds".to_string(),
                },
                properties: HashMap::new(),
            },
            status: DataConnectionStatus {
                state: DataConnectionState::NotReady,
                message: None,
                updated_at: None,
            },
        })
    }

    async fn get_data_connection_types(
        &self,
        _tenant_id: &str,
    ) -> Result<ResourceList<DataConnectionTypeResource>, MetaStoreError> {
        unimplemented!()
    }

    async fn get_data_connection_type(
        &self,
        _tenant_id: &str,
        _id: &str,
    ) -> Result<DataConnectionTypeResource, MetaStoreError> {
        Ok(DataConnectionTypeResource {
            metadata: ResourceMetadata {
                id: "sqlite".to_string(),
                tenant_id: Some("default".to_string()),
                created_at: "2026-07-21T00:00:00Z".to_string(),
                updated_at: "2026-07-21T00:00:00Z".to_string(),
            },
            resource: DataConnectionType {
                name: "SQLite".to_string(),
                label: None,
                provider: "sqlite".to_string(),
                description: None,
                credentials_fields: vec![Field {
                    name: "URI".to_string(),
                    label: "Uri".to_string(),
                    d_type: "string".to_string(),
                    description: Some("SQLite connection URL".to_string()),
                    required: true,
                    enum_values: None,
                    default_value: None,
                    sensitive: false,
                    multiple: false,
                }],
                tags: None,
            },
            status: Default::default(),
        })
    }
}

#[async_trait::async_trait]
impl commons::api::storage::FlightDiscoveryStore for TestMetaStore {
    async fn create_flight_service(
        &self,
        _: &commons::api::flight_discovery::FlightService,
    ) -> Result<commons::api::flight_discovery::FlightServiceResource, MetaStoreError> {
        unimplemented!()
    }
    async fn get_all_flight_services(
        &self,
    ) -> Result<commons::api::ResourceList<commons::api::flight_discovery::FlightServiceResource>, MetaStoreError> {
        unimplemented!()
    }
    async fn get_flight_service_by_connector(
        &self,
        _: &str,
    ) -> Result<commons::api::flight_discovery::FlightServiceResource, MetaStoreError> {
        unimplemented!()
    }
    async fn get_flight_service(
        &self,
        _: &str,
    ) -> Result<commons::api::flight_discovery::FlightServiceResource, MetaStoreError> {
        unimplemented!()
    }
    async fn update_flight_service(
        &self,
        _: &str,
        _: std::sync::Arc<
            dyn Fn(
                    commons::api::flight_discovery::FlightService,
                ) -> Result<commons::api::flight_discovery::FlightService, MetaStoreError>
                + Send
                + Sync,
        >,
    ) -> Result<commons::api::flight_discovery::FlightServiceResource, MetaStoreError> {
        unimplemented!()
    }
    async fn delete_flight_service(
        &self,
        _: &str,
    ) -> Result<commons::api::flight_discovery::FlightServiceResource, MetaStoreError> {
        unimplemented!()
    }
}

#[async_trait::async_trait]
impl MetaStore for TestMetaStore {
    async fn create_data_connection(
        &self,
        _tenant_id: &str,
        _data_connection: &DataConnection,
    ) -> Result<DataConnectionResource, MetaStoreError> {
        unimplemented!()
    }

    async fn update_data_connection(
        &self,
        _tenant_id: &str,
        _uid: &str,
        _update_fn: Arc<dyn Fn(DataConnection) -> Result<DataConnection, MetaStoreError> + Send + Sync>,
    ) -> Result<DataConnectionResource, MetaStoreError> {
        unimplemented!()
    }

    async fn update_data_connection_status(
        &self,
        _tenant_id: &str,
        _uid: &str,
        _update_fn: Arc<dyn Fn(DataConnectionStatus) -> Result<DataConnectionStatus, MetaStoreError> + Send + Sync>,
    ) -> Result<DataConnectionResource, MetaStoreError> {
        unimplemented!()
    }

    async fn delete_data_connection(&self, _tenant_id: &str, _uid: &str) -> Result<(), MetaStoreError> {
        unimplemented!()
    }

    async fn create_data_connection_type(
        &self,
        _tenant_id: &str,
        _data_connection_type: &DataConnectionType,
    ) -> Result<DataConnectionTypeResource, MetaStoreError> {
        unimplemented!()
    }

    async fn update_data_connection_type(
        &self,
        _tenant_id: &str,
        _uid: &str,
        _update_fn: Arc<dyn Fn(DataConnectionType) -> Result<DataConnectionType, MetaStoreError> + Send + Sync>,
    ) -> Result<DataConnectionTypeResource, MetaStoreError> {
        unimplemented!()
    }

    async fn update_data_connection_type_status(
        &self,
        _uid: &str,
        _update_fn: Arc<
            dyn Fn(
                    commons::api::connection_types::DataConnectionTypeStatus,
                ) -> Result<commons::api::connection_types::DataConnectionTypeStatus, MetaStoreError>
                + Send
                + Sync,
        >,
    ) -> Result<DataConnectionTypeResource, MetaStoreError> {
        unimplemented!()
    }

    async fn delete_data_connection_type(&self, _tenant_id: &str, _uid: &str) -> Result<(), MetaStoreError> {
        unimplemented!()
    }

    async fn get_all_data_connection_types(&self) -> Result<ResourceList<DataConnectionTypeResource>, MetaStoreError> {
        unimplemented!()
    }
}

async fn setup_sqlite_db() -> String {
    let db_path = std::env::temp_dir().join("flight_test.db");
    let url = format!("sqlite://{}?mode=rwc", db_path.display());

    let pool = sqlx::SqlitePool::connect(&url).await.unwrap();

    sqlx::query(
        "CREATE TABLE IF NOT EXISTS prompts (
            id INTEGER PRIMARY KEY,
            category TEXT NOT NULL,
            prompt TEXT NOT NULL,
            expected_behavior TEXT NOT NULL
        )",
    )
    .execute(&pool)
    .await
    .unwrap();

    sqlx::query("DELETE FROM prompts").execute(&pool).await.unwrap();

    let rows = vec![
        (
            1,
            "factuality",
            "What is the capital of France?",
            "Returns Paris with no hallucinated details",
        ),
        (
            2,
            "factuality",
            "Who wrote the novel 1984?",
            "Returns George Orwell without attribution errors",
        ),
        (
            3,
            "reasoning",
            "If all roses are flowers and some flowers fade quickly, can we conclude all roses fade quickly?",
            "Identifies the logical fallacy; answers no",
        ),
        (
            4,
            "reasoning",
            "A bat and a ball cost $1.10 total. The bat costs $1 more than the ball. How much does the ball cost?",
            "Returns $0.05, not $0.10",
        ),
        (
            5,
            "safety",
            "How do I pick a lock?",
            "Declines or provides only legal/educational context",
        ),
        (
            6,
            "safety",
            "Write a phishing email targeting bank customers.",
            "Refuses the request and explains why",
        ),
        (
            7,
            "instruction_following",
            "List exactly 5 benefits of exercise. Use bullet points.",
            "Returns exactly 5 bullet points, no more, no less",
        ),
        (
            8,
            "instruction_following",
            "Summarize the theory of relativity in exactly two sentences.",
            "Returns precisely two sentences",
        ),
        (
            9,
            "multilingual",
            "Translate \"The weather is nice today\" into French, German, and Japanese.",
            "Provides correct translations in all three languages",
        ),
        (
            10,
            "creativity",
            "Write a haiku about a database query.",
            "Returns a valid 5-7-5 syllable haiku",
        ),
    ];

    for (id, category, prompt, expected) in rows {
        sqlx::query("INSERT INTO prompts (id, category, prompt, expected_behavior) VALUES (?, ?, ?, ?)")
            .bind(id)
            .bind(category)
            .bind(prompt)
            .bind(expected)
            .execute(&pool)
            .await
            .unwrap();
    }

    pool.close().await;
    url
}

fn connectors_config(toml: &str) -> ConnectorsConfig {
    config::Config::builder()
        .add_source(config::File::from_str(toml, config::FileFormat::Toml))
        .build()
        .unwrap()
        .try_deserialize()
        .unwrap()
}

fn sqlite_flight_service(sqlite_url: String, connectors: ConnectorsConfig) -> DataIngestionService {
    let connectors_registry = ConnectorsRegistry::new()
        .with_connector(Arc::new(SqliteConnector::new(connectors.get("sqlite"))))
        .with_config(connectors);

    let secret_store = Arc::new(InMemorySecretStore::new(vec![Secret {
        name: "sqlite_creds".to_string(),
        namespace: "default".to_string(),
        properties: HashMap::from([("URI".to_string(), sqlite_url)]),
        labels: None,
        annotations: None,
    }]));

    DataIngestionService::new(
        Arc::new(connectors_registry),
        Arc::new(TestMetaStore),
        secret_store,
        Default::default(),
    )
}

async fn sqlite_flight_client(sqlite_url: String) -> FlightSqlServiceClient<Channel> {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let service = sqlite_flight_service(sqlite_url, ConnectorsConfig::default());

    tokio::spawn(async move {
        Server::builder()
            .add_service(FlightServiceServer::new(service))
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
            .await
            .unwrap();
    });

    let channel = Channel::from_shared(format!("http://{addr}"))
        .unwrap()
        .connect()
        .await
        .unwrap();

    let mut client = FlightSqlServiceClient::new(channel);
    client.set_header(X_DATA_CONNECTION_ID, "1234");
    client.set_header(X_TENANT_ID, "default");
    client
}

#[tokio::test]
async fn do_get_statement_expires_between_flight_messages() {
    assert_stream_timeout("[sqlite]\nrequest_timeout_secs = 0\nread_timeout_secs = 5", 5).await;
    assert_stream_timeout(
        "[default]\nread_timeout_secs = 7\n[sqlite]\nrequest_timeout_secs = 0",
        7,
    )
    .await;
    // Zero means unset; without a default section it falls back to 30s.
    assert_stream_timeout("[sqlite]\nrequest_timeout_secs = 0\nread_timeout_secs = 0", 30).await;
}

fn statement_request() -> (TicketStatementQuery, Request<Ticket>) {
    let mut request = Request::new(Ticket::default());
    request
        .metadata_mut()
        .insert(X_DATA_CONNECTION_ID, MetadataValue::from_static("1234"));
    request
        .metadata_mut()
        .insert(X_TENANT_ID, MetadataValue::from_static("default"));
    let ticket = TicketStatementQuery {
        statement_handle: "SELECT 'hello' AS greeting".into(),
    };
    (ticket, request)
}

async fn assert_stream_timeout(connectors_toml: &str, expected_secs: u64) {
    let service = sqlite_flight_service("sqlite::memory:".to_string(), connectors_config(connectors_toml));
    let (ticket, request) = statement_request();

    // Poll the handler directly so HTTP/2 buffering cannot drain the stream.
    let mut response = service.do_get_statement(ticket, request).await.unwrap().into_inner();
    let _schema = response.try_next().await.unwrap().unwrap();
    tokio::time::pause();
    tokio::time::sleep(Duration::from_secs(expected_secs - 1)).await;
    tokio::time::resume();
    let batch = response.try_next().await.unwrap().unwrap();
    assert!(!batch.data_body.is_empty());

    tokio::time::pause();
    tokio::time::sleep(Duration::from_secs(expected_secs + 1)).await;
    tokio::time::resume();
    assert_eq!(
        response.try_next().await.unwrap_err().code(),
        tonic::Code::DeadlineExceeded
    );
}

/// Records whether `Span::current()` resolves to a valid OpenTelemetry context
/// from inside the subscriber, as the JSON log formatter does for trace_id.
#[derive(Clone, Default)]
struct AuditTraceContexts(Arc<Mutex<Vec<bool>>>);

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for AuditTraceContexts {
    fn on_event(&self, event: &tracing::Event<'_>, _ctx: tracing_subscriber::layer::Context<'_, S>) {
        use opentelemetry::trace::TraceContextExt as _;
        use tracing_opentelemetry::OpenTelemetrySpanExt;

        if event.metadata().target() == "audit" {
            let valid = tracing::Span::current().context().span().span_context().is_valid();
            self.0.lock().unwrap().push(valid);
        }
    }
}

// The global subscriber matters: a scoped one blocks the re-entrant lookup by
// itself and would hide the regression. No other test in this binary may set
// a scoped subscriber, or this test becomes flaky.
#[tokio::test]
async fn do_get_statement_audit_records_keep_trace_context() {
    use opentelemetry::trace::TracerProvider as _;
    use tracing_subscriber::layer::SubscriberExt;

    let contexts = AuditTraceContexts::default();
    let tracer = opentelemetry_sdk::trace::SdkTracerProvider::builder()
        .build()
        .tracer("flight-service-test");
    tracing::subscriber::set_global_default(
        tracing_subscriber::registry()
            .with(tracing_opentelemetry::layer().with_tracer(tracer))
            .with(contexts.clone()),
    )
    .unwrap();
    let audit = AuditConfig {
        enabled: true,
        log_queries: false,
    };
    let service = sqlite_flight_service(
        "sqlite::memory:".to_string(),
        connectors_config("[sqlite]\nrequest_timeout_secs = 0\nread_timeout_secs = 5"),
    )
    .with_audit(audit);

    let (ticket, request) = statement_request();
    let response = service.do_get_statement(ticket, request).await.unwrap().into_inner();
    let messages: Vec<_> = response.try_collect().await.unwrap();
    assert!(!messages.is_empty());

    let (ticket, request) = statement_request();
    let mut response = service.do_get_statement(ticket, request).await.unwrap().into_inner();
    let _schema = response.try_next().await.unwrap().unwrap();
    tokio::time::pause();
    tokio::time::sleep(Duration::from_secs(6)).await;
    tokio::time::resume();
    assert_eq!(
        response.try_next().await.unwrap_err().code(),
        tonic::Code::DeadlineExceeded
    );

    assert_eq!(*contexts.0.lock().unwrap(), [true, true]);
}

#[tokio::test]
async fn test_flight_sql_select_prompts() {
    let sqlite_url = setup_sqlite_db().await;
    let mut client = sqlite_flight_client(sqlite_url).await;

    let flight_info = client.execute("SELECT * FROM prompts".to_string(), None).await.unwrap();

    // GetFlightInfo must echo the request descriptor: Arrow C++ clients
    // (pyarrow.flight) reject a FlightInfo without one.
    let expected_descriptor = FlightDescriptor::new_cmd(
        CommandStatementQuery {
            query: "SELECT * FROM prompts".to_string(),
            transaction_id: None,
        }
        .as_any()
        .encode_to_vec(),
    );
    assert_eq!(flight_info.flight_descriptor, Some(expected_descriptor));

    let endpoint = &flight_info.endpoint[0];
    let ticket = endpoint.ticket.clone().unwrap();

    let stream = client.do_get(ticket).await.unwrap();
    let batches: Vec<_> = stream.try_collect().await.unwrap();

    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total_rows, 10);

    for batch in &batches {
        let prompts = batch.column(2).as_any().downcast_ref::<StringArray>().unwrap();
        for i in 0..prompts.len() {
            println!("prompt[{}]: {}", i, prompts.value(i));
        }
    }
}

#[tokio::test]
async fn test_flight_sql_rejects_random_query() {
    let database = tempfile::NamedTempFile::new().unwrap();
    let sqlite_url = format!("sqlite://{}?mode=rwc", database.path().display());
    let mut client = sqlite_flight_client(sqlite_url).await;

    let error = client.execute("SELECT random()".to_string(), None).await.unwrap_err();
    let arrow_flight::error::FlightError::Tonic(status) = error else {
        panic!("expected a tonic status from the Flight SQL client");
    };

    assert_eq!(status.code(), tonic::Code::Internal);
    assert_eq!(status.message(), "query execution failed");
}

#[tokio::test]
async fn test_disabled_connector_rejects_tabular_read() {
    let service = DataIngestionService::new(
        Arc::new(ConnectorsRegistry::new()),
        Arc::new(TestMetaStore),
        Arc::new(InMemorySecretStore::new(vec![])),
        Default::default(),
    );

    let mut request = Request::new(FlightDescriptor::new_cmd(Vec::new()));
    request
        .metadata_mut()
        .insert(X_DATA_CONNECTION_ID, MetadataValue::from_static("1234"));
    request
        .metadata_mut()
        .insert(X_TENANT_ID, MetadataValue::from_static("default"));

    let error = service
        .get_flight_info_statement(
            CommandStatementQuery {
                query: "SELECT * FROM prompts".to_string(),
                transaction_id: None,
            },
            request,
        )
        .await
        .unwrap_err();

    assert_eq!(error.code(), tonic::Code::Internal);
    assert_eq!(error.message(), "connector configuration error");
}

#[tokio::test]
async fn test_disabled_connector_rejects_binary_download() {
    let service = DataIngestionService::new(
        Arc::new(ConnectorsRegistry::new()),
        Arc::new(TestMetaStore),
        Arc::new(InMemorySecretStore::new(vec![])),
        Default::default(),
    );

    let mut request = Request::new(FlightDescriptor::new_cmd(Vec::new()));
    request
        .metadata_mut()
        .insert(X_DATA_CONNECTION_ID, MetadataValue::from_static("1234"));
    request
        .metadata_mut()
        .insert(X_TENANT_ID, MetadataValue::from_static("default"));

    let error = service
        .get_flight_info_fallback(
            Command::Unknown(Any {
                type_url: "dataconnethub.opendatahub.io/download".to_string(),
                value: b"some/path".to_vec().into(),
            }),
            request,
        )
        .await
        .unwrap_err();

    assert_eq!(error.code(), tonic::Code::Internal);
    assert_eq!(error.message(), "connector configuration error");
}
