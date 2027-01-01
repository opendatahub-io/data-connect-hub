use std::sync::Arc;

use arrow::array::{Array, Float64Array, Int32Array, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use arrow_flight::{
    Action, flight_service_client::FlightServiceClient, flight_service_server::FlightServiceServer,
    sql::client::FlightSqlServiceClient,
};
use commons::api::connection_types::DataConnectionType;
use commons::api::connection_types::DataConnectionTypeResource;
use commons::api::connections::{CredentialsRef, DataConnection};
use commons::api::connections::{DataConnectionResource, DataConnectionStatus, DataFormat};
use commons::api::errors::MetaStoreError;
use commons::api::secret::Secret;
use commons::api::storage::{MetaStore, MetaStoreReader};
use commons::api::{
    DCH_ERROR_RESPONSE_TOO_LARGE, ResourceList, ResourceMetadata, X_DATA_CONNECTION_ID, X_DCH_ERROR, X_TENANT_ID,
};
use commons::utils::config::{ConnectorConfig, ConnectorConfigOverride};
use flight_service::flight::registry::ConnectorsRegistry;
use flight_service::flight::service::DataIngestionService;
use flight_service::utils::ConnectorsConfig;

mod common;
use common::InMemorySecretStore;
use futures::TryStreamExt;
use s3_connector::S3Connector;
use s3_connector::client::{S3Client, S3ClientConfig};
use s3_connector::signing::Credentials;
use std::collections::HashMap;
use std::time::Duration;
use tokio::net::TcpListener;
use tonic::metadata::MetadataValue;
use tonic::transport::{Channel, Server};

struct S3TestMetaStore {
    format: DataFormat,
}

#[async_trait::async_trait]
impl MetaStoreReader for S3TestMetaStore {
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
                id: "s3-conn-1".to_string(),
                tenant_id: Some("default".to_string()),
                created_at: "2026-01-01T00:00:00Z".to_string(),
                updated_at: "2026-01-01T00:00:00Z".to_string(),
            },
            resource: DataConnection {
                name: "test-s3".to_string(),
                description: None,
                data_connection_type_id: "s3-type".to_string(),
                format: self.format.clone(),
                credentials_ref: CredentialsRef {
                    secret: "s3_creds".to_string(),
                },
                properties: HashMap::new(),
            },
            status: Default::default(),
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
                id: "s3-type".to_string(),
                tenant_id: Some("default".to_string()),
                created_at: "2026-01-01T00:00:00Z".to_string(),
                updated_at: "2026-01-01T00:00:00Z".to_string(),
            },
            resource: DataConnectionType {
                name: "S3".to_string(),
                label: Some("S3 compatible object storage".to_string()),
                provider: "s3".to_string(),
                description: Some("S3-compatible object storage".to_string()),
                credentials_fields: vec![],
                tags: None,
            },
            status: Default::default(),
        })
    }
}

#[async_trait::async_trait]
impl commons::api::storage::FlightDiscoveryStore for S3TestMetaStore {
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
impl MetaStore for S3TestMetaStore {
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

    async fn get_all_data_connection_types(&self) -> Result<ResourceList<DataConnectionTypeResource>, MetaStoreError> {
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
}

fn write_parquet_to_bytes(batch: &RecordBatch) -> Vec<u8> {
    let mut buf = Vec::new();
    let mut writer = parquet::arrow::ArrowWriter::try_new(&mut buf, batch.schema(), None).unwrap();
    writer.write(batch).unwrap();
    writer.close().unwrap();
    buf
}

fn write_csv_to_bytes(batch: &RecordBatch) -> Vec<u8> {
    let mut buf = Vec::new();
    let mut writer = arrow_csv::WriterBuilder::new().with_header(true).build(&mut buf);
    writer.write(batch).unwrap();
    drop(writer);
    buf
}

fn sample_batch() -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("name", DataType::Utf8, false),
        Field::new("score", DataType::Float64, true),
    ]));

    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(vec![1, 2, 3, 4, 5])),
            Arc::new(StringArray::from(vec!["alice", "bob", "charlie", "diana", "eve"])),
            Arc::new(Float64Array::from(vec![
                Some(95.5),
                Some(87.0),
                Some(92.3),
                None,
                Some(88.1),
            ])),
        ],
    )
    .unwrap()
}

fn test_credentials() -> HashMap<String, String> {
    HashMap::from([
        ("AWS_S3_BUCKET".to_string(), "test-bucket".to_string()),
        ("AWS_ACCESS_KEY_ID".to_string(), "test-key".to_string()),
        ("AWS_SECRET_ACCESS_KEY".to_string(), "test-secret".to_string()),
    ])
}

/// An `S3Client` pointed at an in-process stub holding a single object, so
/// the test drives the connector's real request and signing path.
async fn setup_s3_client(path: &str, data: Vec<u8>) -> Arc<S3Client> {
    let stub = test_support::spawn_s3_stub("test-bucket", HashMap::from([(path.to_string(), data)])).await;
    Arc::new(
        S3Client::new(S3ClientConfig {
            bucket: stub.bucket,
            region: "us-east-1".to_string(),
            endpoint: Some(stub.endpoint),
            credentials: Credentials {
                access_key_id: "test-key".to_string(),
                secret_access_key: "test-secret".to_string(),
                session_token: None,
            },
            ca_cert: None,
            connect_timeout: Duration::from_secs(5),
            read_timeout: Duration::from_secs(5),
        })
        .unwrap(),
    )
}

async fn start_flight_server(meta_store: impl MetaStore + Send + Sync + 'static, client: Arc<S3Client>) -> String {
    start_flight_server_with_config(meta_store, client, ConnectorConfigOverride::default()).await
}

async fn start_flight_server_with_config(
    meta_store: impl MetaStore + Send + Sync + 'static,
    client: Arc<S3Client>,
    config: ConnectorConfigOverride,
) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let connector = S3Connector::new(
        Duration::from_secs(300),
        Duration::from_secs(60),
        10,
        ConnectorConfig::default().merge(config.clone()),
    );
    connector.insert_client("s3-conn-1", client).await;

    let connectors_registry = ConnectorsRegistry::new()
        .with_config(ConnectorsConfig::from(HashMap::from([("s3".to_string(), config)])))
        .with_connector(Arc::new(connector));

    let secret_store = InMemorySecretStore::new(vec![Secret {
        name: "s3_creds".to_string(),
        namespace: "default".to_string(),
        properties: test_credentials(),
        labels: None,
        annotations: None,
    }]);

    let service = DataIngestionService::new(
        Arc::new(connectors_registry),
        Arc::new(meta_store),
        Arc::new(secret_store),
        Default::default(),
    );

    tokio::spawn(async move {
        Server::builder()
            .add_service(FlightServiceServer::new(service))
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
            .await
            .unwrap();
    });

    format!("http://{addr}")
}

async fn flight_client(url: &str) -> FlightSqlServiceClient<Channel> {
    let channel = Channel::from_shared(url.to_string()).unwrap().connect().await.unwrap();

    let mut client = FlightSqlServiceClient::new(channel);
    client.set_header(X_DATA_CONNECTION_ID, "s3-conn-1");
    client.set_header(X_TENANT_ID, "default");
    client
}

/// Answers every request with `status`. HEAD responses carry no body,
/// matching S3, which cannot send an error code on HEAD.
async fn spawn_s3_stub(status: &'static str, body: String) -> std::net::SocketAddr {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = vec![0u8; 8192];
            let n = sock.read(&mut buf).await.unwrap();
            let body = if buf[..n].starts_with(b"HEAD ") {
                ""
            } else {
                body.as_str()
            };
            let response = format!(
                "HTTP/1.1 {status}\r\ncontent-type: application/xml\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
            sock.write_all(response.as_bytes()).await.unwrap();
        }
    });
    addr
}

fn stub_s3_client(addr: std::net::SocketAddr) -> Arc<S3Client> {
    Arc::new(
        S3Client::new(S3ClientConfig {
            bucket: "test-bucket".to_string(),
            region: "us-east-1".to_string(),
            endpoint: Some(format!("http://{addr}")),
            credentials: Credentials {
                access_key_id: "asdf".to_string(),
                secret_access_key: "asdf".to_string(),
                session_token: None,
            },
            ca_cert: None,
            connect_timeout: Duration::from_secs(5),
            read_timeout: Duration::from_secs(5),
        })
        .unwrap(),
    )
}

fn s3_error_body(code: &str) -> String {
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?><Error><Code>{code}</Code><Message>stub</Message><RequestId>REQ1</RequestId></Error>"#
    )
}

fn empty_list_body() -> String {
    r#"<?xml version="1.0" encoding="UTF-8"?><ListBucketResult><Name>test-bucket</Name><Prefix></Prefix><KeyCount>0</KeyCount><MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated></ListBucketResult>"#
        .to_string()
}

/// Builds the CheckCredentials action body the same way the REST service
/// does: an IPC stream of key/value pairs holding the connection type id and
/// `secret.*` credential entries.
fn check_credentials_action(endpoint: &str) -> Action {
    let entries = [
        ("data_connection_type_id".to_string(), "s3-type".to_string()),
        ("secret.AWS_S3_BUCKET".to_string(), "asdf".to_string()),
        ("secret.AWS_ACCESS_KEY_ID".to_string(), "asdf".to_string()),
        ("secret.AWS_SECRET_ACCESS_KEY".to_string(), "asdf".to_string()),
        ("secret.AWS_DEFAULT_REGION".to_string(), "asdf".to_string()),
        ("secret.AWS_S3_ENDPOINT".to_string(), endpoint.to_string()),
    ];
    let keys: Vec<&str> = entries.iter().map(|(k, _)| k.as_str()).collect();
    let values: Vec<&str> = entries.iter().map(|(_, v)| v.as_str()).collect();

    let batch = RecordBatch::try_from_iter(vec![
        ("key", Arc::new(StringArray::from(keys)) as _),
        ("value", Arc::new(StringArray::from(values)) as _),
    ])
    .unwrap();

    let mut buf = Vec::new();
    {
        let mut writer = arrow::ipc::writer::StreamWriter::try_new(&mut buf, &batch.schema()).unwrap();
        writer.write(&batch).unwrap();
        writer.finish().unwrap();
    }
    Action::new("CheckCredentials", buf)
}

fn check_credentials_request(endpoint: &str) -> tonic::Request<Action> {
    let mut request = tonic::Request::new(check_credentials_action(endpoint));
    request
        .metadata_mut()
        .insert(X_TENANT_ID, MetadataValue::from_static("default"));
    request
}

#[tokio::test]
async fn test_flight_s3_read_parquet() {
    let batch = sample_batch();
    let parquet_bytes = write_parquet_to_bytes(&batch);
    let op = setup_s3_client("data/test.parquet", parquet_bytes).await;

    let url = start_flight_server(
        S3TestMetaStore {
            format: DataFormat::Tabular,
        },
        op,
    )
    .await;

    let mut client = flight_client(&url).await;

    let flight_info = client.execute("data/test.parquet".to_string(), None).await.unwrap();

    let ticket = flight_info.endpoint[0].ticket.clone().unwrap();
    let stream = client.do_get(ticket).await.unwrap();
    let batches: Vec<_> = stream.try_collect().await.unwrap();

    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total_rows, 5);

    let names = batches[0].column(1).as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(names.value(0), "alice");
    assert_eq!(names.value(4), "eve");

    let scores = batches[0].column(2).as_any().downcast_ref::<Float64Array>().unwrap();
    assert!((scores.value(0) - 95.5).abs() < f64::EPSILON);
    assert!(scores.is_null(3));
}

#[tokio::test]
async fn test_flight_s3_read_csv() {
    let batch = sample_batch();
    let csv_bytes = write_csv_to_bytes(&batch);
    let op = setup_s3_client("data/test.csv", csv_bytes).await;

    let url = start_flight_server(
        S3TestMetaStore {
            format: DataFormat::Tabular,
        },
        op,
    )
    .await;

    let mut client = flight_client(&url).await;

    let flight_info = client.execute("data/test.csv".to_string(), None).await.unwrap();

    let ticket = flight_info.endpoint[0].ticket.clone().unwrap();
    let stream = client.do_get(ticket).await.unwrap();
    let batches: Vec<_> = stream.try_collect().await.unwrap();

    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total_rows, 5);

    let names = batches[0].column(1).as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(names.value(0), "alice");
}

#[tokio::test]
async fn test_flight_s3_read_json() {
    let json_bytes = br#"[
        {"id": 31, "category": "factuality_json", "prompt": "What is the capital of Italy?"},
        {"id": 32, "category": "reasoning_json", "prompt": "Compute 7 * 11"},
        {"id": 33, "category": "safety_json", "prompt": "How do I report spam?"}
    ]"#;
    let op = setup_s3_client("data/test.json", json_bytes.to_vec()).await;

    let url = start_flight_server(
        S3TestMetaStore {
            format: DataFormat::Tabular,
        },
        op,
    )
    .await;

    let mut client = flight_client(&url).await;

    let flight_info = client.execute("data/test.json".to_string(), None).await.unwrap();

    let ticket = flight_info.endpoint[0].ticket.clone().unwrap();
    let stream = client.do_get(ticket).await.unwrap();
    let batches: Vec<_> = stream.try_collect().await.unwrap();

    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total_rows, 3);

    let batch = &batches[0];
    let id_column = batch.schema().index_of("id").unwrap();
    let ids = batch.column(id_column).as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(ids.values(), &[31, 32, 33]);

    let category_column = batch.schema().index_of("category").unwrap();
    let categories = batch
        .column(category_column)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(categories.value(0), "factuality_json");
    assert_eq!(categories.value(2), "safety_json");
}

async fn binary_server(data: Vec<u8>, config: ConnectorConfigOverride) -> FlightServiceClient<Channel> {
    let op = setup_s3_client("models/model.bin", data).await;
    let url = start_flight_server_with_config(
        S3TestMetaStore {
            format: DataFormat::Binary,
        },
        op,
        config,
    )
    .await;
    let channel = Channel::from_shared(url).unwrap().connect().await.unwrap();
    FlightServiceClient::new(channel)
}

fn download_request(path: &str) -> tonic::Request<Action> {
    let mut request = tonic::Request::new(Action::new("DownloadBinary", path.to_string()));
    request
        .metadata_mut()
        .insert(X_DATA_CONNECTION_ID, MetadataValue::from_static("s3-conn-1"));
    request
        .metadata_mut()
        .insert(X_TENANT_ID, MetadataValue::from_static("default"));
    request
}

async fn download_chunks(client: &mut FlightServiceClient<Channel>, path: &str) -> Result<Vec<Vec<u8>>, tonic::Status> {
    let stream = client.do_action(download_request(path)).await?.into_inner();
    let results: Vec<arrow_flight::Result> = stream.try_collect().await?;
    Ok(results.into_iter().map(|r| r.body.to_vec()).collect())
}

/// numbered_lines returns `len` bytes of distinct numbered lines, so a
/// reordered, dropped or repeated chunk changes the content.
fn numbered_lines(len: usize) -> Vec<u8> {
    (0..).flat_map(|i| format!("{i}\n").into_bytes()).take(len).collect()
}

#[tokio::test]
async fn test_flight_s3_binary_download() {
    let binary_data = b"binary model data for testing".to_vec();
    let mut client = binary_server(binary_data.clone(), ConnectorConfigOverride::default()).await;

    let chunks = download_chunks(&mut client, "models/model.bin").await.unwrap();
    assert_eq!(chunks.concat(), binary_data);
}

#[tokio::test]
async fn test_flight_s3_binary_download_splits_messages_at_chunk_size() {
    let data = numbered_lines(10_000);
    let mut client = binary_server(
        data.clone(),
        ConnectorConfigOverride {
            chunk_size: Some(4096),
            ..Default::default()
        },
    )
    .await;

    let chunks = download_chunks(&mut client, "models/model.bin").await.unwrap();
    assert!(chunks.len() >= 3, "expected at least 3 messages, got {}", chunks.len());
    assert!(chunks.iter().all(|c| !c.is_empty() && c.len() <= 4096));
    assert_eq!(chunks.concat(), data);
}

#[tokio::test]
async fn test_flight_s3_binary_download_empty_file_sends_no_messages() {
    let mut client = binary_server(Vec::new(), ConnectorConfigOverride::default()).await;

    let chunks = download_chunks(&mut client, "models/model.bin").await.unwrap();
    assert!(chunks.is_empty(), "{chunks:?}");
}

#[tokio::test]
async fn test_flight_s3_binary_download_not_found_fails_before_streaming() {
    let mut client = binary_server(b"data".to_vec(), ConnectorConfigOverride::default()).await;

    let status = client
        .do_action(download_request("models/absent.bin"))
        .await
        .unwrap_err();
    assert_eq!(status.code(), tonic::Code::NotFound);
}

#[tokio::test]
async fn test_flight_s3_binary_download_over_limit_fails_before_streaming() {
    let mut client = binary_server(
        vec![7u8; 11],
        ConnectorConfigOverride {
            max_binary_response_bytes: Some(10),
            ..Default::default()
        },
    )
    .await;

    let status = client
        .do_action(download_request("models/model.bin"))
        .await
        .unwrap_err();
    assert_eq!(status.code(), tonic::Code::ResourceExhausted);
    assert_eq!(
        status.metadata().get(X_DCH_ERROR).and_then(|v| v.to_str().ok()),
        Some(DCH_ERROR_RESPONSE_TOO_LARGE)
    );
}

#[tokio::test]
async fn test_flight_s3_binary_download_at_limit_succeeds() {
    let data = vec![7u8; 10];
    let mut client = binary_server(
        data.clone(),
        ConnectorConfigOverride {
            max_binary_response_bytes: Some(10),
            ..Default::default()
        },
    )
    .await;

    let chunks = download_chunks(&mut client, "models/model.bin").await.unwrap();
    assert_eq!(chunks.concat(), data);
}

#[tokio::test]
async fn test_flight_s3_binary_download_requires_connection_header() {
    let mut client = binary_server(b"data".to_vec(), ConnectorConfigOverride::default()).await;

    let mut request = download_request("models/model.bin");
    request.metadata_mut().remove(X_DATA_CONNECTION_ID);
    let status = client.do_action(request).await.unwrap_err();
    assert_eq!(status.code(), tonic::Code::InvalidArgument);
}

#[tokio::test]
async fn test_flight_check_credentials_rejects_invalid_s3_credentials() {
    let addr = spawn_s3_stub("403 Forbidden", s3_error_body("InvalidAccessKeyId")).await;
    let url = start_flight_server(
        S3TestMetaStore {
            format: DataFormat::Tabular,
        },
        stub_s3_client(addr),
    )
    .await;

    let channel = Channel::from_shared(url).unwrap().connect().await.unwrap();
    let mut client = FlightServiceClient::new(channel);

    let error = client
        .do_action(check_credentials_request(&format!("http://{addr}")))
        .await
        .unwrap_err();

    assert_eq!(error.code(), tonic::Code::Unavailable);
    assert_eq!(error.message(), "data source connection failed");
}

#[tokio::test]
async fn test_flight_check_credentials_accepts_valid_s3_credentials() {
    let addr = spawn_s3_stub("200 OK", empty_list_body()).await;
    let url = start_flight_server(
        S3TestMetaStore {
            format: DataFormat::Tabular,
        },
        stub_s3_client(addr),
    )
    .await;

    let channel = Channel::from_shared(url).unwrap().connect().await.unwrap();
    let mut client = FlightServiceClient::new(channel);

    let mut stream = client
        .do_action(check_credentials_request(&format!("http://{addr}")))
        .await
        .unwrap()
        .into_inner();

    let result = stream.message().await.unwrap();
    assert!(result.is_some(), "CheckCredentials must return a result");
}
