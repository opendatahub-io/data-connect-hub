use crate::flight::QueryContext;
use crate::flight::audit::{AuditContext, PendingAudit, action_operation, bounded_query, grpc_status_label};
use crate::flight::errors::map_connector_error;
use crate::flight::metrics;
use crate::flight::service::DataIngestionService;
use crate::flight::trace::{StreamAudit, TracedStream};
use arrow::array::{Array, StringArray};
use arrow::record_batch::RecordBatch;
use arrow_flight::{Action, ActionType, flight_service_server::FlightService};
use bytes::Bytes;
use commons::api::ResourceMetadata;
use commons::api::connections::CredentialsRef;
use commons::api::connections::DataConnection;
use commons::api::connections::DataConnectionResource;
use commons::api::connections::DataConnectionStatus;
use commons::api::connections::DataFormat;
use commons::api::connector::{BinaryQuery, BinaryStream, CredentialsResolver, MAX_BINARY_MESSAGE_BYTES};
use commons::api::errors::ConnectorError;
use futures::{Stream, StreamExt, TryStreamExt};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;
use tonic::{Request, Response, Status};
use uuid::Uuid;

const ACTION_GET_SUPPORTED_CONNECTORS: &str = "GetSupportedConnectors";
const ACTION_CHECK_DATA_CONNECTION: &str = "CheckDataConnection";
const ACTION_CHECK_CREDENTIALS: &str = "CheckCredentials";
const ACTION_DOWNLOAD_BINARY: &str = "DownloadBinary";
const METHOD_DO_ACTION: &str = "arrow.flight.protocol.FlightService/DoAction";
const OPERATION_BINARY: &str = "binary";

struct InlineCredsResolver {
    secret: HashMap<String, String>,
}

impl InlineCredsResolver {
    pub fn new(secret: HashMap<String, String>) -> Self {
        Self { secret }
    }
}

#[async_trait::async_trait]
impl CredentialsResolver for InlineCredsResolver {
    async fn resolve(&self, _connection: &DataConnectionResource) -> Result<HashMap<String, String>, ConnectorError> {
        Ok(self.secret.clone())
    }
}

impl DataIngestionService {
    pub fn custom_actions() -> Vec<Result<ActionType, Status>> {
        vec![
            Ok(ActionType {
                r#type: ACTION_GET_SUPPORTED_CONNECTORS.into(),
                description: "Returns the list of supported data connectors".into(),
            }),
            Ok(ActionType {
                r#type: ACTION_CHECK_DATA_CONNECTION.into(),
                description: "Checks the connection to the data source".into(),
            }),
            Ok(ActionType {
                r#type: ACTION_CHECK_CREDENTIALS.into(),
                description: "Checks the credentials without having to create a data connection".into(),
            }),
            Ok(ActionType {
                r#type: ACTION_DOWNLOAD_BINARY.into(),
                description: "Streams the raw bytes of a file; the action body is the UTF-8 file path".into(),
            }),
        ]
    }

    pub async fn dispatch_action(
        &self,
        request: Request<Action>,
    ) -> Result<Response<<Self as FlightService>::DoActionStream>, Status> {
        let action = request.get_ref().r#type.clone();
        if action == ACTION_DOWNLOAD_BINARY {
            return self.dispatch_download_binary(request).await;
        }
        let started = Instant::now();
        let context = AuditContext::from_request(&request);
        let (resource, audit_action) = action_operation(&action);
        let mut audit = PendingAudit::new(self.audit, context.clone(), resource, audit_action, started);
        let result = match action.as_str() {
            ACTION_CHECK_DATA_CONNECTION => self.action_check_connection(&request).await,
            ACTION_GET_SUPPORTED_CONNECTORS => self.action_get_supported_connectors().await,
            ACTION_CHECK_CREDENTIALS => self.action_check_credentials(&request).await,
            _ => Err(Status::invalid_argument(format!("Unknown action: {action}"))),
        };
        match result {
            Ok(response) => {
                audit.transfer_to_stream();
                Ok(Response::new(Box::pin(TracedStream::new_audited_operation(
                    "action",
                    response.into_inner(),
                    StreamAudit::new(self.audit, context, resource, audit_action, started),
                ))
                    as <Self as FlightService>::DoActionStream))
            },
            Err(status) => {
                audit.complete(Some(&status));
                Err(status)
            },
        }
    }

    async fn dispatch_download_binary(
        &self,
        request: Request<Action>,
    ) -> Result<Response<<Self as FlightService>::DoActionStream>, Status> {
        let _guard = metrics::InFlightGuard::new(METHOD_DO_ACTION, OPERATION_BINARY);
        let started = Instant::now();
        let mut context = AuditContext::from_request(&request);
        context.query = std::str::from_utf8(&request.get_ref().body)
            .ok()
            .map(|path| bounded_query(path.to_string()));
        let (resource, audit_action) = action_operation(ACTION_DOWNLOAD_BINARY);
        let mut audit = PendingAudit::new(self.audit, context.clone(), resource, audit_action, started);
        let result = self
            .action_download_binary(
                &request,
                StreamAudit::new(self.audit, context, resource, audit_action, started),
            )
            .await;
        let status = match &result {
            Ok(_) => "OK",
            Err(e) => grpc_status_label(e.code()),
        };
        metrics::observe_rpc(METHOD_DO_ACTION, OPERATION_BINARY, status, started.elapsed());
        match &result {
            Ok(_) => audit.transfer_to_stream(),
            Err(status) => audit.complete(Some(status)),
        }
        result
    }

    #[tracing::instrument(skip_all)]
    async fn action_download_binary(
        &self,
        request: &Request<Action>,
        stream_audit: StreamAudit,
    ) -> Result<Response<<Self as FlightService>::DoActionStream>, Status> {
        let metadata = request.metadata();
        let tenant_id = QueryContext::tenant_id(metadata)?;
        let connection_id = QueryContext::connection_id(metadata)?;
        let path = String::from_utf8(request.get_ref().body.to_vec())
            .map_err(|_| Status::invalid_argument("Invalid download path"))?;

        let (connection, connector) = self.get_connector_by_connection_id(tenant_id, connection_id).await?;
        let reader = connector
            .get_reader(&connection, self as &dyn CredentialsResolver)
            .await
            .map_err(map_connector_error)?;

        let query = Arc::new(BinaryQuery::new(path));
        reader
            .can_read_binary(query.clone())
            .await
            .map_err(map_connector_error)?;
        let stream = reader.read_binary(query).await.map_err(map_connector_error)?;

        let provider = connector.provider();
        let results = split_chunks(
            stream,
            binary_message_cap(self.connectors_registry.chunk_size(&provider)),
        )
        .map_ok(|body| arrow_flight::Result { body })
        .map_err(map_connector_error);
        let stream = TracedStream::new_audited_operation(OPERATION_BINARY, results, stream_audit)
            .with_idle_timeout(self.connectors_registry.read_timeout(&provider));
        Ok(Response::new(Box::pin(stream)))
    }

    async fn action_check_credentials(
        &self,
        request: &Request<Action>,
    ) -> Result<Response<<Self as FlightService>::DoActionStream>, Status> {
        let metadata = request.metadata();

        let tenant_id = QueryContext::tenant_id(metadata)?;

        let mut keys = parse_kv_body(&request.get_ref().body)?;

        let dct_id = keys
            .remove("data_connection_type_id")
            .ok_or(Status::invalid_argument("data_connection_type_id is required"))?;

        let credentials: HashMap<String, String> = keys
            .into_iter()
            .filter(|(k, _)| k.starts_with("secret."))
            .map(|(k, v)| (k.strip_prefix("secret.").unwrap().to_string(), v))
            .collect();

        let (data_connection_type, connector) = self.get_connector_by_type_id(tenant_id, &dct_id).await?;

        data_connection_type
            .resource
            .check_credentials_schema(&credentials.clone())
            .map_err(|e| Status::invalid_argument(e.to_string()))?;

        let resolver = InlineCredsResolver::new(credentials.clone());

        let reader = connector
            .get_reader(
                &DataConnectionResource {
                    metadata: ResourceMetadata {
                        id: Uuid::new_v4().to_string(),
                        tenant_id: Some(tenant_id.to_string()),
                        created_at: "2021-01-01".to_string(),
                        updated_at: "2021-01-01".to_string(),
                    },
                    resource: DataConnection {
                        name: "test".to_string(),
                        description: None,
                        data_connection_type_id: dct_id.clone(),
                        format: DataFormat::Tabular,
                        credentials_ref: CredentialsRef::default(),
                        properties: HashMap::new(),
                    },
                    status: DataConnectionStatus::default(),
                },
                &resolver,
            )
            .await
            .map_err(map_connector_error)?;

        reader.check_connection().await.map_err(map_connector_error)?;

        let result = arrow_flight::Result {
            body: Vec::new().into(),
        };
        Ok(Response::new(
            Box::pin(futures::stream::once(async { Ok(result) })) as <Self as FlightService>::DoActionStream
        ))
    }

    async fn action_check_connection(
        &self,
        request: &Request<Action>,
    ) -> Result<Response<<Self as FlightService>::DoActionStream>, Status> {
        let metadata = request.metadata();

        let tenant_id = QueryContext::tenant_id(metadata)?;

        let connection_id = QueryContext::connection_id(metadata)?;
        let (connection, connector) = self.get_connector_by_connection_id(tenant_id, connection_id).await?;

        let reader = connector
            .get_reader(&connection, self as &dyn CredentialsResolver)
            .await
            .map_err(map_connector_error)?;

        reader.check_connection().await.map_err(map_connector_error)?;
        let result = arrow_flight::Result {
            body: Vec::new().into(),
        };
        Ok(Response::new(
            Box::pin(futures::stream::once(async { Ok(result) })) as <Self as FlightService>::DoActionStream
        ))
    }

    async fn action_get_supported_connectors(
        &self,
    ) -> Result<Response<<Self as FlightService>::DoActionStream>, Status> {
        let connectors = self.connectors_registry.get_supported_connectors();
        let names: Vec<String> = connectors.iter().map(|c| c.provider()).collect();
        let descriptions: Vec<String> = connectors.iter().map(|c| c.description()).collect();
        // Comma-separated within a single Utf8 column; the REST client splits on ',' when parsing.
        let formats: Vec<String> = connectors
            .iter()
            .map(|c| {
                c.supported_formats()
                    .iter()
                    .map(|f| f.to_string())
                    .collect::<Vec<_>>()
                    .join(",")
            })
            .collect();

        let batch = RecordBatch::try_from_iter(vec![
            ("name", Arc::new(StringArray::from(names)) as _),
            ("description", Arc::new(StringArray::from(descriptions)) as _),
            ("supported_formats", Arc::new(StringArray::from(formats)) as _),
        ])
        .map_err(|e| {
            tracing::error!(error = %e, "failed to build connector record batch");
            Status::internal("failed to build response")
        })?;

        let mut buf = Vec::new();
        {
            let mut writer = arrow::ipc::writer::StreamWriter::try_new(&mut buf, &batch.schema()).map_err(|e| {
                tracing::error!(error = %e, "failed to create IPC writer");
                Status::internal("failed to encode response")
            })?;
            writer.write(&batch).map_err(|e| {
                tracing::error!(error = %e, "failed to write IPC batch");
                Status::internal("failed to encode response")
            })?;
            writer.finish().map_err(|e| {
                tracing::error!(error = %e, "failed to finish IPC stream");
                Status::internal("failed to encode response")
            })?;
        }

        let result = arrow_flight::Result { body: buf.into() };
        Ok(Response::new(
            Box::pin(futures::stream::once(async { Ok(result) })) as <Self as FlightService>::DoActionStream
        ))
    }
}

fn binary_message_cap(chunk_size: usize) -> usize {
    chunk_size.min(MAX_BINARY_MESSAGE_BYTES)
}

/// split_chunks caps each message at `max_len` bytes. Upstream chunk sizes are
/// set by the source's transport, and the REST client rejects gRPC messages
/// above its decoding limit. `Bytes::split_to` slices without copying.
fn split_chunks(stream: BinaryStream, max_len: usize) -> impl Stream<Item = Result<Bytes, ConnectorError>> {
    let max_len = max_len.max(1);
    stream
        .map_ok(move |mut chunk| {
            futures::stream::iter(std::iter::from_fn(move || {
                (!chunk.is_empty()).then(|| Ok(chunk.split_to(max_len.min(chunk.len()))))
            }))
        })
        .try_flatten()
        .boxed()
}

/// Parses an Arrow IPC stream containing credentials from the action body.
///
/// Returns `None` if the body is empty. Otherwise expects a single `RecordBatch`
fn parse_kv_body(body: &[u8]) -> Result<HashMap<String, String>, Status> {
    let reader = arrow::ipc::reader::StreamReader::try_new(std::io::Cursor::new(body), None)
        .map_err(|e| Status::invalid_argument(format!("invalid credentials payload: {e}")))?;

    let batch: RecordBatch = reader
        .into_iter()
        .next()
        .ok_or_else(|| Status::invalid_argument("credentials payload is empty"))?
        .map_err(|e| Status::invalid_argument(format!("failed to read credentials: {e}")))?;

    let keys = batch
        .column_by_name("key")
        .and_then(|c| c.as_any().downcast_ref::<StringArray>())
        .ok_or_else(|| Status::invalid_argument("credentials payload missing 'key' column"))?;

    let values = batch
        .column_by_name("value")
        .and_then(|c| c.as_any().downcast_ref::<StringArray>())
        .ok_or_else(|| Status::invalid_argument("credentials payload missing 'value' column"))?;

    let map: HashMap<String, String> = (0..keys.len())
        .map(|i| (keys.value(i).to_string(), values.value(i).to_string()))
        .collect();

    Ok(map)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn source(items: Vec<Result<&'static [u8], ConnectorError>>) -> BinaryStream {
        Box::pin(futures::stream::iter(
            items.into_iter().map(|item| item.map(Bytes::from_static)),
        ))
    }

    async fn collect(stream: impl Stream<Item = Result<Bytes, ConnectorError>>) -> Vec<Result<Vec<u8>, String>> {
        stream
            .map(|item| item.map(|b| b.to_vec()).map_err(|e| e.message().to_string()))
            .collect()
            .await
    }

    #[tokio::test]
    async fn split_chunks_caps_messages_and_keeps_order() {
        let items = collect(split_chunks(source(vec![Ok(b"abcdefg"), Ok(b"hi")]), 3)).await;
        assert_eq!(
            items,
            vec![
                Ok(b"abc".to_vec()),
                Ok(b"def".to_vec()),
                Ok(b"g".to_vec()),
                Ok(b"hi".to_vec())
            ]
        );
    }

    #[tokio::test]
    async fn split_chunks_passes_small_chunks_through() {
        let items = collect(split_chunks(source(vec![Ok(b"abc"), Ok(b"de")]), 3)).await;
        assert_eq!(items, vec![Ok(b"abc".to_vec()), Ok(b"de".to_vec())]);
    }

    #[tokio::test]
    async fn split_chunks_drops_empty_chunks() {
        let items = collect(split_chunks(source(vec![Ok(b""), Ok(b"ab"), Ok(b"")]), 3)).await;
        assert_eq!(items, vec![Ok(b"ab".to_vec())]);
    }

    #[tokio::test]
    async fn split_chunks_treats_zero_max_as_one_byte() {
        let items = collect(split_chunks(source(vec![Ok(b"ab")]), 0)).await;
        assert_eq!(items, vec![Ok(b"a".to_vec()), Ok(b"b".to_vec())]);
    }

    #[tokio::test]
    async fn split_chunks_forwards_errors_after_data() {
        let items = collect(split_chunks(
            source(vec![Ok(b"abcd"), Err(ConnectorError::IOError("boom".to_string()))]),
            2,
        ))
        .await;
        assert_eq!(items.len(), 3);
        assert_eq!(items[0], Ok(b"ab".to_vec()));
        assert_eq!(items[1], Ok(b"cd".to_vec()));
        assert!(items[2].as_ref().unwrap_err().contains("boom"));
    }

    #[test]
    fn binary_message_cap_keeps_chunk_size_within_limit() {
        assert_eq!(binary_message_cap(4096), 4096);
        assert_eq!(binary_message_cap(MAX_BINARY_MESSAGE_BYTES), MAX_BINARY_MESSAGE_BYTES);
        assert_eq!(
            binary_message_cap(MAX_BINARY_MESSAGE_BYTES + 1),
            MAX_BINARY_MESSAGE_BYTES
        );
        assert_eq!(binary_message_cap(usize::MAX), MAX_BINARY_MESSAGE_BYTES);
    }

    #[test]
    fn custom_actions_list_download_binary() {
        let actions: Vec<String> = DataIngestionService::custom_actions()
            .into_iter()
            .map(|a| a.unwrap().r#type)
            .collect();
        assert!(actions.contains(&ACTION_DOWNLOAD_BINARY.to_string()), "{actions:?}");
    }
}
