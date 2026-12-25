use arrow::array::AsArray;
use arrow::array::StringArray;
use arrow::record_batch::RecordBatch;
use arrow_flight::Action;
use arrow_flight::FlightDescriptor;
use arrow_flight::decode::FlightRecordBatchStream;
use arrow_flight::error::FlightError;
use arrow_flight::flight_service_client::FlightServiceClient;
use commons::api::creds::TestCredentials;
use commons::api::{AUTHORIZATION, X_DATA_CONNECTION_ID, X_REMOTE_USER, X_REQUEST_ID, X_TENANT_ID};
use futures::TryStreamExt;
use opentelemetry::propagation::Injector;
use prost::Message;
use std::pin::Pin;
use std::sync::Arc;
use tokio::sync::OnceCell;
use tonic::metadata::{MetadataKey, MetadataValue};
use tonic::transport::Channel;
use tracing::info;
use tracing_opentelemetry::OpenTelemetrySpanExt;

const ACTION_CHECK_DATA_CONNECTION: &str = "CheckDataConnection";
const ACTION_CHECK_CREDENTIALS: &str = "CheckCredentials";
const DOWNLOAD_TYPE_URL: &str = "dataconnethub.opendatahub.io/download";

#[derive(Debug, Clone)]
pub struct SupportedConnector {
    pub name: String,
    #[allow(dead_code)]
    pub description: String,
    pub supported_formats: Vec<String>,
}

pub type BinaryStream = Pin<Box<dyn futures::Stream<Item = Result<RecordBatch, tonic::Status>> + Send>>;

#[derive(Clone, Debug)]
/// FlightRequestContext contains trusted REST request claims forwarded to Flight.
pub struct FlightRequestContext {
    /// tenant_id scopes the Flight operation.
    pub tenant_id: String,
    /// identity is the authenticated end-user name, when available.
    pub identity: Option<String>,
    /// request_id links Flight audit records to the parent REST request.
    pub request_id: String,
}

#[async_trait::async_trait]
pub trait FlightDataClient: Send + Sync {
    async fn get_supported_connectors(
        &self,
        context: &FlightRequestContext,
    ) -> Result<Vec<SupportedConnector>, tonic::Status>;
    async fn check_data_connection(
        &self,
        context: &FlightRequestContext,
        connection_id: &str,
    ) -> Result<(), tonic::Status>;
    async fn test_credentials(
        &self,
        context: &FlightRequestContext,
        creds: &TestCredentials,
    ) -> Result<(), tonic::Status>;
    async fn download_binary(
        &self,
        context: &FlightRequestContext,
        connection_id: &str,
        path: &str,
    ) -> Result<BinaryStream, tonic::Status>;
}

/// MetadataInjector adapts a gRPC `MetadataMap` to the OpenTelemetry
/// `Injector` trait so the configured propagator can write `traceparent` and
/// `tracestate` onto an outgoing request.
struct MetadataInjector<'a>(&'a mut tonic::metadata::MetadataMap);

impl Injector for MetadataInjector<'_> {
    fn set(&mut self, key: &str, value: String) {
        // A key or value the propagator produces should always be valid gRPC
        // metadata; dropping it silently is preferable to failing the call the
        // trace is merely describing.
        if let (Ok(key), Ok(value)) = (MetadataKey::from_bytes(key.as_bytes()), MetadataValue::try_from(&value)) {
            self.0.insert(key, value);
        }
    }
}

/// is_platform_endpoint reports whether `endpoint` is the platform Flight
/// service this deployment is configured to trust: the host must equal the
/// `[flight-service] address` rendered by dc-controller (or the standalone
/// `flight-service` name). Flight service rows in the meta-store come from
/// untrusted registrations, so only this comparison may gate where the pod's
/// service-account token is presented (CWE-522).
fn is_platform_endpoint(endpoint: &str, configured: Option<&str>) -> bool {
    let Some(configured) = configured.filter(|value| !value.is_empty()) else {
        return false;
    };
    http::Uri::try_from(endpoint)
        .ok()
        .and_then(|uri| uri.host().map(ToOwned::to_owned))
        .is_some_and(|host| host == configured)
}

pub struct FlightClient {
    endpoint: String,
    /// Whether the endpoint is the platform Flight service configured in
    /// `[flight-service] address`, the only endpoint this pod's
    /// service-account token may be presented to.
    trusted_endpoint: bool,
    tls_ca_cert: Option<tonic::transport::Certificate>,
    sa_token_file: Option<String>,
    client: OnceCell<FlightServiceClient<Channel>>,
}

impl FlightClient {
    pub fn new(endpoint: String, ca_cert_pem: Option<Vec<u8>>, sa_token_file: Option<String>) -> Self {
        Self {
            trusted_endpoint: false,
            endpoint,
            tls_ca_cert: ca_cert_pem.map(tonic::transport::Certificate::from_pem),
            sa_token_file,
            client: OnceCell::new(),
        }
    }

    /// with_trusted_flight_address marks this client's endpoint as the
    /// platform Flight service when it matches `address`, the only endpoint
    /// this pod's service-account token may be presented to.
    pub fn with_trusted_flight_address(mut self, address: Option<String>) -> Self {
        self.trusted_endpoint = is_platform_endpoint(&self.endpoint, address.as_deref());
        self
    }

    /// attach_sa_token adds this pod's service-account bearer token to the
    /// request metadata, and only on the platform Flight endpoint: a
    /// registered Flight service may point at a Service a registrant
    /// controls, and a captured pod token grants cluster access (CWE-522).
    async fn attach_sa_token(&self, metadata: &mut tonic::metadata::MetadataMap) -> Result<(), tonic::Status> {
        if !self.trusted_endpoint {
            tracing::warn!(
                endpoint = %self.endpoint,
                "skipping service-account token on untrusted flight endpoint"
            );
            return Ok(());
        }
        let sa_token = self.read_sa_token().await?;
        Self::attach_header(metadata, AUTHORIZATION, &sa_token)
    }

    async fn read_sa_token(&self) -> Result<String, tonic::Status> {
        if self.sa_token_file.is_none() {
            info!("no sa-token-file configured for flight-service auth");
            return Ok("Bearer none".to_string());
        }

        let path = self
            .sa_token_file
            .as_deref()
            .ok_or_else(|| tonic::Status::internal("no sa-token-file configured for flight-service auth"))?;
        let token = tokio::fs::read_to_string(path)
            .await
            .map_err(|e| tonic::Status::internal(format!("failed to read SA token from {path}: {e}")))?;
        Ok(format!("Bearer {}", token.trim()))
    }

    /// traced_request builds a gRPC request carrying the current trace context
    /// in its metadata, so the flight service continues this trace rather than
    /// starting an unrelated one. Every request this client sends must be built
    /// through it.
    fn traced_request<T>(message: T) -> tonic::Request<T> {
        let mut request = tonic::Request::new(message);
        let context = tracing::Span::current().context();
        opentelemetry::global::get_text_map_propagator(|propagator| {
            propagator.inject_context(&context, &mut MetadataInjector(request.metadata_mut()));
        });
        request
    }

    fn attach_header(
        metadata: &mut tonic::metadata::MetadataMap,
        header: &'static str,
        value: &str,
    ) -> Result<(), tonic::Status> {
        metadata.insert(
            header,
            MetadataValue::try_from(value).map_err(|_| tonic::Status::invalid_argument("invalid header value"))?,
        );
        Ok(())
    }

    fn attach_context_headers(
        metadata: &mut tonic::metadata::MetadataMap,
        context: &FlightRequestContext,
    ) -> Result<(), tonic::Status> {
        Self::attach_header(metadata, X_TENANT_ID, &context.tenant_id)?;
        Self::attach_header(metadata, X_REQUEST_ID, &context.request_id)?;
        if let Some(identity) = &context.identity {
            Self::attach_header(metadata, X_REMOTE_USER, identity)?;
        }
        Ok(())
    }

    async fn client(&self) -> Result<FlightServiceClient<Channel>, tonic::Status> {
        self.client
            .get_or_try_init(|| async {
                let mut endpoint = Channel::from_shared(self.endpoint.clone())
                    .map_err(|e| tonic::Status::internal(format!("invalid flight endpoint: {e}")))?;

                if let Some(ca_cert) = &self.tls_ca_cert {
                    let tls_config = tonic::transport::ClientTlsConfig::new().ca_certificate(ca_cert.clone());
                    endpoint = endpoint
                        .tls_config(tls_config)
                        .map_err(|e| tonic::Status::internal(format!("invalid TLS config: {e}")))?;
                }

                let channel = endpoint
                    .connect()
                    .await
                    .map_err(|e| tonic::Status::unavailable(format!("failed to connect to flight service: {e}")))?;
                Ok(FlightServiceClient::new(channel))
            })
            .await
            .cloned()
    }

    fn get_supported_connectors_request(
        context: &FlightRequestContext,
    ) -> Result<tonic::Request<Action>, tonic::Status> {
        let mut request = Self::traced_request(Action::new("GetSupportedConnectors", ""));
        Self::attach_context_headers(request.metadata_mut(), context)?;
        Ok(request)
    }
}

#[async_trait::async_trait]
impl FlightDataClient for FlightClient {
    async fn get_supported_connectors(
        &self,
        context: &FlightRequestContext,
    ) -> Result<Vec<SupportedConnector>, tonic::Status> {
        let mut client = self.client().await?;
        let request = Self::get_supported_connectors_request(context)?;

        let mut stream = client.do_action(request).await?.into_inner();
        let result = stream
            .message()
            .await?
            .ok_or_else(|| tonic::Status::internal("empty response from GetSupportedConnectors"))?;

        let reader = arrow::ipc::reader::StreamReader::try_new(std::io::Cursor::new(result.body), None)
            .map_err(|e| tonic::Status::internal(format!("failed to read IPC stream: {e}")))?;

        let batches: Result<Vec<_>, _> = reader.collect();
        let batches = batches.map_err(|e| tonic::Status::internal(format!("failed to read IPC batches: {e}")))?;

        if batches.is_empty() {
            return Err(tonic::Status::internal(
                "no batches returned from GetSupportedConnectors",
            ));
        }

        let batch = arrow::compute::concat_batches(&batches[0].schema(), &batches)
            .map_err(|e| tonic::Status::internal(format!("failed to concat batches: {e}")))?;

        let names = batch
            .column_by_name("name")
            .ok_or_else(|| tonic::Status::internal("missing 'name' column"))?
            .as_string::<i32>();

        let descriptions = batch
            .column_by_name("description")
            .ok_or_else(|| tonic::Status::internal("missing 'description' column"))?
            .as_string::<i32>();

        let formats = batch.column_by_name("supported_formats");

        Ok((0..batch.num_rows())
            .map(|i| SupportedConnector {
                name: names.value(i).to_string(),
                description: descriptions.value(i).to_string(),
                supported_formats: formats
                    .map(|col| {
                        col.as_string::<i32>()
                            .value(i)
                            .split(',')
                            .filter(|s| !s.is_empty())
                            .map(|s| s.to_string())
                            .collect()
                    })
                    .unwrap_or_default(),
            })
            .collect())
    }

    async fn check_data_connection(
        &self,
        context: &FlightRequestContext,
        connection_id: &str,
    ) -> Result<(), tonic::Status> {
        let mut client = self.client().await?;
        let mut request = Self::traced_request(Action::new(ACTION_CHECK_DATA_CONNECTION, ""));
        let metadata = request.metadata_mut();
        self.attach_sa_token(metadata).await?;
        Self::attach_context_headers(metadata, context)?;
        Self::attach_header(metadata, X_DATA_CONNECTION_ID, connection_id)?;

        let mut stream = client.do_action(request).await?.into_inner();
        stream.message().await?;
        Ok(())
    }

    async fn test_credentials(
        &self,
        context: &FlightRequestContext,
        creds: &TestCredentials,
    ) -> Result<(), tonic::Status> {
        let mut keys = vec!["data_connection_type_id".to_string()];
        let mut values = vec![creds.data_connection_type_id.clone()];
        for (k, v) in &creds.credentials {
            keys.push(format!("secret.{k}"));
            values.push(v.clone());
        }

        let batch = RecordBatch::try_from_iter(vec![
            ("key", Arc::new(StringArray::from(keys)) as _),
            ("value", Arc::new(StringArray::from(values)) as _),
        ])
        .map_err(|e| tonic::Status::internal(format!("failed to build credentials batch: {e}")))?;

        let mut buf = Vec::new();
        {
            let mut writer = arrow::ipc::writer::StreamWriter::try_new(&mut buf, &batch.schema())
                .map_err(|e| tonic::Status::internal(format!("failed to create IPC writer: {e}")))?;
            writer
                .write(&batch)
                .map_err(|e| tonic::Status::internal(format!("failed to write IPC batch: {e}")))?;
            writer
                .finish()
                .map_err(|e| tonic::Status::internal(format!("failed to finish IPC stream: {e}")))?;
        }

        let mut client = self.client().await?;
        let mut request = Self::traced_request(Action::new(ACTION_CHECK_CREDENTIALS, buf));
        let metadata = request.metadata_mut();
        self.attach_sa_token(metadata).await?;
        Self::attach_context_headers(metadata, context)?;

        let mut stream = client.do_action(request).await?.into_inner();
        stream.message().await?;
        Ok(())
    }

    async fn download_binary(
        &self,
        context: &FlightRequestContext,
        connection_id: &str,
        path: &str,
    ) -> Result<BinaryStream, tonic::Status> {
        let mut client = self.client().await?;

        let any = arrow_flight::sql::Any {
            type_url: DOWNLOAD_TYPE_URL.to_string(),
            value: path.as_bytes().to_vec().into(),
        };

        let descriptor = FlightDescriptor::new_cmd(any.encode_to_vec());

        let mut request = Self::traced_request(descriptor);
        let metadata = request.metadata_mut();
        self.attach_sa_token(metadata).await?;
        Self::attach_context_headers(metadata, context)?;
        Self::attach_header(metadata, X_DATA_CONNECTION_ID, connection_id)?;

        let flight_info = client.get_flight_info(request).await?.into_inner();

        let ticket = flight_info
            .endpoint
            .into_iter()
            .next()
            .and_then(|e| e.ticket)
            .ok_or_else(|| tonic::Status::internal("no ticket in flight info response"))?;

        let mut request = Self::traced_request(ticket);
        let metadata = request.metadata_mut();
        self.attach_sa_token(metadata).await?;
        Self::attach_context_headers(metadata, context)?;
        Self::attach_header(metadata, X_DATA_CONNECTION_ID, connection_id)?;

        let flight_stream = client.do_get(request).await?.into_inner();

        let batch_stream =
            FlightRecordBatchStream::new_from_flight_data(flight_stream.map_err(|e| FlightError::Tonic(Box::new(e))))
                .map_err(|e| match e {
                    FlightError::Tonic(status) => *status,
                    other => tonic::Status::internal(other.to_string()),
                });

        Ok(Box::pin(batch_stream))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TRACEPARENT: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

    #[test]
    fn test_metadata_injector_writes_header() {
        let mut metadata = tonic::metadata::MetadataMap::new();
        MetadataInjector(&mut metadata).set("traceparent", TRACEPARENT.to_string());

        assert_eq!(metadata.get("traceparent").unwrap().to_str().unwrap(), TRACEPARENT);
    }

    #[test]
    fn test_metadata_injector_overwrites_existing_header() {
        let mut metadata = tonic::metadata::MetadataMap::new();
        let mut injector = MetadataInjector(&mut metadata);
        injector.set("traceparent", "stale".to_string());
        injector.set("traceparent", TRACEPARENT.to_string());

        assert_eq!(metadata.len(), 1);
        assert_eq!(metadata.get("traceparent").unwrap().to_str().unwrap(), TRACEPARENT);
    }

    #[test]
    fn test_metadata_injector_drops_invalid_key() {
        let mut metadata = tonic::metadata::MetadataMap::new();
        MetadataInjector(&mut metadata).set("invalid key", TRACEPARENT.to_string());

        assert!(metadata.is_empty());
    }

    #[test]
    fn test_traced_request_without_tracer_sends_no_traceparent() {
        // No OpenTelemetry layer is installed in tests, so the current context
        // is empty and the propagator has nothing to write.
        let request = FlightClient::traced_request(Action::new("Noop", ""));

        assert!(request.metadata().get("traceparent").is_none());
    }

    #[test]
    fn test_is_platform_endpoint_matches_only_configured_host() {
        assert!(is_platform_endpoint(
            "https://dch-flight.ns.svc:8443",
            Some("dch-flight.ns.svc")
        ));
        assert!(is_platform_endpoint(
            "http://flight-service:50051",
            Some("flight-service")
        ));
        assert!(!is_platform_endpoint(
            "https://dch-sample.ns.svc:8443",
            Some("dch-flight.ns.svc")
        ));
        assert!(!is_platform_endpoint(
            "https://dch-flight.ns.svc:8443",
            Some("dch-flight.ns.svc.")
        ));
        assert!(!is_platform_endpoint("https://dch-flight.ns.svc:8443", Some("")));
        assert!(!is_platform_endpoint("https://dch-flight.ns.svc:8443", None));
        assert!(!is_platform_endpoint("://missing scheme", Some("flight-service")));
    }

    #[actix_web::test]
    async fn test_attach_sa_token_skips_untrusted_endpoints() {
        // The token file does not exist, so a tokenless call must not fail on
        // it: the untrusted endpoint returns before reading anything.
        let client = FlightClient::new(
            "https://dch-sample.ns.svc:8443".to_string(),
            None,
            Some("/nonexistent/token".to_string()),
        )
        .with_trusted_flight_address(Some("dch-flight.ns.svc".to_string()));
        assert!(!client.trusted_endpoint);

        let mut metadata = tonic::metadata::MetadataMap::new();
        client.attach_sa_token(&mut metadata).await.unwrap();

        assert!(metadata.get(AUTHORIZATION).is_none());
    }

    #[actix_web::test]
    async fn test_attach_sa_token_only_on_platform_endpoint() {
        let token_file = std::env::temp_dir().join("dch-rest-flight-token");
        std::fs::write(&token_file, "tok").unwrap();
        let client = FlightClient::new(
            "https://dch-flight.ns.svc:8443".to_string(),
            None,
            Some(token_file.to_string_lossy().into_owned()),
        )
        .with_trusted_flight_address(Some("dch-flight.ns.svc".to_string()));
        assert!(client.trusted_endpoint);

        let mut metadata = tonic::metadata::MetadataMap::new();
        client.attach_sa_token(&mut metadata).await.unwrap();

        assert_eq!(metadata.get(AUTHORIZATION).unwrap(), "Bearer tok");
        let _ = std::fs::remove_file(&token_file);
    }

    #[test]
    fn test_attach_context_headers_forwards_audit_context() {
        let mut metadata = tonic::metadata::MetadataMap::new();
        let context = FlightRequestContext {
            tenant_id: "tenant".to_string(),
            identity: Some("alice".to_string()),
            request_id: "request-id".to_string(),
        };

        FlightClient::attach_context_headers(&mut metadata, &context).unwrap();

        assert_eq!(metadata.get(X_TENANT_ID).unwrap(), "tenant");
        assert_eq!(metadata.get(X_REMOTE_USER).unwrap(), "alice");
        assert_eq!(metadata.get(X_REQUEST_ID).unwrap(), "request-id");
        assert!(metadata.get(commons::api::X_REMOTE_GROUPS).is_none());
    }

    #[test]
    fn test_attach_context_headers_omits_missing_identity() {
        let mut metadata = tonic::metadata::MetadataMap::new();
        let context = FlightRequestContext {
            tenant_id: "tenant".to_string(),
            identity: None,
            request_id: "request-id".to_string(),
        };

        FlightClient::attach_context_headers(&mut metadata, &context).unwrap();

        assert!(metadata.get(X_REMOTE_USER).is_none());
    }

    #[test]
    fn test_discovery_request_does_not_forward_service_account_token() {
        let context = FlightRequestContext {
            tenant_id: "tenant".to_string(),
            identity: None,
            request_id: "request-id".to_string(),
        };

        let request = FlightClient::get_supported_connectors_request(&context).unwrap();

        assert!(request.metadata().get(AUTHORIZATION).is_none());
        assert_eq!(request.metadata().get(X_TENANT_ID).unwrap(), "tenant");
    }
}
