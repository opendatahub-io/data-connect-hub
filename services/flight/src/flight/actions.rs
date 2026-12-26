use crate::flight::QueryContext;
use crate::flight::audit::{AuditContext, PendingAudit, action_operation};
use crate::flight::auth::UnauthenticatedAction;
use crate::flight::errors::map_connector_error;
use crate::flight::service::DataIngestionService;
use crate::flight::service::FlightDiscoveryClientConfig;
use crate::flight::trace::{StreamAudit, TracedStream};
use arrow::array::{Array, StringArray};
use arrow::record_batch::RecordBatch;
use arrow_flight::{
    Action, ActionType, flight_service_client::FlightServiceClient, flight_service_server::FlightService,
};
use commons::api::ResourceMetadata;
use commons::api::connections::CredentialsRef;
use commons::api::connections::DataConnection;
use commons::api::connections::DataConnectionResource;
use commons::api::connections::DataConnectionStatus;
use commons::api::connections::DataFormat;
use commons::api::connector::CredentialsResolver;
use commons::api::errors::ConnectorError;
use commons::api::flight_discovery::FlightServiceResource;
use futures::stream::{self, StreamExt};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;
use tonic::transport::{Certificate, ClientTlsConfig, Endpoint};
use tonic::{Request, Response, Status};
use uuid::Uuid;

const ACTION_GET_SUPPORTED_CONNECTORS: &str = "GetSupportedConnectors";
const ACTION_CHECK_DATA_CONNECTION: &str = "CheckDataConnection";
const ACTION_CHECK_CREDENTIALS: &str = "CheckCredentials";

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
        ]
    }

    pub async fn dispatch_action(
        &self,
        request: Request<Action>,
    ) -> Result<Response<<Self as FlightService>::DoActionStream>, Status> {
        let started = Instant::now();
        let context = AuditContext::from_request(&request);
        let action = request.get_ref().r#type.clone();
        let (resource, audit_action) = action_operation(&action);
        let mut audit = PendingAudit::new(self.audit, context.clone(), resource, audit_action, started);
        let result = if !unauthenticated_action_allowed(&request, &action) {
            Err(Status::unauthenticated("authentication required"))
        } else {
            match action.as_str() {
                ACTION_GET_SUPPORTED_CONNECTORS => self.action_get_supported_connectors().await,
                ACTION_CHECK_DATA_CONNECTION => self.action_check_connection(&request).await,
                ACTION_CHECK_CREDENTIALS => self.action_check_credentials(&request).await,
                _ => Err(Status::invalid_argument(format!("Unknown action: {action}"))),
            }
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
        let local_names: std::collections::HashSet<String> = connectors.iter().map(|c| c.provider()).collect();
        let mut rows: Vec<SupportedConnectorRow> = connectors
            .iter()
            .map(|c| SupportedConnectorRow {
                name: c.provider(),
                description: c.description(),
                supported_formats: c.supported_formats().iter().map(ToString::to_string).collect(),
            })
            .collect();

        if let Some(discovery) = &self.flight_discovery {
            match discovery.get_all_flight_services().await {
                Ok(services) => {
                    if let Some(config) = &self.flight_discovery_client {
                        let ca_cert = tokio::fs::read(&config.ca_cert_path).await.ok();
                        let registered_services: Vec<FlightServiceResource> = services
                            .items
                            .into_iter()
                            .filter(|service| contributes_new_connectors(service, &local_names))
                            .collect();
                        let results = stream::iter(registered_services)
                            .map(|service| discover_registered_service(service, ca_cert.clone(), config.clone()))
                            .buffer_unordered(config.concurrency.max(1))
                            .collect::<Vec<_>>()
                            .await;
                        for result in results.into_iter().flatten() {
                            for row in result {
                                if !rows.iter().any(|existing| existing.name == row.name) {
                                    rows.push(row);
                                }
                            }
                        }
                    } else {
                        merge_registered_connectors(&mut rows, &local_names, &services.items);
                    }
                },
                Err(error) => {
                    tracing::warn!(error = %error, "failed to aggregate registered Flight connectors");
                },
            }
        }

        let names: Vec<String> = rows.iter().map(|row| row.name.clone()).collect();
        let descriptions: Vec<String> = rows.iter().map(|row| row.description.clone()).collect();
        // Comma-separated within a single Utf8 column; the REST client splits on ',' when parsing.
        let formats: Vec<String> = rows.iter().map(|row| row.supported_formats.join(",")).collect();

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

fn unauthenticated_action_allowed(request: &Request<Action>, action: &str) -> bool {
    match request.extensions().get::<UnauthenticatedAction>() {
        // Authenticated (or auth-disabled) requests dispatch every action.
        None => true,
        // Anonymous callers may only run connector discovery, plus readiness
        // when the Flight service is configured to accept tokenless checks.
        Some(marker) => {
            action == ACTION_GET_SUPPORTED_CONNECTORS
                || (marker.allow_readiness && action == ACTION_CHECK_DATA_CONNECTION)
        },
    }
}

async fn discover_registered_service(
    service: FlightServiceResource,
    ca_cert: Option<Vec<u8>>,
    config: FlightDiscoveryClientConfig,
) -> Option<Vec<SupportedConnectorRow>> {
    let url = service.resource.internal_url.clone();
    // Probe only the Service derived from the registration's name and
    // namespace. Rows registered before this check existed are skipped.
    if let Err(reason) = service.resource.validate_internal_url() {
        return warn_none(&url, "internal URL rejected", reason);
    }
    let endpoint = match Endpoint::from_shared(url.clone()) {
        Ok(endpoint) => endpoint,
        Err(error) => return warn_none(&url, "invalid internal URL", error),
    };
    let ca_cert = match ca_cert {
        Some(cert) => Certificate::from_pem(cert),
        None => return warn_none(&url, "discovery CA certificate unavailable", "missing file"),
    };
    let channel = match endpoint.tls_config(ClientTlsConfig::new().ca_certificate(ca_cert)) {
        Ok(endpoint) => endpoint,
        Err(error) => return warn_none(&url, "TLS configuration failed", error),
    };
    let channel = match channel
        .connect_timeout(config.timeout)
        .timeout(config.timeout)
        .connect()
        .await
    {
        Ok(channel) => channel,
        Err(error) => return warn_none(&url, "connect failed", error),
    };

    let request = tonic::Request::new(Action::new("GetSupportedConnectors", ""));
    // The deadline must cover the first body message, not just the call: a
    // registered service that returns headers and then stalls would pin this
    // probe (and the aggregate waiting on it) forever. tonic's per-request
    // timeout only bounds the response future, which resolves once headers
    // arrive.
    let result = match tokio::time::timeout(config.timeout, async {
        let mut stream = FlightServiceClient::new(channel).do_action(request).await?.into_inner();
        stream.message().await
    })
    .await
    {
        Err(_) => {
            return warn_none(
                &url,
                "GetSupportedConnectors timed out",
                format!("{:?}", config.timeout),
            );
        },
        Ok(Err(error)) => return warn_none(&url, "GetSupportedConnectors call failed", error),
        Ok(Ok(None)) => return warn_none(&url, "GetSupportedConnectors returned no result", "empty stream"),
        Ok(Ok(Some(result))) => result,
    };
    let reader = match arrow::ipc::reader::StreamReader::try_new(std::io::Cursor::new(result.body), None) {
        Ok(reader) => reader,
        Err(error) => return warn_none(&url, "response is not a valid Arrow IPC stream", error),
    };
    let batches: Vec<RecordBatch> = match reader.collect::<Result<Vec<_>, _>>() {
        Ok(batches) => batches,
        Err(error) => return warn_none(&url, "reading Arrow IPC batches failed", error),
    };
    let schema = match batches.first() {
        Some(batch) => batch.schema(),
        None => return warn_none(&url, "GetSupportedConnectors returned no batches", "empty IPC stream"),
    };
    let batch = match arrow::compute::concat_batches(&schema, &batches) {
        Ok(batch) => batch,
        Err(error) => return warn_none(&url, "concatenating Arrow batches failed", error),
    };
    let names = match batch
        .column_by_name("name")
        .and_then(|column| column.as_any().downcast_ref::<StringArray>())
    {
        Some(names) => names,
        None => return warn_none(&url, "response missing a name column", "schema mismatch"),
    };
    let formats = batch
        .column_by_name("supported_formats")
        .and_then(|column| column.as_any().downcast_ref::<StringArray>());
    Some(
        (0..batch.num_rows())
            .map(|index| SupportedConnectorRow {
                name: names.value(index).to_string(),
                description: String::new(),
                supported_formats: formats
                    .map(|values| {
                        values
                            .value(index)
                            .split(',')
                            .filter(|value| !value.is_empty())
                            .map(str::to_string)
                            .collect()
                    })
                    .unwrap_or_default(),
            })
            .collect(),
    )
}

/// Logs why a registered Flight service was skipped during live discovery so
/// the failure is visible, then drops the service's connectors.
fn warn_none<T>(url: &str, reason: &str, detail: impl std::fmt::Display) -> Option<T> {
    tracing::warn!(flight.url = %url, detail = %detail, "skipping registered Flight service during discovery: {reason}");
    None
}

struct SupportedConnectorRow {
    name: String,
    description: String,
    supported_formats: Vec<String>,
}

/// contributes_new_connectors reports whether a registered service offers at
/// least one connector the local registry does not serve. Overlapping names
/// must not discard the whole service: its unique connectors still belong in
/// the response, and the per-row merge keeps the local row on a clash. The
/// default flight service itself advertises exactly the local set, so it
/// never qualifies and is not discovered.
fn contributes_new_connectors(
    service: &FlightServiceResource,
    local_names: &std::collections::HashSet<String>,
) -> bool {
    service.resource.status.ready
        && service
            .resource
            .supported_connectors
            .iter()
            .any(|name| !local_names.contains(name))
}

fn merge_registered_connectors(
    rows: &mut Vec<SupportedConnectorRow>,
    local_names: &std::collections::HashSet<String>,
    services: &[FlightServiceResource],
) {
    for service in services {
        if !service.resource.status.ready {
            continue;
        }
        // Merge names one at a time: a clash must not discard the service's
        // other connectors, and the local row wins on a clash.
        for name in &service.resource.supported_connectors {
            if local_names.contains(name) || rows.iter().any(|row| row.name == *name) {
                continue;
            }
            rows.push(SupportedConnectorRow {
                name: name.clone(),
                description: String::new(),
                supported_formats: service
                    .resource
                    .connector_capabilities
                    .get(name)
                    .cloned()
                    .unwrap_or_default(),
            });
        }
    }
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
    use commons::api::ResourceMetadata;
    use commons::api::flight_discovery::{FlightService, FlightServiceStatus};
    use std::collections::HashMap;

    fn service(name: &str, ready: bool, connectors: &[&str]) -> FlightServiceResource {
        FlightServiceResource {
            metadata: ResourceMetadata {
                id: name.to_string(),
                tenant_id: None,
                created_at: String::new(),
                updated_at: String::new(),
            },
            resource: FlightService {
                name: name.to_string(),
                namespace: "dch-services".to_string(),
                external_url: format!("https://{name}:8443"),
                internal_url: format!("https://{name}:8443"),
                supported_connectors: connectors.iter().map(|v| (*v).to_string()).collect(),
                connector_capabilities: HashMap::from([("sample".to_string(), vec!["tabular".to_string()])]),
                status: FlightServiceStatus { ready },
            },
        }
    }

    #[test]
    fn merges_ready_registered_custom_connectors_with_endpoint() {
        let mut rows = vec![SupportedConnectorRow {
            name: "postgres".to_string(),
            description: "built-in".to_string(),
            supported_formats: vec!["tabular".to_string()],
        }];
        let local = std::collections::HashSet::from(["postgres".to_string()]);

        merge_registered_connectors(&mut rows, &local, &[service("custom", true, &["sample"])]);

        assert_eq!(rows.len(), 2);
        assert_eq!(rows[1].name, "sample");
        assert_eq!(rows[1].supported_formats, vec!["tabular"]);
    }

    #[test]
    fn ignores_unready_services_and_local_connector_claims() {
        let mut rows = Vec::new();
        let local = std::collections::HashSet::from(["postgres".to_string()]);
        let services = vec![
            service("unready", false, &["sample"]),
            service("other", true, &["postgres"]),
        ];

        merge_registered_connectors(&mut rows, &local, &services);

        assert!(rows.is_empty());
    }

    #[test]
    fn overlapping_service_contributes_only_new_connectors() {
        let mut rows = vec![SupportedConnectorRow {
            name: "postgres".to_string(),
            description: "built-in".to_string(),
            supported_formats: vec!["tabular".to_string()],
        }];
        let local = std::collections::HashSet::from(["postgres".to_string()]);

        merge_registered_connectors(&mut rows, &local, &[service("hybrid", true, &["postgres", "sample"])]);

        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].name, "postgres");
        assert_eq!(rows[0].description, "built-in");
        assert_eq!(rows[1].name, "sample");
        assert_eq!(rows[1].supported_formats, vec!["tabular"]);
    }

    #[test]
    fn discovery_selects_services_with_new_connectors_only() {
        let local = std::collections::HashSet::from(["postgres".to_string()]);

        // An overlapping offer is selected: its unique connectors matter.
        assert!(contributes_new_connectors(
            &service("hybrid", true, &["postgres", "sample"]),
            &local
        ));
        // An all-local offer (the default flight service itself) is not.
        assert!(!contributes_new_connectors(
            &service("default-flight", true, &["postgres"]),
            &local
        ));
        // Unready or empty offers are not.
        assert!(!contributes_new_connectors(
            &service("unready", false, &["sample"]),
            &local
        ));
        assert!(!contributes_new_connectors(&service("empty", true, &[]), &local));
    }

    #[test]
    fn only_connector_discovery_is_available_without_authentication() {
        let mut request = Request::new(Action::new(ACTION_GET_SUPPORTED_CONNECTORS, ""));
        request
            .extensions_mut()
            .insert(UnauthenticatedAction { allow_readiness: false });
        assert!(unauthenticated_action_allowed(
            &request,
            ACTION_GET_SUPPORTED_CONNECTORS
        ));
        assert!(!unauthenticated_action_allowed(&request, ACTION_CHECK_DATA_CONNECTION));
        assert!(!unauthenticated_action_allowed(&request, ACTION_CHECK_CREDENTIALS));
        assert!(!unauthenticated_action_allowed(&request, "unknown"));

        let authenticated_request = Request::new(Action::new(ACTION_CHECK_CREDENTIALS, ""));
        assert!(unauthenticated_action_allowed(
            &authenticated_request,
            ACTION_CHECK_CREDENTIALS
        ));
    }

    #[test]
    fn unauthenticated_readiness_is_available_only_when_configured() {
        let mut request = Request::new(Action::new(ACTION_CHECK_DATA_CONNECTION, ""));
        request
            .extensions_mut()
            .insert(UnauthenticatedAction { allow_readiness: true });

        assert!(unauthenticated_action_allowed(&request, ACTION_CHECK_DATA_CONNECTION));
        assert!(!unauthenticated_action_allowed(&request, ACTION_CHECK_CREDENTIALS));

        let mut request = Request::new(Action::new(ACTION_CHECK_DATA_CONNECTION, ""));
        request
            .extensions_mut()
            .insert(UnauthenticatedAction { allow_readiness: false });
        assert!(!unauthenticated_action_allowed(&request, ACTION_CHECK_DATA_CONNECTION));
    }
}
