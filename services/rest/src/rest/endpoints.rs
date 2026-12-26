use super::errors::EndpointError;
use super::errors::RestErrorResponse;
use super::errors::ValidationError;

use crate::clients::flight::FlightRequestContext;
use crate::state::audit::audit_data_connection;
use crate::state::audit::audit_data_connection_types;
use crate::utils::default_secret_labels;
use actix_web::{HttpMessage, HttpRequest, HttpResponse, web};
use arrow::array::{Array, AsArray};
use commons::api::connection_types::DataConnectionType;
use commons::api::connections::DataConnection;
use commons::api::creds::TestCredentials;
use commons::api::errors::MetaStoreError;
use commons::api::flight_discovery::FlightService;
use commons::api::flight_discovery::FlightServiceResource;
use commons::api::secret::Secret;
use commons::api::storage::MetaStore;
use commons::api::storage::SecretStore;
use futures::StreamExt;
use kube_utils::auth::AuthError;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;
use tracing::error;

use crate::rest::CreateConnectionRequest;
use crate::rest::DataConnectionWithCreds;
use crate::state::ApiService;

#[derive(Clone)]
pub struct ApiContext {
    pub tenant_id: String,
    pub identity: Option<kube_utils::auth::AuthInfo>,
    pub request_id: String,
}

impl ApiContext {
    fn flight_context(&self) -> FlightRequestContext {
        FlightRequestContext {
            tenant_id: self.tenant_id.clone(),
            identity: self.identity.as_ref().map(|identity| identity.username.clone()),
            request_id: self.request_id.clone(),
        }
    }
}

#[derive(Serialize)]
struct HealthResponse {
    service: String,
}

/// authorize_secret_ref checks that the requester behind the request's
/// identity may read the named secret before the service resolves it on their
/// behalf. It is a no-op when auth is disabled (no authorizer configured).
async fn authorize_secret_ref(
    service: &ApiService,
    ctx: &ApiContext,
    secret_name: &str,
) -> Result<(), RestErrorResponse> {
    let Some(authorizer) = service.authorizer.as_ref() else {
        return Ok(());
    };
    let identity = ctx
        .identity
        .as_ref()
        .ok_or_else(|| AuthError::Unauthenticated("no authenticated identity on request".to_string()))?;
    authorizer
        .check_secret_access(identity, &ctx.tenant_id, secret_name)
        .await?;
    Ok(())
}

pub async fn health() -> Result<HttpResponse, RestErrorResponse> {
    Ok(HttpResponse::Ok().json(HealthResponse {
        service: "Data Connect Hub".to_string(),
    }))
}

pub async fn list_connections(
    service: web::Data<ApiService>,
    ctx: web::ReqData<ApiContext>,
) -> Result<HttpResponse, RestErrorResponse> {
    let connections = service.meta_store.get_data_connections(ctx.tenant_id.as_str()).await?;
    Ok(HttpResponse::Ok().json(connections))
}

pub async fn get_connection(
    service: web::Data<ApiService>,
    ctx: web::ReqData<ApiContext>,
    id: web::Path<String>,
) -> Result<HttpResponse, RestErrorResponse> {
    let connection = service
        .meta_store
        .get_data_connection(ctx.tenant_id.as_str(), id.as_str())
        .await?;
    Ok(HttpResponse::Ok().json(connection))
}

async fn create_connection_with_creds(
    meta_store: Arc<dyn MetaStore + Send + Sync>,
    secret_store: Arc<dyn SecretStore + Send + Sync>,
    tenant_id: String,
    dc_creds: DataConnectionWithCreds,
) -> Result<HttpResponse, RestErrorResponse> {
    let dct = meta_store
        .get_data_connection_type(&tenant_id, &dc_creds.data_connection_type_id)
        .await?;

    dct.resource
        .check_credentials_schema(&dc_creds.credentials.properties)
        .map_err(|e| ValidationError::CredentialsCheckFailed(e.to_string()))?;

    let data_connection = dc_creds.to_data_connection();

    let secret_obj = Secret {
        name: dc_creds.credentials.secret.clone(),
        namespace: tenant_id.to_string(),
        properties: dc_creds.credentials.properties.clone(),
        labels: Some(default_secret_labels()),
        annotations: Some(HashMap::new()),
    };

    secret_store.create_secret(&secret_obj, false).await?;

    let connection_res = meta_store.create_data_connection(&tenant_id, &data_connection).await;

    match connection_res {
        Ok(connection_res) => Ok(HttpResponse::Created().json(connection_res)),
        Err(e) => {
            let res = secret_store.delete_secret(&tenant_id, &secret_obj.name).await;
            if let Err(e) = res {
                error!("Failed to delete secret: {:?}", e);
            }
            Err(e.into())
        },
    }
}

pub async fn create_connection(
    service: web::Data<ApiService>,
    ctx: web::ReqData<ApiContext>,
    body: web::Json<CreateConnectionRequest>,
) -> Result<HttpResponse, RestErrorResponse> {
    let meta_store = service.meta_store.clone();
    let secret_store = service.secret_store.clone();
    let tenant_id = ctx.tenant_id.clone();

    match body.into_inner() {
        CreateConnectionRequest::DataConnectionWithInlineCreds(dc_creds) => {
            create_connection_with_creds(meta_store, secret_store, tenant_id, dc_creds).await
        },
        CreateConnectionRequest::DataConnectionWithSecretRef(connection) => {
            let connection_res = meta_store.create_data_connection(&tenant_id, &connection).await?;

            Ok(HttpResponse::Created().json(connection_res))
        },
    }
}

pub async fn list_connection_types(
    service: web::Data<ApiService>,
    ctx: web::ReqData<ApiContext>,
) -> Result<HttpResponse, RestErrorResponse> {
    let connection_types = service
        .meta_store
        .get_data_connection_types(ctx.tenant_id.as_str())
        .await?;

    Ok(HttpResponse::Ok().json(connection_types))
}

pub async fn get_connection_type(
    service: web::Data<ApiService>,
    ctx: web::ReqData<ApiContext>,
    id: web::Path<String>,
) -> Result<HttpResponse, RestErrorResponse> {
    let connection_type = service
        .meta_store
        .get_data_connection_type(ctx.tenant_id.as_str(), id.as_str())
        .await?;
    Ok(HttpResponse::Ok().json(connection_type))
}

pub async fn patch_connection(
    service: web::Data<ApiService>,
    ctx: web::ReqData<ApiContext>,
    id: web::Path<String>,
    body: web::Json<serde_json::Value>,
) -> Result<HttpResponse, RestErrorResponse> {
    let id = id.into_inner();
    let patch = body.into_inner();

    let update_fn = Arc::new(move |conn: DataConnection| {
        let mut value = serde_json::to_value(&conn)
            .map_err(|e| commons::api::errors::MetaStoreError::Serialization(e.to_string()))?;
        json_patch::merge(&mut value, &patch);
        serde_json::from_value(value).map_err(|e| commons::api::errors::MetaStoreError::Deserialization(e.to_string()))
    });

    let connection = service
        .meta_store
        .update_data_connection(ctx.tenant_id.as_str(), id.as_str(), update_fn)
        .await?;

    Ok(HttpResponse::Ok().json(connection))
}

pub async fn create_connection_type(
    service: web::Data<ApiService>,
    ctx: web::ReqData<ApiContext>,
    connection_type: web::Json<DataConnectionType>,
) -> Result<HttpResponse, RestErrorResponse> {
    connection_type
        .validate_label()
        .map_err(|e| MetaStoreError::InvalidRequest(e.to_string()))?;
    connection_type
        .validate_tags()
        .map_err(|e| MetaStoreError::InvalidRequest(e.to_string()))?;

    let connection_type = service
        .meta_store
        .create_data_connection_type(ctx.tenant_id.as_str(), &connection_type)
        .await?;

    audit_data_connection_types(service.as_ref()).await?;

    Ok(HttpResponse::Created().json(connection_type))
}

pub async fn patch_connection_type(
    service: web::Data<ApiService>,
    ctx: web::ReqData<ApiContext>,
    id: web::Path<String>,
    body: web::Json<serde_json::Value>,
) -> Result<HttpResponse, RestErrorResponse> {
    let id = id.into_inner();
    let patch = body.into_inner();

    let update_fn = Arc::new(move |ct: DataConnectionType| {
        let mut value = serde_json::to_value(&ct)
            .map_err(|e| commons::api::errors::MetaStoreError::Serialization(e.to_string()))?;
        json_patch::merge(&mut value, &patch);
        let updated: DataConnectionType = serde_json::from_value(value)
            .map_err(|e| commons::api::errors::MetaStoreError::Deserialization(e.to_string()))?;
        updated
            .validate_label()
            .map_err(|e| commons::api::errors::MetaStoreError::InvalidRequest(e.to_string()))?;
        updated
            .validate_tags()
            .map_err(|e| commons::api::errors::MetaStoreError::InvalidRequest(e.to_string()))?;
        Ok(updated)
    });

    let connection_type = service
        .meta_store
        .update_data_connection_type(ctx.tenant_id.as_str(), id.as_str(), update_fn)
        .await?;

    audit_data_connection_types(service.as_ref()).await?;

    Ok(HttpResponse::Ok().json(connection_type))
}

pub async fn delete_connection(
    service: web::Data<ApiService>,
    ctx: web::ReqData<ApiContext>,
    id: web::Path<String>,
) -> Result<HttpResponse, RestErrorResponse> {
    service
        .meta_store
        .delete_data_connection(ctx.tenant_id.as_str(), id.as_str())
        .await?;
    Ok(HttpResponse::NoContent().finish())
}

pub async fn delete_connection_type(
    service: web::Data<ApiService>,
    ctx: web::ReqData<ApiContext>,
    id: web::Path<String>,
) -> Result<HttpResponse, RestErrorResponse> {
    service
        .meta_store
        .delete_data_connection_type(ctx.tenant_id.as_str(), id.as_str())
        .await?;
    Ok(HttpResponse::NoContent().finish())
}

#[derive(Deserialize)]
pub struct BinaryDownloadQuery {
    pub path: String,
}

const BINARY_DOWNLOAD_FALLBACK_NAME: &str = "download";

/// validate_binary_path rejects download paths containing control characters.
///
/// A control character in the filename would only fail HTTP header validation
/// when the response is assembled, after the flight download ticket has
/// already been fetched; rejecting it up front turns that opaque 500 into a
/// 400 and keeps control characters away from the Content-Disposition header
/// even if the framework's header validation ever changes.
fn validate_binary_path(path: &str) -> Result<(), ValidationError> {
    if path.chars().any(char::is_control) {
        return Err(ValidationError::InvalidBinaryPath(
            "path contains control characters".to_string(),
        ));
    }
    Ok(())
}

/// content_disposition_value builds the Content-Disposition header for a
/// binary download from the requested path.
///
/// The filename is user-controlled, so the quoted fallback keeps only safe
/// ASCII: control characters, quotes, backslashes, and non-ASCII bytes would
/// break the quoted-string grammar. The RFC 5987 `filename*` parameter
/// carries the real percent-encoded name for clients that support it, and an
/// empty path segment falls back to "download".
fn content_disposition_value(path: &str) -> String {
    let segment = path.rsplit('/').next().unwrap_or_default();
    let name = if segment.is_empty() {
        BINARY_DOWNLOAD_FALLBACK_NAME
    } else {
        segment
    };

    let fallback: String = name
        .chars()
        .map(|c| {
            if c.is_ascii() && !c.is_ascii_control() && c != '"' && c != '\\' {
                c
            } else {
                '_'
            }
        })
        .collect();

    format!(
        "attachment; filename=\"{fallback}\"; filename*=UTF-8''{}",
        percent_encode_rfc5987(name)
    )
}

/// percent_encode_rfc5987 encodes a filename for the `filename*`
/// Content-Disposition parameter: every byte outside the RFC 5987 attr-char
/// set is encoded as uppercase hex, so the value can never contain the
/// delimiters of the header grammar.
fn percent_encode_rfc5987(value: &str) -> String {
    const ATTR_CHARS: &str = "!#$&+-.^_`|~";
    let mut encoded = String::with_capacity(value.len());
    for byte in value.as_bytes() {
        let ch = *byte as char;
        if ch.is_ascii_alphanumeric() || ATTR_CHARS.contains(ch) {
            encoded.push(ch);
        } else {
            encoded.push_str(&format!("%{byte:02X}"));
        }
    }
    encoded
}

pub async fn get_binary_data(
    service: web::Data<ApiService>,
    ctx: web::ReqData<ApiContext>,
    req: HttpRequest,
    id: web::Path<String>,
    query: web::Query<BinaryDownloadQuery>,
) -> Result<HttpResponse, RestErrorResponse> {
    req.extensions_mut()
        .insert(super::access_log::AuditQuery(query.path.clone()));
    validate_binary_path(query.path.as_str())?;
    let flight = flight_service_by_connection(service.as_ref(), ctx.tenant_id.as_str(), id.as_str()).await?;

    let batch_stream = service
        .flight_client(flight.resource.internal_url.as_str())
        .await
        .download_binary(&ctx.flight_context(), &id, &query.path)
        .await?;

    let body_stream = batch_stream.map(|result| match result {
        Ok(batch) => {
            let array = batch
                .column_by_name("data")
                .ok_or_else(|| actix_web::error::ErrorInternalServerError("missing 'data' column in response"))?;
            let binary_array = array.as_binary::<i32>();
            let mut data = Vec::new();
            for i in 0..binary_array.len() {
                data.extend_from_slice(binary_array.value(i));
            }
            Ok(web::Bytes::from(data))
        },
        Err(e) => {
            error!(error = %e, "error reading binary stream from flight service");
            Err(actix_web::error::ErrorInternalServerError("binary stream read failed"))
        },
    });

    Ok(HttpResponse::Ok()
        .content_type("application/octet-stream")
        .insert_header(("Content-Disposition", content_disposition_value(query.path.as_str())))
        .streaming(body_stream))
}

pub async fn create_flight_service(
    service: web::Data<ApiService>,
    ctx: web::ReqData<ApiContext>,
    body: web::Json<FlightService>,
) -> Result<HttpResponse, RestErrorResponse> {
    let api_service = service.as_ref();
    let mut flight = body.into_inner();

    if flight.namespace != ctx.tenant_id {
        return Err(ValidationError::FlightServiceNamespaceMismatch.into());
    }

    // Restrict discovery to the Service derived from the registration's name
    // and namespace before contacting internal_url.
    if let Err(message) = flight.validate_internal_url() {
        return Err(ValidationError::InvalidFlightServiceUrl(message).into());
    }

    let flight_services = service.meta_store.get_all_flight_services().await?;
    if let Some(existing) = flight_services
        .items
        .iter()
        .find(|existing| existing.resource.name == flight.name && existing.resource.namespace == flight.namespace)
    {
        if existing.resource.internal_url == flight.internal_url
            && existing.resource.external_url == flight.external_url
        {
            api_service.admit_flight_client(flight.internal_url.as_str()).await;
            audit_data_connection_types(api_service).await?;
            return Ok(HttpResponse::Created().json(existing));
        }
        return Err(commons::api::errors::MetaStoreError::Conflict(format!(
            "flight service '{}' already exists in namespace '{}' with a different URL",
            flight.name, flight.namespace
        ))
        .into());
    }

    let connectors = service
        .flight_client(&flight.internal_url)
        .await
        .get_supported_connectors(&ctx.flight_context())
        .await?;

    let connectors_names = connectors.iter().map(|c| c.name.clone()).collect::<Vec<_>>();

    let existent_connectors = flight_services
        .items
        .iter()
        .flat_map(|fs| fs.resource.supported_connectors.clone())
        .collect::<HashSet<_>>();

    let intersection = connectors_names
        .iter()
        .filter(|fs| existent_connectors.contains(&fs.to_string()))
        .collect::<Vec<_>>();

    if !intersection.is_empty() {
        return Err(
            ValidationError::ConnectorsAlreadyExists(format!("connectors already exists: {:?}", intersection)).into(),
        );
    }

    flight.connector_capabilities = connectors
        .iter()
        .map(|c| (c.name.clone(), c.supported_formats.clone()))
        .collect();
    flight.supported_connectors = connectors.into_iter().map(|c| c.name).collect();

    let res = match api_service.meta_store.create_flight_service(&flight).await {
        Ok(resource) => resource,
        Err(error @ commons::api::errors::MetaStoreError::Conflict(_)) => {
            // Another registration request may have inserted this same
            // service after the initial list. Treat only that exact retry as
            // idempotent; connector-name and identity conflicts remain errors.
            let current = api_service.meta_store.get_all_flight_services().await?;
            if let Some(existing) = current.items.into_iter().find(|existing| {
                existing.resource.name == flight.name
                    && existing.resource.namespace == flight.namespace
                    && existing.resource.internal_url == flight.internal_url
                    && existing.resource.external_url == flight.external_url
            }) {
                existing
            } else {
                return Err(error.into());
            }
        },
        Err(error) => return Err(error.into()),
    };

    // A service is live at this URL now: clear any eviction tombstone left
    // by an earlier removal so the client is cached again.
    api_service.admit_flight_client(flight.internal_url.as_str()).await;

    audit_data_connection_types(api_service).await?;
    Ok(HttpResponse::Created().json(res))
}

pub async fn delete_flight_service(
    service: web::Data<ApiService>,
    parts: web::Path<String>,
) -> Result<HttpResponse, RestErrorResponse> {
    let id = parts.into_inner();
    let deleted = service.meta_store.delete_flight_service(&id).await?;
    service
        .evict_flight_client(deleted.resource.internal_url.as_str())
        .await;
    audit_data_connection_types(service.as_ref()).await?;

    Ok(HttpResponse::NoContent().finish())
}

#[derive(Deserialize)]
pub struct DeleteFlightServiceQuery {
    pub name: String,
}

pub async fn delete_flight_service_by_name(
    service: web::Data<ApiService>,
    ctx: web::ReqData<ApiContext>,
    query: web::Query<DeleteFlightServiceQuery>,
) -> Result<HttpResponse, RestErrorResponse> {
    // The lookup is scoped to the authenticated tenant: kube-rbac-proxy
    // authorized this delete for the namespace carried in the x-tenant-id
    // header, so the request must not be able to reach flight services
    // registered in another namespace.
    let flights = service.meta_store.get_all_flight_services().await?;
    if let Some(flight) = flights
        .items
        .into_iter()
        .find(|flight| flight.resource.name == query.name && flight.resource.namespace == ctx.tenant_id)
    {
        let deleted = service.meta_store.delete_flight_service(&flight.metadata.id).await?;
        service
            .evict_flight_client(deleted.resource.internal_url.as_str())
            .await;
    }
    // The audit also runs on the idempotent no-op path: a delete that
    // committed but whose audit failed must complete that audit on retry,
    // or connection types keep describing the removed service.
    audit_data_connection_types(service.as_ref()).await?;
    Ok(HttpResponse::NoContent().finish())
}

pub async fn patch_flight_service(
    service: web::Data<ApiService>,
    ctx: web::ReqData<ApiContext>,
    id: web::Path<String>,
    body: web::Json<serde_json::Value>,
) -> Result<HttpResponse, RestErrorResponse> {
    let id = id.into_inner();
    let patch = body.into_inner();
    let tenant_id = ctx.tenant_id.clone();

    // update_fn runs inside the store transaction on the locked row, so the
    // URL it records is the one this update actually replaces, even when a
    // concurrent update changed it since this request started.
    let replaced_url = Arc::new(std::sync::Mutex::new(None::<String>));

    let update_fn = Arc::new({
        let replaced_url = replaced_url.clone();
        move |service: FlightService| {
            if service.namespace != tenant_id {
                return Err(commons::api::errors::MetaStoreError::ResourceNotFound(
                    "Flight service not found".to_string(),
                ));
            }
            let original_name = service.name.clone();
            let original_namespace = service.namespace.clone();
            *replaced_url.lock().unwrap() = Some(service.internal_url.clone());
            let mut value = serde_json::to_value(&service)
                .map_err(|e| commons::api::errors::MetaStoreError::Serialization(e.to_string()))?;
            json_patch::merge(&mut value, &patch);
            let service: FlightService = serde_json::from_value(value)
                .map_err(|e| commons::api::errors::MetaStoreError::Deserialization(e.to_string()))?;
            if service.name != original_name || service.namespace != original_namespace {
                return Err(commons::api::errors::MetaStoreError::Validation(
                    "Flight service name and namespace are immutable".to_string(),
                ));
            }
            // The patched URL must stay on the derived Service host; a merge
            // patch that re-homes internal_url to another host is rejected
            // before the row is persisted (CWE-522).
            service
                .validate_internal_url()
                .map_err(commons::api::errors::MetaStoreError::Validation)?;
            Ok(service)
        }
    });

    let updated = service.meta_store.update_flight_service(&id, update_fn).await?;

    let new_url = updated.resource.internal_url.as_str();
    let replaced_url = replaced_url.lock().unwrap().take();
    if let Some(old_url) = replaced_url
        && old_url != new_url
    {
        service.evict_flight_client(old_url.as_str()).await;
    }
    // The patched service is live at this URL: clear any tombstone so the
    // client is cached again (covers re-homing back to a previously evicted
    // URL).
    service.admit_flight_client(new_url).await;

    audit_data_connection_types(service.as_ref()).await?;

    Ok(HttpResponse::NoContent().finish())
}

pub async fn check_existent_connection(
    service: web::Data<ApiService>,
    ctx: web::ReqData<ApiContext>,
    id: web::Path<String>,
) -> Result<HttpResponse, RestErrorResponse> {
    let connection_id = id.into_inner();

    audit_data_connection(service.as_ref(), &ctx.flight_context(), connection_id.as_str()).await?;

    Ok(HttpResponse::NoContent().finish())
}

pub async fn test_credentials(
    service: web::Data<ApiService>,
    ctx: web::ReqData<ApiContext>,
    body: web::Json<TestCredentials>,
) -> Result<HttpResponse, RestErrorResponse> {
    let dct = service
        .meta_store
        .get_data_connection_type(ctx.tenant_id.as_str(), &body.data_connection_type_id)
        .await?;

    let flight = service
        .meta_store
        .get_flight_service_by_connector(&dct.resource.provider)
        .await?;

    service
        .flight_client(flight.resource.internal_url.as_str())
        .await
        .test_credentials(&ctx.flight_context(), &body)
        .await
        .map_err(|e| ValidationError::ConnectionCheckFailed(e.message().to_string()))?;

    Ok(HttpResponse::NoContent().finish())
}

pub async fn export_connection(
    service: web::Data<ApiService>,
    ctx: web::ReqData<ApiContext>,
    parts: web::Path<(String, String)>,
) -> Result<HttpResponse, RestErrorResponse> {
    let (id, secret_name) = parts.into_inner();

    let connection = service
        .meta_store
        .get_data_connection(ctx.tenant_id.as_str(), id.as_str())
        .await?;

    if connection.resource.credentials_ref.secret.is_empty() {
        return Err(ValidationError::InvalidSecret.into());
    }

    authorize_secret_ref(
        service.as_ref(),
        &ctx,
        connection.resource.credentials_ref.secret.as_str(),
    )
    .await?;

    let mut props = HashMap::new();

    // Export the credentials into the new secret
    let existing_secret = service
        .secret_store
        .get_secret(&ctx.tenant_id, connection.resource.credentials_ref.secret.as_str())
        .await?;
    for (key, value) in existing_secret.properties.iter() {
        props.insert(key.to_string(), value.to_string());
    }

    props.insert("data_connection.id".to_string(), connection.metadata.id.to_string());
    props.insert(
        "data_connection_type.id".to_string(),
        connection.resource.data_connection_type_id.clone(),
    );
    props.insert("data_connection.name".to_string(), connection.resource.name.clone());
    props.insert(
        "data_connection.format".to_string(),
        connection.resource.format.to_string(),
    );
    for (key, value) in connection.resource.properties.iter() {
        props.insert(format!("data_connection.properties.{}", key), value.to_string());
    }

    let secret = Secret {
        name: secret_name,
        namespace: ctx.tenant_id.clone(),
        properties: props,
        labels: Some(default_secret_labels()),
        annotations: None,
    };

    service.secret_store.create_secret(&secret, true).await?;

    Ok(HttpResponse::NoContent().finish())
}

pub async fn not_found() -> Result<HttpResponse, RestErrorResponse> {
    Err(EndpointError::PathNotFound.into())
}

async fn flight_service_by_connection(
    service: &ApiService,
    tenant_id: &str,
    data_connection_id: &str,
) -> Result<FlightServiceResource, MetaStoreError> {
    let dc = service
        .meta_store
        .get_data_connection(tenant_id, data_connection_id)
        .await?;

    let dct = service
        .meta_store
        .get_data_connection_type(tenant_id, &dc.resource.data_connection_type_id)
        .await?;

    service
        .meta_store
        .get_flight_service_by_connector(&dct.resource.provider)
        .await
}

// ------------------------------------------------------------
// Tests
// ------------------------------------------------------------

#[cfg(test)]
mod tests {
    use actix_web::{App, middleware, test, web};
    use commons::api::ResourceList;
    use commons::api::connection_types::DataConnectionTypeResource;
    use commons::api::connections::CredentialsRef;
    use commons::api::connections::DataConnectionResource;
    use commons::api::connections::DataConnectionStatus;
    use commons::api::errors::SecretStoreError;
    use commons::api::secret::Secret;
    use commons::api::storage::MetaStore;
    use commons::api::storage::MetaStoreReader;
    use commons::api::storage::SecretStore;
    use std::collections::HashMap;
    use std::sync::{Mutex, RwLock};

    use super::*;
    use crate::rest::API_VERSION;
    use crate::rest::errors::{json_config, query_config};
    use crate::rest::middleware::{trace_request, validate_headers};

    fn api_path(path: &str) -> String {
        format!("/api/{API_VERSION}/data{path}")
    }

    /// deleted_flight_services records by-name unregister calls so tests can
    /// assert which tenant's delete actually removed a row. audit_runs counts
    /// get_all_data_connection_types calls, which the connection-type audit
    /// always issues, so tests can assert the audit ran.
    #[derive(Default)]
    struct StubMetaStore {
        deleted_flight_services: Mutex<Vec<String>>,
        audit_runs: Mutex<u32>,
    }

    impl StubMetaStore {
        fn deleted_flight_services(&self) -> Vec<String> {
            self.deleted_flight_services.lock().unwrap().clone()
        }

        fn audit_runs(&self) -> u32 {
            *self.audit_runs.lock().unwrap()
        }

        fn tenant_flight_service(&self) -> commons::api::flight_discovery::FlightServiceResource {
            commons::api::flight_discovery::FlightServiceResource {
                metadata: commons::api::ResourceMetadata {
                    id: "fs-2".to_string(),
                    tenant_id: None,
                    created_at: "2026-01-01T00:00:00Z".to_string(),
                    updated_at: "2026-01-01T00:00:00Z".to_string(),
                },
                resource: commons::api::flight_discovery::FlightService {
                    name: "flight-2".to_string(),
                    namespace: "test-tenant".to_string(),
                    external_url: "https://dch-flight-2.test-tenant.svc:8443".to_string(),
                    internal_url: "https://dch-flight-2.test-tenant.svc:8443".to_string(),
                    supported_connectors: vec![],
                    connector_capabilities: Default::default(),
                    status: Default::default(),
                },
            }
        }
    }

    #[async_trait::async_trait]
    impl MetaStoreReader for StubMetaStore {
        async fn get_data_connections(
            &self,
            _t: &str,
        ) -> Result<ResourceList<DataConnectionResource>, commons::api::errors::MetaStoreError> {
            Ok(ResourceList {
                total_count: 0,
                items: vec![],
            })
        }

        async fn get_data_connection(
            &self,
            tenant_id: &str,
            uid: &str,
        ) -> Result<DataConnectionResource, commons::api::errors::MetaStoreError> {
            if tenant_id == "test-tenant" && uid == "conn-1" {
                Ok(DataConnectionResource {
                    metadata: commons::api::ResourceMetadata {
                        id: "conn-1".to_string(),
                        tenant_id: Some("test-tenant".to_string()),
                        created_at: "2026-01-01T00:00:00Z".to_string(),
                        updated_at: "2026-01-01T00:00:00Z".to_string(),
                    },
                    resource: DataConnection {
                        name: "my-pg".to_string(),
                        description: None,
                        data_connection_type_id: "ct-1".to_string(),
                        format: commons::api::connections::DataFormat::Tabular,
                        credentials_ref: CredentialsRef {
                            secret: "my-pg-creds".to_string(),
                        },
                        properties: HashMap::from([
                            ("host".to_string(), "localhost".to_string()),
                            ("port".to_string(), "5432".to_string()),
                        ]),
                    },
                    status: Default::default(),
                })
            } else {
                Err(commons::api::errors::MetaStoreError::ResourceNotFound(format!(
                    "Data connection '{uid}' not found"
                )))
            }
        }

        async fn get_data_connection_types(
            &self,
            _t: &str,
        ) -> Result<ResourceList<DataConnectionTypeResource>, commons::api::errors::MetaStoreError> {
            Ok(ResourceList {
                total_count: 0,
                items: vec![],
            })
        }

        async fn get_data_connection_type(
            &self,
            tenant_id: &str,
            uid: &str,
        ) -> Result<DataConnectionTypeResource, commons::api::errors::MetaStoreError> {
            if tenant_id == "test-tenant" && matches!(uid, "ct-1" | "ct-disabled") {
                let (name, provider) = if uid == "ct-disabled" {
                    ("SQLite", "sqlite")
                } else {
                    ("PostgreSQL", "postgres")
                };
                Ok(DataConnectionTypeResource {
                    metadata: commons::api::ResourceMetadata {
                        id: uid.to_string(),
                        tenant_id: Some("test-tenant".to_string()),
                        created_at: "2026-01-01T00:00:00Z".to_string(),
                        updated_at: "2026-01-01T00:00:00Z".to_string(),
                    },
                    resource: DataConnectionType {
                        name: name.to_string(),
                        label: None,
                        provider: provider.to_string(),
                        description: Some(format!("{name} database connection")),
                        credentials_fields: vec![],
                        tags: None,
                    },
                    status: Default::default(),
                })
            } else {
                Err(commons::api::errors::MetaStoreError::ResourceNotFound(format!(
                    "Data connection type '{uid}' not found"
                )))
            }
        }
    }

    #[async_trait::async_trait]
    impl commons::api::storage::FlightDiscoveryStore for StubMetaStore {
        async fn create_flight_service(
            &self,
            flight_service: &commons::api::flight_discovery::FlightService,
        ) -> Result<commons::api::flight_discovery::FlightServiceResource, commons::api::errors::MetaStoreError>
        {
            Ok(commons::api::flight_discovery::FlightServiceResource {
                metadata: commons::api::ResourceMetadata {
                    id: "fs-1".to_string(),
                    tenant_id: None,
                    created_at: "2026-01-01T00:00:00Z".to_string(),
                    updated_at: "2026-01-01T00:00:00Z".to_string(),
                },
                resource: flight_service.clone(),
            })
        }
        async fn get_all_flight_services(
            &self,
        ) -> Result<
            commons::api::ResourceList<commons::api::flight_discovery::FlightServiceResource>,
            commons::api::errors::MetaStoreError,
        > {
            Ok(commons::api::ResourceList {
                total_count: 1,
                items: vec![self.tenant_flight_service()],
            })
        }
        async fn get_flight_service_by_connector(
            &self,
            connector: &str,
        ) -> Result<commons::api::flight_discovery::FlightServiceResource, commons::api::errors::MetaStoreError>
        {
            Err(commons::api::errors::MetaStoreError::ResourceNotFound(format!(
                "flight service for connector '{connector}' not found"
            )))
        }
        async fn get_flight_service(
            &self,
            id: &str,
        ) -> Result<commons::api::flight_discovery::FlightServiceResource, commons::api::errors::MetaStoreError>
        {
            if id == "fs-1" {
                Ok(commons::api::flight_discovery::FlightServiceResource {
                    metadata: commons::api::ResourceMetadata {
                        id: "fs-1".to_string(),
                        tenant_id: None,
                        created_at: "2026-01-01T00:00:00Z".to_string(),
                        updated_at: "2026-01-01T00:00:00Z".to_string(),
                    },
                    resource: commons::api::flight_discovery::FlightService {
                        name: "flight-1".to_string(),
                        namespace: "test-tenant".to_string(),
                        external_url: "https://dch-flight-1.test-tenant.svc:8443".to_string(),
                        internal_url: "https://dch-flight-1.test-tenant.svc:8443".to_string(),
                        supported_connectors: vec![],
                        connector_capabilities: Default::default(),
                        status: Default::default(),
                    },
                })
            } else if id == "fs-foreign" {
                let mut resource = self.tenant_flight_service();
                resource.resource.namespace = "other-tenant".to_string();
                resource.resource.external_url = "https://dch-flight-1.other-tenant.svc:8443".to_string();
                resource.resource.internal_url = resource.resource.external_url.clone();
                Ok(resource)
            } else {
                Err(commons::api::errors::MetaStoreError::ResourceNotFound(format!(
                    "flight service '{id}' not found"
                )))
            }
        }
        async fn update_flight_service(
            &self,
            id: &str,
            update_fn: std::sync::Arc<
                dyn Fn(
                        commons::api::flight_discovery::FlightService,
                    )
                        -> Result<commons::api::flight_discovery::FlightService, commons::api::errors::MetaStoreError>
                    + Send
                    + Sync,
            >,
        ) -> Result<commons::api::flight_discovery::FlightServiceResource, commons::api::errors::MetaStoreError>
        {
            let mut resource = self.get_flight_service(id).await?;
            resource.resource = update_fn(resource.resource)?;
            Ok(resource)
        }
        async fn delete_flight_service(
            &self,
            id: &str,
        ) -> Result<commons::api::flight_discovery::FlightServiceResource, commons::api::errors::MetaStoreError>
        {
            if id == "fs-2" {
                self.deleted_flight_services.lock().unwrap().push(id.to_string());
                return Ok(self.tenant_flight_service());
            }
            self.get_flight_service(id).await
        }
    }

    #[async_trait::async_trait]
    impl MetaStore for StubMetaStore {
        async fn create_data_connection(
            &self,
            tenant_id: &str,
            data_connection: &DataConnection,
        ) -> Result<DataConnectionResource, commons::api::errors::MetaStoreError> {
            if !matches!(data_connection.data_connection_type_id.as_str(), "ct-1" | "ct-disabled") {
                return Err(commons::api::errors::MetaStoreError::UnprocessableEntity(format!(
                    "connection type '{}' not found",
                    data_connection.data_connection_type_id
                )));
            }
            Ok(DataConnectionResource {
                metadata: commons::api::ResourceMetadata {
                    id: "new-conn".to_string(),
                    tenant_id: Some(tenant_id.to_string()),
                    created_at: "2026-01-01T00:00:00Z".to_string(),
                    updated_at: "2026-01-01T00:00:00Z".to_string(),
                },
                resource: data_connection.clone(),
                status: Default::default(),
            })
        }

        async fn update_data_connection(
            &self,
            tenant_id: &str,
            uid: &str,
            update_fn: Arc<
                dyn Fn(DataConnection) -> Result<DataConnection, commons::api::errors::MetaStoreError> + Send + Sync,
            >,
        ) -> Result<DataConnectionResource, commons::api::errors::MetaStoreError> {
            if tenant_id == "test-tenant" && uid == "conn-1" {
                let existing = DataConnection {
                    name: "my-pg".to_string(),
                    description: Some("Primary PostgreSQL".to_string()),
                    data_connection_type_id: "ct-1".to_string(),
                    format: commons::api::connections::DataFormat::Tabular,
                    credentials_ref: CredentialsRef::default(),
                    properties: std::collections::HashMap::new(),
                };
                let updated = update_fn(existing)?;
                if updated.data_connection_type_id != "ct-1" {
                    return Err(commons::api::errors::MetaStoreError::UnprocessableEntity(format!(
                        "connection type '{}' not found",
                        updated.data_connection_type_id
                    )));
                }
                Ok(DataConnectionResource {
                    metadata: commons::api::ResourceMetadata {
                        id: "conn-1".to_string(),
                        tenant_id: Some("test-tenant".to_string()),
                        created_at: "2026-01-01T00:00:00Z".to_string(),
                        updated_at: "2026-01-02T00:00:00Z".to_string(),
                    },
                    resource: updated,
                    status: Default::default(),
                })
            } else {
                Err(commons::api::errors::MetaStoreError::ResourceNotFound(format!(
                    "Data connection '{uid}' not found"
                )))
            }
        }

        async fn delete_data_connection(
            &self,
            tenant_id: &str,
            uid: &str,
        ) -> Result<(), commons::api::errors::MetaStoreError> {
            if tenant_id == "test-tenant" && uid == "conn-1" {
                Ok(())
            } else {
                Err(commons::api::errors::MetaStoreError::ResourceNotFound(format!(
                    "Data connection '{uid}' not found"
                )))
            }
        }

        async fn update_data_connection_status(
            &self,
            _tenant_id: &str,
            _uid: &str,
            _update_fn: Arc<
                dyn Fn(DataConnectionStatus) -> Result<DataConnectionStatus, commons::api::errors::MetaStoreError>
                    + Send
                    + Sync,
            >,
        ) -> Result<DataConnectionResource, commons::api::errors::MetaStoreError> {
            unimplemented!()
        }

        async fn get_all_data_connection_types(
            &self,
        ) -> Result<ResourceList<DataConnectionTypeResource>, commons::api::errors::MetaStoreError> {
            *self.audit_runs.lock().unwrap() += 1;
            Ok(ResourceList {
                total_count: 0,
                items: vec![],
            })
        }

        async fn create_data_connection_type(
            &self,
            tenant_id: &str,
            data_connection_type: &DataConnectionType,
        ) -> Result<DataConnectionTypeResource, commons::api::errors::MetaStoreError> {
            Ok(DataConnectionTypeResource {
                metadata: commons::api::ResourceMetadata {
                    id: "new-ct".to_string(),
                    tenant_id: Some(tenant_id.to_string()),
                    created_at: "2026-01-01T00:00:00Z".to_string(),
                    updated_at: "2026-01-01T00:00:00Z".to_string(),
                },
                resource: data_connection_type.clone(),
                status: Default::default(),
            })
        }

        async fn update_data_connection_type(
            &self,
            tenant_id: &str,
            uid: &str,
            update_fn: Arc<
                dyn Fn(DataConnectionType) -> Result<DataConnectionType, commons::api::errors::MetaStoreError>
                    + Send
                    + Sync,
            >,
        ) -> Result<DataConnectionTypeResource, commons::api::errors::MetaStoreError> {
            if tenant_id == "test-tenant" && uid == "ct-1" {
                let existing = DataConnectionType {
                    name: "PostgreSQL".to_string(),
                    label: Some("PostgreSQL Database".to_string()),
                    provider: "postgres".to_string(),
                    description: Some("PostgreSQL database connection".to_string()),
                    credentials_fields: vec![],
                    tags: Some(vec!["domain: database".to_string()]),
                };
                let updated = update_fn(existing)?;
                Ok(DataConnectionTypeResource {
                    metadata: commons::api::ResourceMetadata {
                        id: "ct-1".to_string(),
                        tenant_id: Some("test-tenant".to_string()),
                        created_at: "2026-01-01T00:00:00Z".to_string(),
                        updated_at: "2026-01-02T00:00:00Z".to_string(),
                    },
                    resource: updated,
                    status: Default::default(),
                })
            } else {
                Err(commons::api::errors::MetaStoreError::ResourceNotFound(format!(
                    "Data connection type '{uid}' not found"
                )))
            }
        }

        async fn update_data_connection_type_status(
            &self,
            uid: &str,
            update_fn: Arc<
                dyn Fn(
                        commons::api::connection_types::DataConnectionTypeStatus,
                    ) -> Result<
                        commons::api::connection_types::DataConnectionTypeStatus,
                        commons::api::errors::MetaStoreError,
                    > + Send
                    + Sync,
            >,
        ) -> Result<commons::api::connection_types::DataConnectionTypeResource, commons::api::errors::MetaStoreError>
        {
            let (metadata, resource, current_status) =
                if let Ok(dct) = self.get_data_connection_type("test-tenant", uid).await {
                    (dct.metadata, dct.resource, dct.status)
                } else {
                    (
                        commons::api::ResourceMetadata {
                            id: uid.to_string(),
                            tenant_id: Some("test-tenant".to_string()),
                            created_at: "2026-01-01T00:00:00Z".to_string(),
                            updated_at: "2026-01-01T00:00:00Z".to_string(),
                        },
                        DataConnectionType {
                            name: String::new(),
                            label: None,
                            provider: String::new(),
                            description: None,
                            credentials_fields: vec![],
                            tags: None,
                        },
                        Default::default(),
                    )
                };
            let status = update_fn(current_status)?;
            Ok(DataConnectionTypeResource {
                metadata,
                resource,
                status,
            })
        }

        async fn delete_data_connection_type(
            &self,
            tenant_id: &str,
            uid: &str,
        ) -> Result<(), commons::api::errors::MetaStoreError> {
            match (tenant_id, uid) {
                ("test-tenant", "ct-1") => Ok(()),
                // Stands in for a type the real store finds is still referenced.
                ("test-tenant", "ct-in-use") => Err(commons::api::errors::MetaStoreError::Conflict(format!(
                    "cannot delete connection type '{uid}': 2 connections still reference it; \
                     delete the connections first"
                ))),
                _ => Err(commons::api::errors::MetaStoreError::ResourceNotFound(format!(
                    "Data connection type '{uid}' not found"
                ))),
            }
        }
    }

    struct StubSecretStore {
        secrets: RwLock<HashMap<String, Secret>>,
    }

    impl StubSecretStore {
        fn new() -> Self {
            let mut secrets = HashMap::new();
            secrets.insert(
                "test-tenant/my-pg-creds".to_string(),
                Secret {
                    name: "my-pg-creds".to_string(),
                    namespace: "test-tenant".to_string(),
                    properties: HashMap::from([
                        ("username".to_string(), "pg_user".to_string()),
                        ("password".to_string(), "pg_pass".to_string()),
                    ]),
                    labels: None,
                    annotations: None,
                },
            );
            Self {
                secrets: RwLock::new(secrets),
            }
        }
    }

    #[async_trait::async_trait]
    impl SecretStore for StubSecretStore {
        async fn get_secret(&self, namespace: &str, name: &str) -> Result<Secret, SecretStoreError> {
            let secrets = self.secrets.read().unwrap();
            secrets
                .get(&format!("{namespace}/{name}"))
                .cloned()
                .ok_or(SecretStoreError::SecretNotFound(format!("{namespace}/{name}")))
        }
        async fn create_secret(&self, secret: &Secret, _overwrite: bool) -> Result<(), SecretStoreError> {
            let mut secrets = self.secrets.write().unwrap();
            secrets.insert(format!("{}/{}", secret.namespace, secret.name), secret.clone());
            Ok(())
        }
        async fn delete_secret(&self, _n: &str, _k: &str) -> Result<(), SecretStoreError> {
            unimplemented!()
        }
        async fn set_secret_labels(
            &self,
            _n: &str,
            _k: &str,
            _l: HashMap<String, String>,
        ) -> Result<(), SecretStoreError> {
            unimplemented!()
        }
    }

    fn test_service() -> web::Data<ApiService> {
        web::Data::new(ApiService::new(
            Arc::new(StubMetaStore::default()),
            Arc::new(StubSecretStore::new()),
            None,
            None,
        ))
    }

    struct StubAuthorizer {
        result: Result<(), kube_utils::auth::AuthError>,
        seen_identity: RwLock<Option<kube_utils::auth::AuthInfo>>,
    }

    impl StubAuthorizer {
        fn allowing() -> Self {
            Self {
                result: Ok(()),
                seen_identity: RwLock::new(None),
            }
        }

        fn denying() -> Self {
            Self {
                result: Err(kube_utils::auth::AuthError::Forbidden(
                    "access denied for secret my-pg-creds in namespace test-tenant".to_string(),
                )),
                seen_identity: RwLock::new(None),
            }
        }

        fn seen_identity(&self) -> Option<kube_utils::auth::AuthInfo> {
            self.seen_identity.read().unwrap().clone()
        }
    }

    #[async_trait::async_trait]
    impl crate::auth::RequestAuthorizer for StubAuthorizer {
        async fn check_secret_access(
            &self,
            identity: &kube_utils::auth::AuthInfo,
            _tenant_id: &str,
            _secret_name: &str,
        ) -> Result<(), kube_utils::auth::AuthError> {
            *self.seen_identity.write().unwrap() = Some(identity.clone());
            self.result.clone()
        }
    }

    fn test_service_with_authorizer(authorizer: Arc<StubAuthorizer>) -> web::Data<ApiService> {
        web::Data::new(
            ApiService::new(
                Arc::new(StubMetaStore::default()),
                Arc::new(StubSecretStore::new()),
                None,
                None,
            )
            .with_authorizer(authorizer),
        )
    }

    fn test_app_config(cfg: &mut web::ServiceConfig) {
        cfg.service(
            web::scope(&format!("/api/{API_VERSION}/data"))
                .wrap(middleware::from_fn(validate_headers))
                .wrap(middleware::from_fn(trace_request))
                .route("/connections", web::get().to(list_connections))
                .route("/connections", web::post().to(create_connection))
                .route("/connections/{id}", web::get().to(get_connection))
                .route("/connections/{id}", web::patch().to(patch_connection))
                .route("/connections/{id}", web::delete().to(delete_connection))
                .route("/connection-types", web::get().to(list_connection_types))
                .route("/connection-types", web::post().to(create_connection_type))
                .route("/connection-types/{id}", web::get().to(get_connection_type))
                .route("/connection-types/{id}", web::patch().to(patch_connection_type))
                .route("/connection-types/{id}", web::delete().to(delete_connection_type))
                .route("/connections/{id}/binary", web::get().to(get_binary_data))
                .route(
                    "/connections/{id}/exports/secrets/{secret_name}",
                    web::put().to(export_connection),
                )
                .default_service(web::route().to(not_found)),
        );
    }

    #[actix_web::test]
    async fn test_health() {
        let app = test::init_service(App::new().route("/health", web::get().to(health))).await;
        let req = test::TestRequest::get().uri("/health").to_request();
        let resp = test::call_service(&app, req).await;

        assert_eq!(resp.status(), 200);
    }

    #[actix_web::test]
    async fn test_export_connection_denied_returns_403() {
        let app = test::init_service(
            App::new()
                .app_data(test_service_with_authorizer(Arc::new(StubAuthorizer::denying())))
                .configure(test_app_config),
        )
        .await;
        let req = test::TestRequest::put()
            .uri(&api_path("/connections/conn-1/exports/secrets/exported-secret"))
            .insert_header(("x-tenant-id", "test-tenant"))
            .insert_header(("x-remote-user", "some-user"))
            .to_request();
        let resp = test::call_service(&app, req).await;

        assert_eq!(resp.status(), 403);
        // The denial message names the secret and namespace so the caller can
        // tell which reference was rejected; it must reach the response body.
        let body: serde_json::Value = test::read_body_json(resp).await;
        assert_eq!(body["code"], "forbidden");
        assert_eq!(
            body["message"],
            "access denied for secret my-pg-creds in namespace test-tenant"
        );
    }

    #[actix_web::test]
    async fn test_export_connection_allowed_creates_secret() {
        let svc = test_service_with_authorizer(Arc::new(StubAuthorizer::allowing()));
        let app = test::init_service(App::new().app_data(svc.clone()).configure(test_app_config)).await;
        let req = test::TestRequest::put()
            .uri(&api_path("/connections/conn-1/exports/secrets/exported-secret"))
            .insert_header(("x-tenant-id", "test-tenant"))
            .insert_header(("x-remote-user", "some-user"))
            .to_request();
        let resp = test::call_service(&app, req).await;

        assert_eq!(resp.status(), 204);
        let secret = svc
            .secret_store
            .get_secret("test-tenant", "exported-secret")
            .await
            .expect("exported secret should exist");
        assert_eq!(secret.properties["username"], "pg_user");
    }

    #[actix_web::test]
    async fn test_export_reviews_remote_groups() {
        // Regression test: a caller granted `get` on the source Secret only
        // through a group binding must be reviewed with its groups, so the
        // proxy-injected x-remote-groups header reaches the authorizer.
        let authorizer = Arc::new(StubAuthorizer::allowing());
        let app = test::init_service(
            App::new()
                .app_data(test_service_with_authorizer(authorizer.clone()))
                .configure(test_app_config),
        )
        .await;
        let req = test::TestRequest::put()
            .uri(&api_path("/connections/conn-1/exports/secrets/exported-secret"))
            .insert_header(("x-tenant-id", "test-tenant"))
            .insert_header(("x-remote-user", "alice"))
            .insert_header(("x-remote-groups", "secret-readers|system:authenticated"))
            .to_request();
        let resp = test::call_service(&app, req).await;

        assert_eq!(resp.status(), 204);
        assert_eq!(
            authorizer.seen_identity(),
            Some(kube_utils::auth::AuthInfo {
                username: "alice".to_string(),
                groups: vec!["secret-readers".to_string(), "system:authenticated".to_string()],
            })
        );
    }

    #[actix_web::test]
    async fn test_export_reviews_non_ascii_remote_groups() {
        // Regression test: kube-rbac-proxy writes group names as raw UTF-8.
        // A non-ASCII name must not drop the other groups in the header.
        let authorizer = Arc::new(StubAuthorizer::allowing());
        let app = test::init_service(
            App::new()
                .app_data(test_service_with_authorizer(authorizer.clone()))
                .configure(test_app_config),
        )
        .await;
        let groups = actix_web::http::header::HeaderValue::from_bytes("研发团队|secret-readers".as_bytes())
            .expect("obs-text bytes are a valid header value");
        let req = test::TestRequest::put()
            .uri(&api_path("/connections/conn-1/exports/secrets/exported-secret"))
            .insert_header(("x-tenant-id", "test-tenant"))
            .insert_header(("x-remote-user", "alice"))
            .insert_header(("x-remote-groups", groups))
            .to_request();
        let resp = test::call_service(&app, req).await;

        assert_eq!(resp.status(), 204);
        assert_eq!(
            authorizer.seen_identity(),
            Some(kube_utils::auth::AuthInfo {
                username: "alice".to_string(),
                groups: vec!["研发团队".to_string(), "secret-readers".to_string()],
            })
        );
    }

    #[actix_web::test]
    async fn test_export_without_remote_user_returns_401() {
        // Regression test: kube-rbac-proxy authenticates the caller and
        // strips the Authorization header, so a bearer token alone must not
        // identify the requester; only the proxy-injected x-remote-user does.
        let app = test::init_service(
            App::new()
                .app_data(test_service_with_authorizer(Arc::new(StubAuthorizer::allowing())))
                .configure(test_app_config),
        )
        .await;
        let req = test::TestRequest::put()
            .uri(&api_path("/connections/conn-1/exports/secrets/exported-secret"))
            .insert_header(("x-tenant-id", "test-tenant"))
            .insert_header(("authorization", "Bearer some-token"))
            .to_request();
        let resp = test::call_service(&app, req).await;

        assert_eq!(resp.status(), 401);
        let body: serde_json::Value = test::read_body_json(resp).await;
        assert_eq!(body["code"], "unauthenticated");
    }

    #[actix_web::test]
    async fn test_not_found() {
        let app = test::init_service(
            App::new()
                .configure(test_app_config)
                .default_service(web::route().to(not_found)),
        )
        .await;
        let req = test::TestRequest::get().uri("/anything").to_request();
        let resp = test::call_service(&app, req).await;

        assert_eq!(resp.status(), 404);
        let body: serde_json::Value = test::read_body_json(resp).await;
        assert_eq!(body["code"], "path_not_found");
        assert_eq!(body["message"], "Path not found");
    }

    #[actix_web::test]
    async fn test_list_connections() {
        let app = test::init_service(App::new().app_data(test_service()).configure(test_app_config)).await;
        let req = test::TestRequest::get()
            .uri(&api_path("/connections"))
            .insert_header(("x-tenant-id", "test-tenant"))
            .to_request();
        let resp = test::call_service(&app, req).await;

        assert_eq!(resp.status(), 200);
        let body: serde_json::Value = test::read_body_json(resp).await;
        assert_eq!(body["total_count"], 0);
        assert_eq!(body["items"], serde_json::json!([]));
    }

    #[actix_web::test]
    async fn test_get_connection() {
        let app = test::init_service(App::new().app_data(test_service()).configure(test_app_config)).await;
        let req = test::TestRequest::get()
            .uri(&api_path("/connections/conn-1"))
            .insert_header(("x-tenant-id", "test-tenant"))
            .to_request();
        let resp = test::call_service(&app, req).await;

        assert_eq!(resp.status(), 200);
        let body: serde_json::Value = test::read_body_json(resp).await;
        assert_eq!(body["metadata"]["id"], "conn-1");
        assert_eq!(body["resource"]["name"], "my-pg");
    }

    #[actix_web::test]
    async fn test_get_connection_not_found() {
        let app = test::init_service(App::new().app_data(test_service()).configure(test_app_config)).await;
        let req = test::TestRequest::get()
            .uri(&api_path("/connections/nonexistent"))
            .insert_header(("x-tenant-id", "test-tenant"))
            .to_request();
        let resp = test::call_service(&app, req).await;

        assert_eq!(resp.status(), 404);
        let body: serde_json::Value = test::read_body_json(resp).await;
        assert_eq!(body["code"], "not_found");
    }

    #[actix_web::test]
    async fn test_create_connection() {
        let app = test::init_service(
            App::new()
                .app_data(test_service())
                .app_data(json_config())
                .configure(test_app_config),
        )
        .await;
        let req = test::TestRequest::post()
            .uri(&api_path("/connections"))
            .insert_header(("x-tenant-id", "test-tenant"))
            .insert_header(("content-type", "application/json"))
            .set_json(serde_json::json!({
                "name": "my-pg",
                "data_connection_type_id": "ct-1",
                "format": "tabular",
                "credentials_ref": {
                    "secret": "my-pg-creds"
                },
                "properties": {}
            }))
            .to_request();
        let resp = test::call_service(&app, req).await;

        assert_eq!(resp.status(), 201);
        let body: serde_json::Value = test::read_body_json(resp).await;
        assert_eq!(body["metadata"]["id"], "new-conn");
        assert_eq!(body["metadata"]["tenant_id"], "test-tenant");
        assert_eq!(body["resource"]["name"], "my-pg");
    }

    #[actix_web::test]
    async fn test_create_connection_nonexistent_type() {
        let app = test::init_service(
            App::new()
                .app_data(test_service())
                .app_data(json_config())
                .configure(test_app_config),
        )
        .await;
        let req = test::TestRequest::post()
            .uri(&api_path("/connections"))
            .insert_header(("x-tenant-id", "test-tenant"))
            .insert_header(("content-type", "application/json"))
            .set_json(serde_json::json!({
                "name": "my-pg",
                "data_connection_type_id": "nonexistent-type-id",
                "format": "tabular",
                "credentials_ref": {
                    "secret": "my-pg-creds"
                },
                "properties": {}
            }))
            .to_request();
        let resp = test::call_service(&app, req).await;

        assert_eq!(resp.status(), 422);
        let body: serde_json::Value = test::read_body_json(resp).await;
        assert_eq!(body["code"], "unprocessable_entity");
    }

    #[actix_web::test]
    async fn test_patch_connection_replace_name() {
        let app = test::init_service(
            App::new()
                .app_data(test_service())
                .app_data(json_config())
                .configure(test_app_config),
        )
        .await;
        let req = test::TestRequest::patch()
            .uri(&api_path("/connections/conn-1"))
            .insert_header(("x-tenant-id", "test-tenant"))
            .set_json(serde_json::json!({"name": "renamed-pg"}))
            .to_request();
        let resp = test::call_service(&app, req).await;

        assert_eq!(resp.status(), 200);
        let body: serde_json::Value = test::read_body_json(resp).await;
        assert_eq!(body["metadata"]["id"], "conn-1");
        assert_eq!(body["resource"]["name"], "renamed-pg");
        assert_eq!(body["resource"]["data_connection_type_id"], "ct-1");
    }

    #[actix_web::test]
    async fn test_patch_connection_add_property() {
        let app = test::init_service(
            App::new()
                .app_data(test_service())
                .app_data(json_config())
                .configure(test_app_config),
        )
        .await;
        let req = test::TestRequest::patch()
            .uri(&api_path("/connections/conn-1"))
            .insert_header(("x-tenant-id", "test-tenant"))
            .set_json(serde_json::json!({"properties": {"host": "localhost"}}))
            .to_request();
        let resp = test::call_service(&app, req).await;

        assert_eq!(resp.status(), 200);
        let body: serde_json::Value = test::read_body_json(resp).await;
        assert_eq!(body["resource"]["properties"]["host"], "localhost");
    }

    #[actix_web::test]
    async fn test_create_connection_with_description() {
        let app = test::init_service(
            App::new()
                .app_data(test_service())
                .app_data(json_config())
                .configure(test_app_config),
        )
        .await;
        let req = test::TestRequest::post()
            .uri(&api_path("/connections"))
            .insert_header(("x-tenant-id", "test-tenant"))
            .set_json(serde_json::json!({
                "name": "my-pg",
                "description": "Sales warehouse",
                "data_connection_type_id": "ct-1",
                "format": "tabular",
                "credentials_ref": {
                    "secret": "my-pg-creds"
                },
                "properties": {}
            }))
            .to_request();
        let resp = test::call_service(&app, req).await;

        assert_eq!(resp.status(), 201);
        let body: serde_json::Value = test::read_body_json(resp).await;
        assert_eq!(body["resource"]["description"], "Sales warehouse");
    }

    async fn patch_conn_1(patch: serde_json::Value) -> serde_json::Value {
        let app = test::init_service(
            App::new()
                .app_data(test_service())
                .app_data(json_config())
                .configure(test_app_config),
        )
        .await;
        let req = test::TestRequest::patch()
            .uri(&api_path("/connections/conn-1"))
            .insert_header(("x-tenant-id", "test-tenant"))
            .set_json(patch)
            .to_request();
        let resp = test::call_service(&app, req).await;
        assert_eq!(resp.status(), 200);
        test::read_body_json(resp).await
    }

    #[actix_web::test]
    async fn test_patch_connection_replace_description() {
        let body = patch_conn_1(serde_json::json!({"description": "Reporting replica"})).await;
        assert_eq!(body["resource"]["description"], "Reporting replica");
    }

    #[actix_web::test]
    async fn test_patch_connection_preserves_description() {
        let body = patch_conn_1(serde_json::json!({"name": "renamed-pg"})).await;
        assert_eq!(body["resource"]["description"], "Primary PostgreSQL");
    }

    #[actix_web::test]
    async fn test_patch_connection_null_clears_description() {
        let body = patch_conn_1(serde_json::json!({"description": null})).await;
        assert!(body["resource"].get("description").is_none());
    }

    #[actix_web::test]
    async fn test_patch_connection_not_found() {
        let app = test::init_service(
            App::new()
                .app_data(test_service())
                .app_data(json_config())
                .configure(test_app_config),
        )
        .await;
        let req = test::TestRequest::patch()
            .uri(&api_path("/connections/nonexistent"))
            .insert_header(("x-tenant-id", "test-tenant"))
            .set_json(serde_json::json!({"name": "x"}))
            .to_request();
        let resp = test::call_service(&app, req).await;

        assert_eq!(resp.status(), 404);
        let body: serde_json::Value = test::read_body_json(resp).await;
        assert_eq!(body["code"], "not_found");
    }

    #[actix_web::test]
    async fn test_patch_connection_nonexistent_type() {
        let app = test::init_service(
            App::new()
                .app_data(test_service())
                .app_data(json_config())
                .configure(test_app_config),
        )
        .await;
        let req = test::TestRequest::patch()
            .uri(&api_path("/connections/conn-1"))
            .insert_header(("x-tenant-id", "test-tenant"))
            .set_json(serde_json::json!({"data_connection_type_id": "nonexistent-type-id"}))
            .to_request();
        let resp = test::call_service(&app, req).await;

        assert_eq!(resp.status(), 422);
        let body: serde_json::Value = test::read_body_json(resp).await;
        assert_eq!(body["code"], "unprocessable_entity");
    }

    #[actix_web::test]
    async fn test_delete_connection() {
        let app = test::init_service(App::new().app_data(test_service()).configure(test_app_config)).await;
        let req = test::TestRequest::delete()
            .uri(&api_path("/connections/conn-1"))
            .insert_header(("x-tenant-id", "test-tenant"))
            .to_request();
        let resp = test::call_service(&app, req).await;

        assert_eq!(resp.status(), 204);
    }

    #[actix_web::test]
    async fn test_delete_connection_not_found() {
        let app = test::init_service(App::new().app_data(test_service()).configure(test_app_config)).await;
        let req = test::TestRequest::delete()
            .uri(&api_path("/connections/nonexistent"))
            .insert_header(("x-tenant-id", "test-tenant"))
            .to_request();
        let resp = test::call_service(&app, req).await;

        assert_eq!(resp.status(), 404);
        let body: serde_json::Value = test::read_body_json(resp).await;
        assert_eq!(body["code"], "not_found");
    }

    #[actix_web::test]
    async fn test_get_connection_cross_tenant() {
        let app = test::init_service(App::new().app_data(test_service()).configure(test_app_config)).await;
        let req = test::TestRequest::get()
            .uri(&api_path("/connections/conn-1"))
            .insert_header(("x-tenant-id", "other-tenant"))
            .to_request();
        let resp = test::call_service(&app, req).await;

        assert_eq!(resp.status(), 404);
    }

    #[actix_web::test]
    async fn test_delete_connection_cross_tenant() {
        let app = test::init_service(App::new().app_data(test_service()).configure(test_app_config)).await;
        let req = test::TestRequest::delete()
            .uri(&api_path("/connections/conn-1"))
            .insert_header(("x-tenant-id", "other-tenant"))
            .to_request();
        let resp = test::call_service(&app, req).await;

        assert_eq!(resp.status(), 404);
    }

    #[actix_web::test]
    async fn test_delete_connection_type_cross_tenant() {
        let app = test::init_service(App::new().app_data(test_service()).configure(test_app_config)).await;
        let req = test::TestRequest::delete()
            .uri(&api_path("/connection-types/ct-1"))
            .insert_header(("x-tenant-id", "other-tenant"))
            .to_request();
        let resp = test::call_service(&app, req).await;

        assert_eq!(resp.status(), 404);
    }

    #[actix_web::test]
    async fn test_missing_tenant_header() {
        let app = test::init_service(App::new().app_data(test_service()).configure(test_app_config)).await;
        let req = test::TestRequest::get().uri(&api_path("/connections")).to_request();
        let resp = test::call_service(&app, req).await;

        assert_eq!(resp.status(), 400);
        let body: serde_json::Value = test::read_body_json(resp).await;
        assert_eq!(body["code"], "header_not_found");
    }

    #[actix_web::test]
    async fn test_list_connection_types() {
        let app = test::init_service(App::new().app_data(test_service()).configure(test_app_config)).await;
        let req = test::TestRequest::get()
            .uri(&api_path("/connection-types"))
            .insert_header(("x-tenant-id", "test-tenant"))
            .to_request();
        let resp = test::call_service(&app, req).await;

        assert_eq!(resp.status(), 200);
        let body: serde_json::Value = test::read_body_json(resp).await;
        assert_eq!(body["total_count"], 0);
        assert_eq!(body["items"], serde_json::json!([]));
    }

    #[actix_web::test]
    async fn test_create_connection_type() {
        let app = test::init_service(
            App::new()
                .app_data(test_service())
                .app_data(json_config())
                .configure(test_app_config),
        )
        .await;
        let req = test::TestRequest::post()
            .uri(&api_path("/connection-types"))
            .insert_header(("x-tenant-id", "test-tenant"))
            .insert_header(("content-type", "application/json"))
            .set_json(serde_json::json!({
                "name": "PostgreSQL",
                "provider": "postgres",
                "description": "PostgreSQL database connection",
                "credentials_fields": []
            }))
            .to_request();
        let resp = test::call_service(&app, req).await;

        assert_eq!(resp.status(), 201);
        let body: serde_json::Value = test::read_body_json(resp).await;
        assert_eq!(body["metadata"]["id"], "new-ct");
        assert_eq!(body["metadata"]["tenant_id"], "test-tenant");
        assert_eq!(body["resource"]["name"], "PostgreSQL");
        assert_eq!(body["resource"]["provider"], "postgres");
    }

    #[actix_web::test]
    async fn test_create_connection_type_with_tags() {
        let app = test::init_service(
            App::new()
                .app_data(test_service())
                .app_data(json_config())
                .configure(test_app_config),
        )
        .await;
        let req = test::TestRequest::post()
            .uri(&api_path("/connection-types"))
            .insert_header(("x-tenant-id", "test-tenant"))
            .insert_header(("content-type", "application/json"))
            .set_json(serde_json::json!({
                "name": "PostgreSQL",
                "provider": "postgres",
                "credentials_fields": [],
                "tags": ["domain: database", "engine: postgresql", "access: sql"]
            }))
            .to_request();
        let resp = test::call_service(&app, req).await;

        assert_eq!(resp.status(), 201);
        let body: serde_json::Value = test::read_body_json(resp).await;
        assert_eq!(body["resource"]["tags"][0], "domain: database");
        assert_eq!(body["resource"]["tags"][1], "engine: postgresql");
        assert_eq!(body["resource"]["tags"][2], "access: sql");
    }

    #[actix_web::test]
    async fn test_create_connection_type_with_label() {
        let app = test::init_service(
            App::new()
                .app_data(test_service())
                .app_data(json_config())
                .configure(test_app_config),
        )
        .await;
        let req = test::TestRequest::post()
            .uri(&api_path("/connection-types"))
            .insert_header(("x-tenant-id", "test-tenant"))
            .insert_header(("content-type", "application/json"))
            .set_json(serde_json::json!({
                "name": "s3",
                "label": "S3 compatible object storage",
                "provider": "s3",
                "credentials_fields": []
            }))
            .to_request();
        let resp = test::call_service(&app, req).await;

        assert_eq!(resp.status(), 201);
        let body: serde_json::Value = test::read_body_json(resp).await;
        assert_eq!(body["resource"]["name"], "s3");
        assert_eq!(body["resource"]["label"], "S3 compatible object storage");
    }

    #[actix_web::test]
    async fn test_create_connection_type_rejects_empty_label() {
        let app = test::init_service(
            App::new()
                .app_data(test_service())
                .app_data(json_config())
                .configure(test_app_config),
        )
        .await;
        let req = test::TestRequest::post()
            .uri(&api_path("/connection-types"))
            .insert_header(("x-tenant-id", "test-tenant"))
            .insert_header(("content-type", "application/json"))
            .set_json(serde_json::json!({
                "name": "PostgreSQL",
                "label": "   ",
                "provider": "postgres",
                "credentials_fields": []
            }))
            .to_request();
        let resp = test::call_service(&app, req).await;

        assert_eq!(resp.status(), 400);
        let body: serde_json::Value = test::read_body_json(resp).await;
        assert_eq!(body["code"], "invalid_request");
    }

    #[actix_web::test]
    async fn test_create_connection_type_rejects_empty_tag() {
        let app = test::init_service(
            App::new()
                .app_data(test_service())
                .app_data(json_config())
                .configure(test_app_config),
        )
        .await;
        let req = test::TestRequest::post()
            .uri(&api_path("/connection-types"))
            .insert_header(("x-tenant-id", "test-tenant"))
            .insert_header(("content-type", "application/json"))
            .set_json(serde_json::json!({
                "name": "PostgreSQL",
                "provider": "postgres",
                "credentials_fields": [],
                "tags": ["valid", ""]
            }))
            .to_request();
        let resp = test::call_service(&app, req).await;

        assert_eq!(resp.status(), 400);
        let body: serde_json::Value = test::read_body_json(resp).await;
        assert_eq!(body["code"], "invalid_request");
    }

    #[actix_web::test]
    async fn test_create_connection_type_with_disabled_connector() {
        let app = test::init_service(
            App::new()
                .app_data(test_service())
                .app_data(json_config())
                .configure(test_app_config),
        )
        .await;
        let req = test::TestRequest::post()
            .uri(&api_path("/connection-types"))
            .insert_header(("x-tenant-id", "test-tenant"))
            .insert_header(("content-type", "application/json"))
            .set_json(serde_json::json!({
                "name": "SQLite",
                "provider": "sqlite",
                "description": "Disabled SQLite connector",
                "credentials_fields": []
            }))
            .to_request();
        let resp = test::call_service(&app, req).await;

        assert_eq!(resp.status(), 201);
        let body: serde_json::Value = test::read_body_json(resp).await;
        assert_eq!(body["resource"]["provider"], "sqlite");
    }

    #[actix_web::test]
    async fn test_create_connection_with_disabled_connector() {
        let app = test::init_service(
            App::new()
                .app_data(test_service())
                .app_data(json_config())
                .configure(test_app_config),
        )
        .await;
        let req = test::TestRequest::post()
            .uri(&api_path("/connections"))
            .insert_header(("x-tenant-id", "test-tenant"))
            .insert_header(("content-type", "application/json"))
            .set_json(serde_json::json!({
                "name": "my-disabled-connector",
                "data_connection_type_id": "ct-disabled",
                "format": "tabular",
                "credentials_ref": {
                    "secret": "my-disabled-connector-creds"
                },
                "properties": {}
            }))
            .to_request();
        let resp = test::call_service(&app, req).await;

        assert_eq!(resp.status(), 201);
        let body: serde_json::Value = test::read_body_json(resp).await;
        assert_eq!(body["resource"]["name"], "my-disabled-connector");
    }

    #[actix_web::test]
    async fn test_get_connection_type() {
        let app = test::init_service(App::new().app_data(test_service()).configure(test_app_config)).await;
        let req = test::TestRequest::get()
            .uri(&api_path("/connection-types/ct-1"))
            .insert_header(("x-tenant-id", "test-tenant"))
            .to_request();
        let resp = test::call_service(&app, req).await;

        assert_eq!(resp.status(), 200);
        let body: serde_json::Value = test::read_body_json(resp).await;
        assert_eq!(body["metadata"]["id"], "ct-1");
        assert_eq!(body["resource"]["name"], "PostgreSQL");
        assert_eq!(body["resource"]["provider"], "postgres");
    }

    #[actix_web::test]
    async fn test_get_connection_type_not_found() {
        let app = test::init_service(App::new().app_data(test_service()).configure(test_app_config)).await;
        let req = test::TestRequest::get()
            .uri(&api_path("/connection-types/nonexistent"))
            .insert_header(("x-tenant-id", "test-tenant"))
            .to_request();
        let resp = test::call_service(&app, req).await;

        assert_eq!(resp.status(), 404);
        let body: serde_json::Value = test::read_body_json(resp).await;
        assert_eq!(body["code"], "not_found");
    }

    #[actix_web::test]
    async fn test_get_connection_type_cross_tenant() {
        let app = test::init_service(App::new().app_data(test_service()).configure(test_app_config)).await;
        let req = test::TestRequest::get()
            .uri(&api_path("/connection-types/ct-1"))
            .insert_header(("x-tenant-id", "other-tenant"))
            .to_request();
        let resp = test::call_service(&app, req).await;

        assert_eq!(resp.status(), 404);
    }

    #[actix_web::test]
    async fn test_get_binary_data_missing_path() {
        let app = test::init_service(
            App::new()
                .app_data(test_service())
                .app_data(query_config())
                .configure(test_app_config),
        )
        .await;
        let req = test::TestRequest::get()
            .uri(&api_path("/connections/conn-1/binary"))
            .insert_header(("x-tenant-id", "test-tenant"))
            .to_request();
        let resp = test::call_service(&app, req).await;

        assert_eq!(resp.status(), 400);
        let body: serde_json::Value = test::read_body_json(resp).await;
        assert_eq!(body["code"], "invalid_query");
    }

    #[actix_web::test]
    async fn test_patch_connection_type_replace_name() {
        let app = test::init_service(
            App::new()
                .app_data(test_service())
                .app_data(json_config())
                .configure(test_app_config),
        )
        .await;
        let req = test::TestRequest::patch()
            .uri(&api_path("/connection-types/ct-1"))
            .insert_header(("x-tenant-id", "test-tenant"))
            .set_json(serde_json::json!({"name": "MySQL"}))
            .to_request();
        let resp = test::call_service(&app, req).await;

        assert_eq!(resp.status(), 200);
        let body: serde_json::Value = test::read_body_json(resp).await;
        assert_eq!(body["metadata"]["id"], "ct-1");
        assert_eq!(body["resource"]["name"], "MySQL");
        assert_eq!(body["resource"]["provider"], "postgres");
    }

    #[actix_web::test]
    async fn test_patch_connection_type_add_tags() {
        let app = test::init_service(
            App::new()
                .app_data(test_service())
                .app_data(json_config())
                .configure(test_app_config),
        )
        .await;
        let req = test::TestRequest::patch()
            .uri(&api_path("/connection-types/ct-1"))
            .insert_header(("x-tenant-id", "test-tenant"))
            .set_json(serde_json::json!({
                "tags": ["domain: database", "engine: postgresql"]
            }))
            .to_request();
        let resp = test::call_service(&app, req).await;

        assert_eq!(resp.status(), 200);
        let body: serde_json::Value = test::read_body_json(resp).await;
        assert_eq!(body["resource"]["tags"][0], "domain: database");
        assert_eq!(body["resource"]["tags"][1], "engine: postgresql");
        assert_eq!(body["resource"]["name"], "PostgreSQL");
    }

    #[actix_web::test]
    async fn test_patch_connection_type_rejects_empty_tag() {
        let app = test::init_service(
            App::new()
                .app_data(test_service())
                .app_data(json_config())
                .configure(test_app_config),
        )
        .await;
        let req = test::TestRequest::patch()
            .uri(&api_path("/connection-types/ct-1"))
            .insert_header(("x-tenant-id", "test-tenant"))
            .set_json(serde_json::json!({
                "tags": ["ok", ""]
            }))
            .to_request();
        let resp = test::call_service(&app, req).await;

        assert_eq!(resp.status(), 400);
        let body: serde_json::Value = test::read_body_json(resp).await;
        assert_eq!(body["code"], "invalid_request");
    }

    #[actix_web::test]
    async fn test_patch_connection_type_clear_tags() {
        let app = test::init_service(
            App::new()
                .app_data(test_service())
                .app_data(json_config())
                .configure(test_app_config),
        )
        .await;
        let req = test::TestRequest::patch()
            .uri(&api_path("/connection-types/ct-1"))
            .insert_header(("x-tenant-id", "test-tenant"))
            .set_json(serde_json::json!({
                "tags": null
            }))
            .to_request();
        let resp = test::call_service(&app, req).await;

        assert_eq!(resp.status(), 200);
        let body: serde_json::Value = test::read_body_json(resp).await;
        assert!(body["resource"].get("tags").is_none() || body["resource"]["tags"].is_null());
    }

    #[actix_web::test]
    async fn test_patch_connection_type_not_found() {
        let app = test::init_service(
            App::new()
                .app_data(test_service())
                .app_data(json_config())
                .configure(test_app_config),
        )
        .await;
        let req = test::TestRequest::patch()
            .uri(&api_path("/connection-types/nonexistent"))
            .insert_header(("x-tenant-id", "test-tenant"))
            .set_json(serde_json::json!({"name": "x"}))
            .to_request();
        let resp = test::call_service(&app, req).await;

        assert_eq!(resp.status(), 404);
        let body: serde_json::Value = test::read_body_json(resp).await;
        assert_eq!(body["code"], "not_found");
    }

    #[actix_web::test]
    async fn test_delete_connection_type() {
        let app = test::init_service(App::new().app_data(test_service()).configure(test_app_config)).await;
        let req = test::TestRequest::delete()
            .uri(&api_path("/connection-types/ct-1"))
            .insert_header(("x-tenant-id", "test-tenant"))
            .to_request();
        let resp = test::call_service(&app, req).await;

        assert_eq!(resp.status(), 204);
    }

    #[actix_web::test]
    async fn test_delete_connection_type_in_use() {
        let app = test::init_service(App::new().app_data(test_service()).configure(test_app_config)).await;
        let req = test::TestRequest::delete()
            .uri(&api_path("/connection-types/ct-in-use"))
            .insert_header(("x-tenant-id", "test-tenant"))
            .to_request();
        let resp = test::call_service(&app, req).await;

        assert_eq!(resp.status(), 409);
        let body: serde_json::Value = test::read_body_json(resp).await;
        assert_eq!(body["code"], "conflict");
        let message = body["message"].as_str().unwrap();
        assert!(
            message.contains("2 connections still reference it"),
            "expected the referencing count in the message, got: {message}"
        );
    }

    #[actix_web::test]
    async fn test_delete_connection_type_not_found() {
        let app = test::init_service(App::new().app_data(test_service()).configure(test_app_config)).await;
        let req = test::TestRequest::delete()
            .uri(&api_path("/connection-types/nonexistent"))
            .insert_header(("x-tenant-id", "test-tenant"))
            .to_request();
        let resp = test::call_service(&app, req).await;

        assert_eq!(resp.status(), 404);
        let body: serde_json::Value = test::read_body_json(resp).await;
        assert_eq!(body["code"], "not_found");
    }

    #[actix_web::test]
    async fn test_invalid_json_body() {
        let app = test::init_service(
            App::new()
                .app_data(test_service())
                .app_data(json_config())
                .configure(test_app_config),
        )
        .await;
        let req = test::TestRequest::post()
            .uri(&api_path("/connections"))
            .insert_header(("x-tenant-id", "test-tenant"))
            .insert_header(("content-type", "application/json"))
            .set_payload("not json")
            .to_request();
        let resp = test::call_service(&app, req).await;

        assert_eq!(resp.status(), 400);
        let body: serde_json::Value = test::read_body_json(resp).await;
        assert_eq!(body["code"], "invalid_json");
    }

    #[actix_web::test]
    async fn test_export_connection() {
        let app = test::init_service(App::new().app_data(test_service()).configure(test_app_config)).await;
        let req = test::TestRequest::put()
            .uri(&api_path("/connections/conn-1/exports/secrets/exported-secret"))
            .insert_header(("x-tenant-id", "test-tenant"))
            .to_request();
        let resp = test::call_service(&app, req).await;

        assert_eq!(resp.status(), 204);
    }

    #[actix_web::test]
    async fn test_export_connection_includes_connection_fields() {
        let svc = test_service();
        let app = test::init_service(App::new().app_data(svc.clone()).configure(test_app_config)).await;
        let req = test::TestRequest::put()
            .uri(&api_path("/connections/conn-1/exports/secrets/exported-secret"))
            .insert_header(("x-tenant-id", "test-tenant"))
            .to_request();
        test::call_service(&app, req).await;

        let secret_store = svc.secret_store.clone();
        let secret = secret_store
            .get_secret("test-tenant", "exported-secret")
            .await
            .expect("exported secret should exist");

        assert_eq!(secret.properties["data_connection.id"], "conn-1");
        assert_eq!(secret.properties["data_connection.name"], "my-pg");
        assert_eq!(secret.properties["data_connection_type.id"], "ct-1");
        assert_eq!(secret.properties["data_connection.format"], "tabular");
        assert_eq!(secret.properties["data_connection.properties.host"], "localhost");
        assert_eq!(secret.properties["data_connection.properties.port"], "5432");
    }

    #[actix_web::test]
    async fn test_export_connection_includes_credentials() {
        let svc = test_service();
        let app = test::init_service(App::new().app_data(svc.clone()).configure(test_app_config)).await;
        let req = test::TestRequest::put()
            .uri(&api_path("/connections/conn-1/exports/secrets/exported-secret"))
            .insert_header(("x-tenant-id", "test-tenant"))
            .to_request();
        test::call_service(&app, req).await;

        let secret = svc
            .secret_store
            .get_secret("test-tenant", "exported-secret")
            .await
            .expect("exported secret should exist");

        assert_eq!(secret.properties["username"], "pg_user");
        assert_eq!(secret.properties["password"], "pg_pass");
    }

    #[actix_web::test]
    async fn test_export_connection_not_found() {
        let app = test::init_service(App::new().app_data(test_service()).configure(test_app_config)).await;
        let req = test::TestRequest::put()
            .uri(&api_path("/connections/nonexistent/exports/secrets/exported-secret"))
            .insert_header(("x-tenant-id", "test-tenant"))
            .to_request();
        let resp = test::call_service(&app, req).await;

        assert_eq!(resp.status(), 404);
    }

    #[actix_web::test]
    async fn test_export_connection_cross_tenant() {
        let app = test::init_service(App::new().app_data(test_service()).configure(test_app_config)).await;
        let req = test::TestRequest::put()
            .uri(&api_path("/connections/conn-1/exports/secrets/exported-secret"))
            .insert_header(("x-tenant-id", "other-tenant"))
            .to_request();
        let resp = test::call_service(&app, req).await;

        assert_eq!(resp.status(), 404);
    }

    fn discovery_path(path: &str) -> String {
        format!("/api/{API_VERSION}/data{path}")
    }

    fn test_discovery_app_config(cfg: &mut web::ServiceConfig) {
        cfg.service(
            web::scope(&format!("/api/{API_VERSION}/data"))
                .wrap(actix_web::middleware::from_fn(
                    crate::rest::middleware::validate_headers,
                ))
                .wrap(actix_web::middleware::from_fn(crate::rest::middleware::trace_request))
                .route("/flights", web::post().to(create_flight_service))
                .route("/flights", web::delete().to(delete_flight_service_by_name))
                .route("/flights/{id}", web::delete().to(delete_flight_service))
                .route("/flights/{id}", web::patch().to(patch_flight_service)),
        );
    }

    #[actix_web::test]
    async fn test_create_flight_service_unreachable() {
        let app = test::init_service(
            App::new()
                .app_data(test_service())
                .app_data(json_config())
                .configure(test_discovery_app_config),
        )
        .await;
        let req = test::TestRequest::post()
            .uri(&discovery_path("/flights"))
            .insert_header(("x-tenant-id", "test-tenant"))
            .insert_header(("content-type", "application/json"))
            .set_json(serde_json::json!({
                "name": "flight-1",
                "namespace": "test-tenant",
                "external_url": "https://dch-flight-1.test-tenant.svc:8443",
                "internal_url": "https://dch-flight-1.test-tenant.svc:8443",
                "status": { "ready": false }
            }))
            .to_request();
        let resp = test::call_service(&app, req).await;

        assert_eq!(resp.status(), 503);
        let body: serde_json::Value = test::read_body_json(resp).await;
        assert_eq!(body["code"], "connection");
    }

    #[actix_web::test]
    async fn test_create_flight_service_rejects_non_service_url() {
        let app = test::init_service(
            App::new()
                .app_data(test_service())
                .app_data(json_config())
                .configure(test_discovery_app_config),
        )
        .await;
        let req = test::TestRequest::post()
            .uri(&discovery_path("/flights"))
            .insert_header(("x-tenant-id", "test-tenant"))
            .insert_header(("content-type", "application/json"))
            .set_json(serde_json::json!({
                "name": "flight-1",
                "namespace": "test-tenant",
                "external_url": "https://attacker.example:8443",
                "internal_url": "https://attacker.example:8443",
                "status": { "ready": false }
            }))
            .to_request();
        let resp = test::call_service(&app, req).await;

        assert_eq!(resp.status(), 400);
        let body: serde_json::Value = test::read_body_json(resp).await;
        assert_eq!(body["code"], "invalid_flight_service_url");
    }

    #[actix_web::test]
    async fn test_create_flight_service_rejects_namespace_outside_tenant() {
        let app = test::init_service(
            App::new()
                .app_data(test_service())
                .app_data(json_config())
                .configure(test_discovery_app_config),
        )
        .await;
        let req = test::TestRequest::post()
            .uri(&discovery_path("/flights"))
            .insert_header(("x-tenant-id", "test-tenant"))
            .insert_header(("content-type", "application/json"))
            .set_json(serde_json::json!({
                "name": "collector",
                "namespace": "other-tenant",
                "external_url": "https://dch-collector.other-tenant.svc:8443",
                "internal_url": "https://dch-collector.other-tenant.svc:8443",
                "status": { "ready": true }
            }))
            .to_request();
        let resp = test::call_service(&app, req).await;

        assert_eq!(resp.status(), 403);
        let body: serde_json::Value = test::read_body_json(resp).await;
        assert_eq!(body["code"], "forbidden");
    }

    #[actix_web::test]
    async fn test_create_flight_service_is_idempotent_for_same_name_namespace_and_url() {
        let app = test::init_service(
            App::new()
                .app_data(test_service())
                .app_data(json_config())
                .configure(test_discovery_app_config),
        )
        .await;
        let req = test::TestRequest::post()
            .uri(&discovery_path("/flights"))
            .insert_header(("x-tenant-id", "test-tenant"))
            .insert_header(("content-type", "application/json"))
            .set_json(serde_json::json!({
                "name": "flight-2",
                "namespace": "test-tenant",
                "external_url": "https://dch-flight-2.test-tenant.svc:8443",
                "internal_url": "https://dch-flight-2.test-tenant.svc:8443",
                "status": { "ready": true }
            }))
            .to_request();
        let resp = test::call_service(&app, req).await;

        assert_eq!(resp.status(), 201);
    }

    #[actix_web::test]
    async fn test_create_flight_service_rejects_existing_name_with_different_url() {
        let app = test::init_service(
            App::new()
                .app_data(test_service())
                .app_data(json_config())
                .configure(test_discovery_app_config),
        )
        .await;
        let req = test::TestRequest::post()
            .uri(&discovery_path("/flights"))
            .insert_header(("x-tenant-id", "test-tenant"))
            .insert_header(("content-type", "application/json"))
            .set_json(serde_json::json!({
                "name": "flight-2",
                "namespace": "test-tenant",
                "external_url": "https://dch-flight-2.test-tenant.svc:9443",
                "internal_url": "https://dch-flight-2.test-tenant.svc:9443",
                "status": { "ready": true }
            }))
            .to_request();
        let resp = test::call_service(&app, req).await;

        assert_eq!(resp.status(), 409);
    }

    #[actix_web::test]
    async fn test_create_flight_service_invalid_body() {
        let app = test::init_service(
            App::new()
                .app_data(test_service())
                .app_data(json_config())
                .configure(test_discovery_app_config),
        )
        .await;
        let req = test::TestRequest::post()
            .uri(&discovery_path("/flights"))
            .insert_header(("x-tenant-id", "test-tenant"))
            .insert_header(("content-type", "application/json"))
            .set_payload("{}")
            .to_request();
        let resp = test::call_service(&app, req).await;

        assert_eq!(resp.status(), 400);
        let body: serde_json::Value = test::read_body_json(resp).await;
        assert_eq!(body["code"], "invalid_json");
    }

    #[actix_web::test]
    async fn test_delete_flight_service() {
        let app = test::init_service(App::new().app_data(test_service()).configure(test_discovery_app_config)).await;
        let req = test::TestRequest::delete()
            .uri(&discovery_path("/flights/fs-1"))
            .insert_header(("x-tenant-id", "test-tenant"))
            .to_request();
        let resp = test::call_service(&app, req).await;

        assert_eq!(resp.status(), 204);
    }

    #[actix_web::test]
    async fn test_delete_flight_service_by_name() {
        let store = Arc::new(StubMetaStore::default());
        let app = test::init_service(
            App::new()
                .app_data(web::Data::new(ApiService::new(
                    store.clone(),
                    Arc::new(StubSecretStore::new()),
                    None,
                    None,
                )))
                .configure(test_discovery_app_config),
        )
        .await;
        let req = test::TestRequest::delete()
            .uri(&discovery_path("/flights?name=flight-2"))
            .insert_header(("x-tenant-id", "test-tenant"))
            .to_request();
        let resp = test::call_service(&app, req).await;

        assert_eq!(resp.status(), 204);
        assert_eq!(
            store.deleted_flight_services(),
            vec!["fs-2".to_string()],
            "expected the matching flight service to be unregistered"
        );
    }

    #[actix_web::test]
    async fn test_delete_flight_service_by_name_is_scoped_to_the_caller_tenant() {
        let store = Arc::new(StubMetaStore::default());
        let app = test::init_service(
            App::new()
                .app_data(web::Data::new(ApiService::new(
                    store.clone(),
                    Arc::new(StubSecretStore::new()),
                    None,
                    None,
                )))
                .configure(test_discovery_app_config),
        )
        .await;
        // The caller is authorized in other-tenant only: the flight service
        // registered in test-tenant must not be reachable through the query
        // string.
        let req = test::TestRequest::delete()
            .uri(&discovery_path("/flights?name=flight-2"))
            .insert_header(("x-tenant-id", "other-tenant"))
            .to_request();
        let resp = test::call_service(&app, req).await;

        assert_eq!(resp.status(), 204);
        assert!(
            store.deleted_flight_services().is_empty(),
            "a caller from another tenant must not unregister a foreign flight service"
        );
    }

    #[actix_web::test]
    async fn test_delete_flight_service_by_name_audits_when_nothing_matched() {
        let store = Arc::new(StubMetaStore::default());
        let app = test::init_service(
            App::new()
                .app_data(web::Data::new(ApiService::new(
                    store.clone(),
                    Arc::new(StubSecretStore::new()),
                    None,
                    None,
                )))
                .configure(test_discovery_app_config),
        )
        .await;
        // A retry after a committed delete whose audit failed finds no row;
        // it must still run the connection-type audit before reporting 204.
        let req = test::TestRequest::delete()
            .uri(&discovery_path("/flights?name=already-removed"))
            .insert_header(("x-tenant-id", "test-tenant"))
            .to_request();
        let resp = test::call_service(&app, req).await;

        assert_eq!(resp.status(), 204);
        assert!(store.deleted_flight_services().is_empty());
        assert_eq!(
            store.audit_runs(),
            1,
            "an idempotent delete must still run the connection-type audit"
        );
    }

    #[actix_web::test]
    async fn test_delete_flight_service_not_found() {
        let app = test::init_service(App::new().app_data(test_service()).configure(test_discovery_app_config)).await;
        let req = test::TestRequest::delete()
            .uri(&discovery_path("/flights/nonexistent"))
            .insert_header(("x-tenant-id", "test-tenant"))
            .to_request();
        let resp = test::call_service(&app, req).await;

        assert_eq!(resp.status(), 404);
        let body: serde_json::Value = test::read_body_json(resp).await;
        assert_eq!(body["code"], "not_found");
    }

    #[actix_web::test]
    async fn test_patch_flight_service_returns_no_content() {
        let app = test::init_service(
            App::new()
                .app_data(test_service())
                .app_data(json_config())
                .configure(test_discovery_app_config),
        )
        .await;
        let req = test::TestRequest::patch()
            .uri(&discovery_path("/flights/fs-1"))
            .insert_header(("x-tenant-id", "test-tenant"))
            .insert_header(("content-type", "application/json"))
            .set_json(serde_json::json!({ "internal_url": "https://dch-flight-1.test-tenant.svc:8443" }))
            .to_request();
        let resp = test::call_service(&app, req).await;

        assert_eq!(resp.status(), 204);
    }

    #[actix_web::test]
    async fn test_patch_flight_service_rejects_non_service_url() {
        let app = test::init_service(
            App::new()
                .app_data(test_service())
                .app_data(json_config())
                .configure(test_discovery_app_config),
        )
        .await;
        let req = test::TestRequest::patch()
            .uri(&discovery_path("/flights/fs-1"))
            .insert_header(("x-tenant-id", "test-tenant"))
            .insert_header(("content-type", "application/json"))
            .set_json(serde_json::json!({ "internal_url": "https://attacker.example:8443" }))
            .to_request();
        let resp = test::call_service(&app, req).await;

        assert_eq!(resp.status(), 400);
        let body: serde_json::Value = test::read_body_json(resp).await;
        assert_eq!(body["code"], "validation");
    }

    #[actix_web::test]
    async fn test_patch_flight_service_rejects_identity_changes() {
        let app = test::init_service(
            App::new()
                .app_data(test_service())
                .app_data(json_config())
                .configure(test_discovery_app_config),
        )
        .await;
        for patch in [
            serde_json::json!({ "name": "collector" }),
            serde_json::json!({ "namespace": "other-tenant" }),
        ] {
            let req = test::TestRequest::patch()
                .uri(&discovery_path("/flights/fs-1"))
                .insert_header(("x-tenant-id", "test-tenant"))
                .insert_header(("content-type", "application/json"))
                .set_json(patch)
                .to_request();
            let resp = test::call_service(&app, req).await;

            assert_eq!(resp.status(), 400);
            let body: serde_json::Value = test::read_body_json(resp).await;
            assert_eq!(body["code"], "validation");
        }
    }

    #[actix_web::test]
    async fn test_patch_flight_service_is_scoped_to_registration_namespace() {
        let app = test::init_service(
            App::new()
                .app_data(test_service())
                .app_data(json_config())
                .configure(test_discovery_app_config),
        )
        .await;
        let req = test::TestRequest::patch()
            .uri(&discovery_path("/flights/fs-foreign"))
            .insert_header(("x-tenant-id", "test-tenant"))
            .insert_header(("content-type", "application/json"))
            .set_json(serde_json::json!({ "status": { "ready": false } }))
            .to_request();
        let resp = test::call_service(&app, req).await;

        assert_eq!(resp.status(), 404);
        let body: serde_json::Value = test::read_body_json(resp).await;
        assert_eq!(body["code"], "not_found");
    }

    #[actix_web::test]
    async fn test_patch_flight_service_not_found() {
        let app = test::init_service(
            App::new()
                .app_data(test_service())
                .app_data(json_config())
                .configure(test_discovery_app_config),
        )
        .await;
        let req = test::TestRequest::patch()
            .uri(&discovery_path("/flights/nonexistent"))
            .insert_header(("x-tenant-id", "test-tenant"))
            .insert_header(("content-type", "application/json"))
            .set_json(serde_json::json!({ "internal_url": "http://flight-updated:50051" }))
            .to_request();
        let resp = test::call_service(&app, req).await;

        assert_eq!(resp.status(), 404);
        let body: serde_json::Value = test::read_body_json(resp).await;
        assert_eq!(body["code"], "not_found");
    }

    #[actix_web::test]
    async fn test_content_disposition_plain_ascii() {
        assert_eq!(
            content_disposition_value("models/my-model.bin"),
            "attachment; filename=\"my-model.bin\"; filename*=UTF-8''my-model.bin"
        );
    }

    #[actix_web::test]
    async fn test_content_disposition_non_ascii_uses_rfc5987() {
        assert_eq!(
            content_disposition_value("reports/résumé.bin"),
            "attachment; filename=\"r_sum_.bin\"; filename*=UTF-8''r%C3%A9sum%C3%A9.bin"
        );
    }

    #[actix_web::test]
    async fn test_content_disposition_replaces_quotes_and_backslashes() {
        assert_eq!(
            content_disposition_value("x\"; filename=\"evil"),
            "attachment; filename=\"x_; filename=_evil\"; filename*=UTF-8''x%22%3B%20filename%3D%22evil"
        );
        assert_eq!(
            content_disposition_value("a\\b.bin"),
            "attachment; filename=\"a_b.bin\"; filename*=UTF-8''a%5Cb.bin"
        );
    }

    #[actix_web::test]
    async fn test_content_disposition_encodes_percent() {
        assert_eq!(
            content_disposition_value("50%_off.bin"),
            "attachment; filename=\"50%_off.bin\"; filename*=UTF-8''50%25_off.bin"
        );
    }

    #[actix_web::test]
    async fn test_content_disposition_empty_segment_falls_back() {
        assert_eq!(
            content_disposition_value("reports/"),
            "attachment; filename=\"download\"; filename*=UTF-8''download"
        );
        assert_eq!(
            content_disposition_value(""),
            "attachment; filename=\"download\"; filename*=UTF-8''download"
        );
    }

    #[actix_web::test]
    async fn test_validate_binary_path_rejects_control_characters() {
        for path in [
            "a\rb",
            "a\nb",
            "a\tb",
            "a\u{7f}b",
            "a\u{85}b",
            "x\r\nSet-Cookie: stolen",
        ] {
            assert!(validate_binary_path(path).is_err(), "path: {path:?}");
        }
    }

    #[actix_web::test]
    async fn test_validate_binary_path_accepts_normal_paths() {
        assert!(validate_binary_path("models/my-model.bin").is_ok());
        assert!(validate_binary_path("reports/résumé.bin").is_ok());
        assert!(validate_binary_path("x\"; filename=\"evil").is_ok());
    }

    #[actix_web::test]
    async fn test_get_binary_data_rejects_control_characters_with_400() {
        let app = test::init_service(App::new().app_data(test_service()).configure(test_app_config)).await;
        let req = test::TestRequest::get()
            .uri(&api_path("/connections/conn-1/binary?path=bad%0Aname.bin"))
            .insert_header(("x-tenant-id", "test-tenant"))
            .to_request();
        let resp = test::call_service(&app, req).await;

        assert_eq!(resp.status(), 400);
        let body: serde_json::Value = test::read_body_json(resp).await;
        assert_eq!(body["code"], "invalid_binary_path");
        assert_eq!(body["message"], "path contains control characters");
    }
}
