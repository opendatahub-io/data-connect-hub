use actix_web::web::{JsonConfig, PathConfig, QueryConfig};
use actix_web::{HttpResponse, ResponseError, http::StatusCode};
use commons::api::errors::{ConnectorError, MetaStoreError};
use commons::api::errors::{CreateSecretErrorKind, SecretStoreError};
use commons::api::{DCH_ERROR_RESPONSE_TOO_LARGE, X_DCH_ERROR};
use kube_utils::auth::AuthError;
use serde::{Deserialize, Serialize};
use std::fmt;
use thiserror::Error;

use super::access_log::AuditError;

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct RestErrorResponse {
    pub code: String,
    pub message: String,
    #[serde(skip)]
    pub status: u16,
}

#[derive(Error, Debug)]
pub enum EndpointError {
    #[error("Path not found")]
    PathNotFound,
    #[error("Header not found: {0}")]
    HeaderNotFound(String),
    #[error("Invalid header value: {0}")]
    InvalidHeaderValue(String),
}

#[allow(unused)]
#[derive(Error, Debug)]
pub enum ValidationError {
    #[error("Deserialization error: {0}")]
    DeserializationError(String),
    #[error("Invalid tenant ID")]
    InvalidTenantId,
    #[error("Invalid secret")]
    InvalidSecret,
    #[error("{0}")]
    UnsupportedProvider(String),
    #[error("Flight service error: {0}")]
    FlightServiceError(String),
    #[error("Flight service not found: {0}")]
    FlightServiceNotFound(String),
    #[error("Missing field: {0}")]
    MissingField(String),
    #[error("Connection check failed: {0}")]
    ConnectionCheckFailed(String),
    #[error("Credentials check failed: {0}")]
    CredentialsCheckFailed(String),
    #[error("Status update failed: {0}")]
    StatusUpdateFailed(String),
    #[error("Invalid data connection type: {0}")]
    InvalidDataConnectionType(String),
    #[error("Invalid data connection ID: {0}")]
    InvalidDataConnectionId(String),
    #[error("Cannot get data connection types")]
    CannotGetDataConnectionTypes,
    #[error("Connectors already exists: {0}")]
    ConnectorsAlreadyExists(String),
    #[error("Invalid flight service URL: {0}")]
    InvalidFlightServiceUrl(String),
    #[error("Flight service namespace must match the authorized tenant")]
    FlightServiceNamespaceMismatch,
    #[error("Invalid binary path: {0}")]
    InvalidBinaryPath(String),
}

impl fmt::Display for RestErrorResponse {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.message)
    }
}

impl ResponseError for RestErrorResponse {
    fn status_code(&self) -> StatusCode {
        StatusCode::from_u16(self.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR)
    }

    fn error_response(&self) -> HttpResponse {
        let status = self.status_code();
        let mut response = HttpResponse::build(status).json(self);
        response.extensions_mut().insert(AuditError {
            code: self.code.clone(),
            // Audit records can be more widely accessible than API responses.
            // Do not copy backend-provided details into the audit stream.
            message: status.canonical_reason().unwrap_or("Request failed").to_string(),
        });
        response
    }
}

impl From<ConnectorError> for RestErrorResponse {
    fn from(err: ConnectorError) -> Self {
        let (code, status, message) = match &err {
            ConnectorError::InvalidRequest(message) => ("invalid_request", 400, message.to_string()),
            ConnectorError::NoDataError => ("no_data", 404, "No data returned".to_string()),
            ConnectorError::HostRestriction(_) => {
                tracing::warn!(
                    error_kind = "host_restriction",
                    "connector host restriction policy rejected destination"
                );
                (
                    "host_restriction",
                    503,
                    "The data source request was blocked by the host restriction policy".to_string(),
                )
            },
            ConnectorError::ConfigError(_) => {
                tracing::error!(error_kind = "configuration", "connector configuration failed");
                ("config", 500, "The data source configuration is invalid".to_string())
            },
            ConnectorError::ConnectionError(_) => {
                tracing::error!(error_kind = "connection", "connector connection failed");
                ("connection", 503, "The data source is unavailable".to_string())
            },
            ConnectorError::SQLError(_) => {
                tracing::error!(error_kind = "sql", "connector query failed");
                ("sql_error", 500, "The data source request failed".to_string())
            },
            ConnectorError::IOError(_) => {
                tracing::error!(error_kind = "io", "connector I/O failed");
                ("io_error", 500, "The data source I/O operation failed".to_string())
            },
            ConnectorError::NotFound(_) => ("not_found", 404, "Data not found".to_string()),
            ConnectorError::UnsupportedOperation(_) => (
                "unsupported_operation",
                501,
                "The operation is not supported".to_string(),
            ),
            ConnectorError::ResponseTooLarge(_) => (
                "payload_too_large",
                413,
                "The response exceeds the configured limit".to_string(),
            ),
        };
        RestErrorResponse {
            code: code.to_string(),
            message,
            status,
        }
    }
}

impl From<MetaStoreError> for RestErrorResponse {
    fn from(err: MetaStoreError) -> Self {
        let (code, status, message) = match &err {
            MetaStoreError::ResourceNotFound(_) => ("not_found", 404, "Resource not found"),
            MetaStoreError::InvalidRequest(message) => ("invalid_request", 400, message.as_str()),
            MetaStoreError::Config(_) => {
                tracing::error!(error_kind = "configuration", "metadata store configuration failed");
                ("config", 500, "Metadata service configuration error")
            },
            MetaStoreError::Connection(_) => {
                tracing::error!(error_kind = "connection", "metadata store connection failed");
                ("connection", 503, "Metadata service unavailable")
            },
            MetaStoreError::Query(_) => {
                tracing::error!(error_kind = "query", "metadata store query failed");
                ("query_error", 500, "Metadata query failed")
            },
            MetaStoreError::Conflict(message) => ("conflict", 409, message.as_str()),
            MetaStoreError::Serialization(_) => {
                tracing::error!(error_kind = "serialization", "metadata serialization failed");
                ("serialization", 500, "Metadata serialization failed")
            },
            MetaStoreError::Deserialization(_) => {
                tracing::error!(error_kind = "deserialization", "metadata deserialization failed");
                ("deserialization", 500, "Metadata deserialization failed")
            },
            MetaStoreError::Validation(message) => ("validation", 400, message.as_str()),
            MetaStoreError::UnprocessableEntity(message) => ("unprocessable_entity", 422, message.as_str()),
        };
        RestErrorResponse {
            code: code.to_string(),
            message: message.to_string(),
            status,
        }
    }
}

impl From<SecretStoreError> for RestErrorResponse {
    fn from(err: SecretStoreError) -> Self {
        let (code, status, message) = match &err {
            SecretStoreError::SecretNotFound(_) => ("secret_not_found", 404, "Secret not found"),
            SecretStoreError::Forbidden(_) => ("forbidden", 403, "Access denied"),
            SecretStoreError::CannotCreateSecret { kind, .. } => {
                let status = match kind {
                    CreateSecretErrorKind::Conflict => 409,
                    CreateSecretErrorKind::Invalid => 422,
                    CreateSecretErrorKind::Unavailable => 503,
                    CreateSecretErrorKind::Internal => 500,
                };
                ("cannot_create_secret", status, "Cannot create secret")
            },
            SecretStoreError::CannotDeleteSecret(_) => ("cannot_delete_secret", 400, "Cannot delete secret"),
            SecretStoreError::CannotSetSecretLabels(_) => ("cannot_set_secret_labels", 400, "Cannot set secret labels"),
        };
        RestErrorResponse {
            code: code.to_string(),
            message: message.to_string(),
            status,
        }
    }
}

impl From<tonic::Status> for RestErrorResponse {
    fn from(status: tonic::Status) -> Self {
        // Only InvalidArgument carries deliberately user-facing validation
        // text. Internal service details are logged by category and replaced
        // with a safe message before crossing the REST boundary.
        let (code, http_status, message) = match status.code() {
            tonic::Code::InvalidArgument => ("invalid_request", 400, status.message().to_string()),
            tonic::Code::Unauthenticated => ("unauthenticated", 401, "Authentication required".to_string()),
            tonic::Code::PermissionDenied => ("forbidden", 403, "Access denied".to_string()),
            tonic::Code::NotFound => ("not_found", 404, "Resource not found".to_string()),
            // ResourceExhausted covers more than payload size in gRPC (rate
            // limits, concurrency caps); only statuses tagged as the binary
            // download limit by the flight service are a payload problem.
            tonic::Code::ResourceExhausted => {
                if is_binary_download_limit(&status) {
                    (
                        "payload_too_large",
                        413,
                        "The response exceeds the configured limit".to_string(),
                    )
                } else {
                    ("resource_exhausted", 429, "The request was rate-limited".to_string())
                }
            },
            tonic::Code::Unavailable => ("connection", 503, "Flight service unavailable".to_string()),
            tonic::Code::Unimplemented => ("unsupported_operation", 501, "Operation not supported".to_string()),
            _ => (
                "flight_service_error",
                500,
                "The Flight service request failed".to_string(),
            ),
        };
        if !matches!(status.code(), tonic::Code::InvalidArgument) {
            tracing::error!(grpc_code = ?status.code(), "Flight service request failed");
        }
        RestErrorResponse {
            code: code.to_string(),
            message,
            status: http_status,
        }
    }
}

fn is_binary_download_limit(status: &tonic::Status) -> bool {
    status.metadata().get(X_DCH_ERROR).and_then(|value| value.to_str().ok()) == Some(DCH_ERROR_RESPONSE_TOO_LARGE)
}

fn extraction_error(code: &str, err: actix_web::Error) -> actix_web::Error {
    RestErrorResponse {
        code: code.to_string(),
        message: err.to_string(),
        status: 400,
    }
    .into()
}

pub fn json_config() -> JsonConfig {
    JsonConfig::default().error_handler(|err, _req| extraction_error("invalid_json", err.into()))
}

pub fn query_config() -> QueryConfig {
    QueryConfig::default().error_handler(|err, _req| extraction_error("invalid_query", err.into()))
}

pub fn path_config() -> PathConfig {
    PathConfig::default().error_handler(|err, _req| extraction_error("invalid_path", err.into()))
}

impl From<AuthError> for RestErrorResponse {
    fn from(err: AuthError) -> Self {
        let (code, status, message) = match &err {
            // Rejection reasons can echo API-server internals, so they are
            // logged but not returned to the caller.
            AuthError::Unauthenticated(_) => {
                tracing::warn!("{err}");
                (
                    "unauthenticated",
                    401,
                    "An authenticated identity is required".to_string(),
                )
            },
            // The denial names the secret and tenant namespace the caller
            // already supplied, so it is returned verbatim to make the
            // failure actionable for the end user.
            AuthError::Forbidden(message) => ("forbidden", 403, message.clone()),
            AuthError::TokenReviewError(_) | AuthError::AccessReviewError(_) | AuthError::Internal(_) => {
                tracing::error!("{err}");
                ("auth_error", 500, "Authorization check failed".to_string())
            },
        };
        RestErrorResponse {
            code: code.to_string(),
            message,
            status,
        }
    }
}

impl From<EndpointError> for RestErrorResponse {
    fn from(err: EndpointError) -> Self {
        match err {
            EndpointError::PathNotFound => RestErrorResponse {
                code: "path_not_found".to_string(),
                message: "Path not found".to_string(),
                status: 404,
            },
            EndpointError::HeaderNotFound(header) => RestErrorResponse {
                code: "header_not_found".to_string(),
                message: format!("Header '{}' not found", header),
                status: 400,
            },
            EndpointError::InvalidHeaderValue(header) => RestErrorResponse {
                code: "invalid_header_value".to_string(),
                message: format!("Header '{}' has an invalid value", header),
                status: 400,
            },
        }
    }
}

impl From<ValidationError> for RestErrorResponse {
    fn from(err: ValidationError) -> Self {
        match err {
            ValidationError::FlightServiceNotFound(error) => RestErrorResponse {
                code: "flight_service_not_found".to_string(),
                message: error,
                status: 404,
            },
            ValidationError::DeserializationError(_) => RestErrorResponse {
                code: "deserialization_error".to_string(),
                message: "The request could not be deserialized".to_string(),
                status: 400,
            },
            ValidationError::InvalidTenantId => RestErrorResponse {
                code: "invalid_tenant_id".to_string(),
                message: "Invalid tenant ID".to_string(),
                status: 400,
            },
            ValidationError::InvalidSecret => RestErrorResponse {
                code: "invalid_secret".to_string(),
                message: "Invalid secret".to_string(),
                status: 400,
            },
            ValidationError::FlightServiceError(_) => {
                tracing::error!(error_kind = "flight_service", "Flight service request failed");
                RestErrorResponse {
                    code: "flight_service_error".to_string(),
                    message: "The Flight service request failed".to_string(),
                    status: 500,
                }
            },
            ValidationError::ConnectionCheckFailed(_) => RestErrorResponse {
                code: "connection_check_failed".to_string(),
                message: "The connection check failed".to_string(),
                status: 502,
            },
            ValidationError::UnsupportedProvider(error) => RestErrorResponse {
                code: "unsupported_provider".to_string(),
                message: error,
                status: 400,
            },
            ValidationError::MissingField(field) => RestErrorResponse {
                code: "missing_field".to_string(),
                message: format!("Missing field: {}", field),
                status: 400,
            },
            ValidationError::CredentialsCheckFailed(error) => RestErrorResponse {
                code: "credentials_check_failed".to_string(),
                message: error,
                status: 400,
            },
            ValidationError::StatusUpdateFailed(_) => RestErrorResponse {
                code: "status_update_failed".to_string(),
                message: "The connection status could not be updated".to_string(),
                status: 500,
            },
            ValidationError::InvalidDataConnectionType(error) => RestErrorResponse {
                code: "invalid_data_connection_type".to_string(),
                message: error,
                status: 400,
            },
            ValidationError::InvalidDataConnectionId(error) => RestErrorResponse {
                code: "invalid_data_connection_id".to_string(),
                message: error,
                status: 400,
            },
            ValidationError::CannotGetDataConnectionTypes => RestErrorResponse {
                code: "cannot_get_data_connection_types".to_string(),
                message: "Cannot get data connection types".to_string(),
                status: 500,
            },
            ValidationError::ConnectorsAlreadyExists(error) => RestErrorResponse {
                code: "connectors_already_exists".to_string(),
                message: error,
                status: 400,
            },
            ValidationError::InvalidFlightServiceUrl(error) => RestErrorResponse {
                code: "invalid_flight_service_url".to_string(),
                message: error,
                status: 400,
            },
            ValidationError::FlightServiceNamespaceMismatch => RestErrorResponse {
                code: "forbidden".to_string(),
                message: "Flight service namespace must match the authorized tenant".to_string(),
                status: 403,
            },
            ValidationError::InvalidBinaryPath(error) => RestErrorResponse {
                code: "invalid_binary_path".to_string(),
                message: error,
                status: 400,
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn error_response_attaches_sanitized_audit_details() {
        let error = RestErrorResponse {
            code: "connection".to_string(),
            message: "postgres://user:secret@example.invalid".to_string(),
            status: 503,
        };

        let response = error.error_response();
        let extensions = response.extensions();
        let audit_error = extensions.get::<AuditError>().unwrap();

        assert_eq!(audit_error.code, "connection");
        assert_eq!(audit_error.message, "Service Unavailable");
        assert!(!audit_error.message.contains("secret"));
    }

    #[test]
    fn cannot_create_secret_status_follows_kind() {
        for (kind, expected) in [
            (CreateSecretErrorKind::Conflict, 409),
            (CreateSecretErrorKind::Invalid, 422),
            (CreateSecretErrorKind::Unavailable, 503),
            (CreateSecretErrorKind::Internal, 500),
        ] {
            let response = RestErrorResponse::from(SecretStoreError::CannotCreateSecret {
                name: "my-secret".to_string(),
                namespace: "team-alpha".to_string(),
                reason: "kubernetes error".to_string(),
                kind,
            });
            assert_eq!(response.code, "cannot_create_secret");
            assert_eq!(response.status, expected, "{kind:?}");
        }
    }

    #[test]
    fn resource_exhausted_flight_status_maps_to_413() {
        let mut status = tonic::Status::resource_exhausted(
            "binary download limit exceeded: 'data/model.bin' is 21 bytes, exceeding the binary download limit of 10 bytes",
        );
        status.metadata_mut().insert(
            X_DCH_ERROR,
            tonic::metadata::MetadataValue::from_static(DCH_ERROR_RESPONSE_TOO_LARGE),
        );
        let response = RestErrorResponse::from(status);
        assert_eq!(response.code, "payload_too_large");
        assert_eq!(response.status, 413);
        assert_eq!(response.message, "The response exceeds the configured limit");
    }

    #[test]
    fn unauthenticated_flight_status_maps_to_401() {
        // A custom connector rejects REST's tokenless download attempts with
        // Unauthenticated; the proxy must surface it as a 401 without the
        // backend detail, never flatten or leak it.
        let response = RestErrorResponse::from(tonic::Status::unauthenticated("invalid or missing bearer token"));
        assert_eq!(response.code, "unauthenticated");
        assert_eq!(response.status, 401);
        assert_eq!(response.message, "Authentication required");
    }

    #[test]
    fn untagged_resource_exhausted_flight_status_maps_to_429() {
        let response = RestErrorResponse::from(tonic::Status::resource_exhausted("message length too large"));
        assert_eq!(response.code, "resource_exhausted");
        assert_eq!(response.status, 429);
        assert_eq!(response.message, "The request was rate-limited");
    }

    #[test]
    fn internal_flight_details_are_not_returned() {
        let response = RestErrorResponse::from(tonic::Status::internal(
            "query execution failed: password=secret host=db.internal",
        ));

        assert_eq!(response.code, "flight_service_error");
        assert_eq!(response.status, 500);
        assert_eq!(response.message, "The Flight service request failed");
        assert!(!response.message.contains("secret"));
        assert!(!response.message.contains("db.internal"));
    }

    #[test]
    fn connector_details_are_not_returned() {
        let response =
            RestErrorResponse::from(ConnectorError::SQLError("password=secret host=db.internal".to_string()));

        assert_eq!(response.code, "sql_error");
        assert_eq!(response.status, 500);
        assert_eq!(response.message, "The data source request failed");
        assert!(!response.message.contains("secret"));
        assert!(!response.message.contains("db.internal"));
    }
}
