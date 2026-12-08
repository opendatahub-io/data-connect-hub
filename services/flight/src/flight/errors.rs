use commons::api::errors::{ConnectorError, MetaStoreError};
use commons::api::{DCH_ERROR_RESPONSE_TOO_LARGE, X_DCH_ERROR};
use tonic::Status;
use tonic::metadata::MetadataValue;

pub(crate) fn map_meta_store_error(e: MetaStoreError) -> Status {
    match e {
        MetaStoreError::ResourceNotFound(msg) => Status::not_found(msg),
        MetaStoreError::InvalidRequest(msg) => Status::invalid_argument(msg),
        MetaStoreError::Validation(msg) => Status::invalid_argument(msg),
        MetaStoreError::UnprocessableEntity(msg) => Status::invalid_argument(msg),
        MetaStoreError::Connection(_) => {
            tracing::error!(error_kind = "connection", "metadata store connection failed");
            Status::unavailable("metadata service unavailable")
        },
        MetaStoreError::Config(_) => {
            tracing::error!(error_kind = "configuration", "metadata store config error");
            Status::internal("metadata service configuration error")
        },
        MetaStoreError::Query(_) => {
            tracing::error!(error_kind = "query", "metadata store query failed");
            Status::internal("metadata query error")
        },
        MetaStoreError::Conflict(_) => {
            tracing::warn!(error_kind = "conflict", "metadata store conflict");
            Status::already_exists("resource already exists")
        },
        MetaStoreError::Serialization(_) => {
            tracing::error!(error_kind = "serialization", "metadata serialization failed");
            Status::internal("metadata serialization error")
        },
        MetaStoreError::Deserialization(_) => {
            tracing::error!(error_kind = "deserialization", "metadata deserialization failed");
            Status::internal("metadata deserialization error")
        },
    }
}

pub(crate) fn map_connector_error(e: ConnectorError) -> Status {
    match e {
        ConnectorError::InvalidRequest(msg) => Status::invalid_argument(msg),
        ConnectorError::NoDataError => Status::not_found("no data found"),
        ConnectorError::HostRestriction(_) => {
            tracing::warn!(
                error_kind = "host_restriction",
                "connector host restriction policy rejected destination"
            );
            Status::unavailable("data source connection failed due to host restriction policy")
        },
        ConnectorError::ConnectionError(_) => {
            tracing::error!(error_kind = "connection", "connector connection failed");
            Status::unavailable("data source connection failed")
        },
        ConnectorError::SQLError(_) => {
            tracing::error!(error_kind = "sql", "connector SQL error");
            Status::internal("query execution failed")
        },
        ConnectorError::ConfigError(_) => {
            tracing::error!(error_kind = "configuration", "connector config error");
            Status::internal("connector configuration error")
        },
        ConnectorError::IOError(_) => {
            tracing::error!(error_kind = "io", "connector IO error");
            Status::internal("data source IO error")
        },
        ConnectorError::NotFound(msg) => Status::not_found(msg),
        ConnectorError::UnsupportedOperation(_) => {
            tracing::error!(error_kind = "unsupported", "connector unsupported operation");
            Status::unimplemented("unsupported operation")
        },
        ConnectorError::ResponseTooLarge(_) => {
            tracing::warn!(
                error_kind = "response_too_large",
                "connector response exceeds the binary download limit"
            );
            let mut status = Status::resource_exhausted("binary download limit exceeded");
            status
                .metadata_mut()
                .insert(X_DCH_ERROR, MetadataValue::from_static(DCH_ERROR_RESPONSE_TOO_LARGE));
            status
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn response_too_large_maps_to_resource_exhausted() {
        let status = map_connector_error(ConnectorError::ResponseTooLarge(
            "'data/model.bin' is 21 bytes, exceeding the binary download limit of 10 bytes".to_string(),
        ));
        assert_eq!(status.code(), tonic::Code::ResourceExhausted);
        assert_eq!(status.message(), "binary download limit exceeded");
        assert_eq!(
            status.metadata().get(X_DCH_ERROR).and_then(|value| value.to_str().ok()),
            Some(DCH_ERROR_RESPONSE_TOO_LARGE)
        );
    }

    #[test]
    fn host_restriction_maps_to_sanitized_unavailable_error() {
        let status = map_connector_error(ConnectorError::HostRestriction(
            "URI origin is not in allowed_origins".to_string(),
        ));
        assert_eq!(status.code(), tonic::Code::Unavailable);
        assert_eq!(
            status.message(),
            "data source connection failed due to host restriction policy"
        );
    }

    #[test]
    fn connector_internal_details_are_not_returned() {
        let cases = [
            ConnectorError::ConnectionError("postgres://user:secret@db.internal".to_string()),
            ConnectorError::HostRestriction("https://internal.example".to_string()),
            ConnectorError::SQLError("password=secret host=db.internal".to_string()),
            ConnectorError::ConfigError("credential secret".to_string()),
        ];

        for error in cases {
            let status = map_connector_error(error);
            assert!(!status.message().contains("secret"));
            assert!(!status.message().contains("db.internal"));
        }
    }
}
