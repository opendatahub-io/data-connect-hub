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
        e @ MetaStoreError::Connection(_) => {
            tracing::error!(error = %e, "metadata store connection failed");
            Status::unavailable("metadata service unavailable")
        },
        e @ MetaStoreError::Config(_) => {
            tracing::error!(error = %e, "metadata store config error");
            Status::internal("metadata service configuration error")
        },
        e @ MetaStoreError::Query(_) => {
            tracing::error!(error = %e, "metadata store query failed");
            Status::internal("metadata query error")
        },
        e @ MetaStoreError::Conflict(_) => {
            tracing::warn!(error = %e, "metadata store conflict");
            Status::already_exists("resource already exists")
        },
        e @ MetaStoreError::Serialization(_) => {
            tracing::error!(error = %e, "metadata serialization failed");
            Status::internal("metadata serialization error")
        },
        e @ MetaStoreError::Deserialization(_) => {
            tracing::error!(error = %e, "metadata deserialization failed");
            Status::internal("metadata deserialization error; see service logs for details")
        },
    }
}

pub(crate) fn map_connector_error(e: ConnectorError) -> Status {
    match e {
        ConnectorError::InvalidRequest(msg) => Status::invalid_argument(msg),
        ConnectorError::NoDataError => Status::not_found("no data found"),
        e @ ConnectorError::ConnectionError(_) => {
            tracing::error!(error = %e, "connector connection failed");
            Status::unavailable(format!("data source connection failed: {}", e.message()))
        },
        e @ ConnectorError::SQLError(_) => {
            tracing::error!(error = %e, "connector SQL error");
            Status::internal(format!("query execution failed: {}", e.message()))
        },
        e @ ConnectorError::ConfigError(_) => {
            tracing::error!(error = %e, "connector config error");
            Status::internal(format!("connector configuration error: {}", e.message()))
        },
        e @ ConnectorError::IOError(_) => {
            tracing::error!(error = %e, "connector IO error");
            Status::internal("data source IO error")
        },
        ConnectorError::NotFound(msg) => Status::not_found(msg),
        e @ ConnectorError::UnsupportedOperation(_) => {
            tracing::error!(error = %e, "connector unsupported operation");
            Status::unimplemented("unsupported operation")
        },
        e @ ConnectorError::ResponseTooLarge(_) => {
            tracing::warn!(error = %e, "connector response exceeds the binary download limit");
            let mut status = Status::resource_exhausted(format!("binary download limit exceeded: {}", e.message()));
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
        assert!(status.message().contains("binary download limit of 10 bytes"));
        assert_eq!(
            status.metadata().get(X_DCH_ERROR).and_then(|value| value.to_str().ok()),
            Some(DCH_ERROR_RESPONSE_TOO_LARGE)
        );
    }
}
