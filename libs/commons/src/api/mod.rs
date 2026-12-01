pub mod arrow_convert;
pub mod connection_types;
pub mod connections;
pub mod connector;
pub mod creds;
pub mod errors;
pub mod flight_discovery;
pub mod secret;
pub mod storage;

pub const X_DATA_CONNECTION_ID: &str = "x-data-connection-id";
pub const X_TENANT_ID: &str = "x-tenant-id";
pub const X_REMOTE_USER: &str = "x-remote-user";
pub const AUTHORIZATION: &str = "authorization";
pub const X_REMOTE_GROUPS: &str = "x-remote-groups";
/// X_REQUEST_ID carries the parent REST request ID to internal services.
pub const X_REQUEST_ID: &str = "x-request-id";
/// X_DCH_ERROR tags a gRPC status with the DCH-specific failure reason so
/// the REST service can map it without guessing from the tonic code alone.
pub const X_DCH_ERROR: &str = "x-dch-error";
/// X_DCH_ERROR value marking a ResourceExhausted status raised by the
/// binary download size limit.
pub const DCH_ERROR_RESPONSE_TOO_LARGE: &str = "response_too_large";

use serde::{Deserialize, Serialize};

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct ResourceMetadata {
    pub id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tenant_id: Option<String>,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct ResourceList<T> {
    pub total_count: usize,
    pub items: Vec<T>,
}
