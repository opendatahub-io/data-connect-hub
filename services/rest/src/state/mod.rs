pub mod audit;
pub use audit::*;

use std::collections::HashMap;
use std::sync::Arc;

use crate::auth::RequestAuthorizer;
use crate::clients::flight::FlightClient;
use crate::clients::flight::FlightDataClient;
use commons::api::storage::MetaStore;
use commons::api::storage::SecretStore;
use tokio::sync::Mutex;

pub(crate) struct ApiService {
    pub meta_store: Arc<dyn MetaStore + Send + Sync>,
    pub secret_store: Arc<dyn SecretStore + Send + Sync>,
    pub flight_ca_cert: Option<Vec<u8>>,
    pub service_account_token_file: Option<String>,
    pub authorizer: Option<Arc<dyn RequestAuthorizer>>,
    flight_clients: FlightClientCache,
}

impl ApiService {
    pub fn new(
        meta_store: Arc<dyn MetaStore + Send + Sync>,
        secret_store: Arc<dyn SecretStore + Send + Sync>,
        flight_ca_cert: Option<Vec<u8>>,
        service_account_token_file: Option<String>,
    ) -> Self {
        Self {
            meta_store,
            secret_store,
            flight_ca_cert,
            service_account_token_file,
            authorizer: None,
            flight_clients: FlightClientCache::new(),
        }
    }

    /// with_authorizer enables requester checks on secret references. When no
    /// authorizer is set the service resolves `credentials_ref` secrets
    /// without verifying the requester (development mode).
    pub fn with_authorizer(mut self, authorizer: Arc<dyn RequestAuthorizer>) -> Self {
        self.authorizer = Some(authorizer);
        self
    }

    /// flight_client returns a shared client for the flight endpoint. Clients
    /// are cached per endpoint so the gRPC channel (TCP+TLS handshake) is
    /// established once and reused across requests. Connect failures are not
    /// cached: the client connects lazily and retries on its next RPC.
    pub async fn flight_client(&self, endpoint: &str) -> Arc<dyn FlightDataClient + Send + Sync> {
        self.flight_clients
            .get_or_create(endpoint, || {
                Arc::new(FlightClient::new(
                    endpoint.to_string(),
                    self.flight_ca_cert.clone(),
                    self.service_account_token_file.clone(),
                ))
            })
            .await
    }

    /// evict_flight_client drops the cached client for an endpoint so a
    /// removed or re-homed flight service does not keep a stale channel.
    pub async fn evict_flight_client(&self, endpoint: &str) {
        self.flight_clients.evict(endpoint).await;
    }
}

/// FlightClientCache reuses one FlightDataClient per flight endpoint so
/// requests to the same service share a gRPC channel instead of paying a
/// fresh TCP+TLS handshake on every request.
struct FlightClientCache {
    clients: Mutex<HashMap<String, Arc<dyn FlightDataClient + Send + Sync>>>,
}

impl FlightClientCache {
    fn new() -> Self {
        Self {
            clients: Mutex::new(HashMap::new()),
        }
    }

    /// get_or_create returns the cached client for the endpoint, invoking
    /// `build` only on first use so cached hits skip endpoint configuration.
    async fn get_or_create(
        &self,
        endpoint: &str,
        build: impl FnOnce() -> Arc<dyn FlightDataClient + Send + Sync>,
    ) -> Arc<dyn FlightDataClient + Send + Sync> {
        let mut clients = self.clients.lock().await;
        if let Some(client) = clients.get(endpoint) {
            return client.clone();
        }
        let client = build();
        clients.insert(endpoint.to_string(), client.clone());
        client
    }

    /// evict removes the cached client for the endpoint, if present.
    async fn evict(&self, endpoint: &str) {
        self.clients.lock().await.remove(endpoint);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn flight_client_cache_reuses_client_per_endpoint() {
        let cache = FlightClientCache::new();
        let url = "http://flight:50051";
        let first = cache
            .get_or_create(url, || Arc::new(FlightClient::new(url.to_string(), None, None)))
            .await;
        let second = cache
            .get_or_create(url, || Arc::new(FlightClient::new(url.to_string(), None, None)))
            .await;

        assert!(Arc::ptr_eq(&first, &second));
    }

    #[tokio::test]
    async fn flight_client_cache_distinguishes_endpoints() {
        let cache = FlightClientCache::new();
        let first = cache
            .get_or_create("http://flight-a:50051", || {
                Arc::new(FlightClient::new("http://flight-a:50051".to_string(), None, None))
            })
            .await;
        let second = cache
            .get_or_create("http://flight-b:50051", || {
                Arc::new(FlightClient::new("http://flight-b:50051".to_string(), None, None))
            })
            .await;

        assert!(!Arc::ptr_eq(&first, &second));
    }

    #[tokio::test]
    async fn flight_client_cache_evict_drops_cached_client() {
        let cache = FlightClientCache::new();
        let url = "http://flight:50051";
        let first = cache
            .get_or_create(url, || Arc::new(FlightClient::new(url.to_string(), None, None)))
            .await;
        cache.evict(url).await;
        let second = cache
            .get_or_create(url, || Arc::new(FlightClient::new(url.to_string(), None, None)))
            .await;

        assert!(!Arc::ptr_eq(&first, &second));
    }

    #[tokio::test]
    async fn flight_client_cache_evict_keeps_other_endpoints() {
        let cache = FlightClientCache::new();
        let kept = cache
            .get_or_create("http://flight-a:50051", || {
                Arc::new(FlightClient::new("http://flight-a:50051".to_string(), None, None))
            })
            .await;
        cache.get_or_create("http://flight-b:50051", || {
            Arc::new(FlightClient::new("http://flight-b:50051".to_string(), None, None))
        });
        cache.evict("http://flight-b:50051").await;
        let still_cached = cache
            .get_or_create("http://flight-a:50051", || {
                Arc::new(FlightClient::new("http://flight-a:50051".to_string(), None, None))
            })
            .await;

        assert!(Arc::ptr_eq(&kept, &still_cached));
    }

    #[tokio::test]
    async fn flight_client_cache_builds_only_on_first_request() {
        let cache = FlightClientCache::new();
        let url = "http://flight:50051";
        let builds = std::sync::atomic::AtomicUsize::new(0);

        for _ in 0..3 {
            cache
                .get_or_create(url, || {
                    builds.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    Arc::new(FlightClient::new(url.to_string(), None, None))
                })
                .await;
        }

        assert_eq!(builds.load(std::sync::atomic::Ordering::SeqCst), 1);
    }
}
