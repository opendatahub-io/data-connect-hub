pub mod audit;
pub use audit::*;

use std::collections::{HashMap, HashSet};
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
    /// Host of the platform Flight service, the only endpoint the pod's
    /// service-account token is presented to. `None` trusts no endpoint.
    trusted_flight_address: Option<String>,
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
            trusted_flight_address: None,
            authorizer: None,
            flight_clients: FlightClientCache::new(),
        }
    }

    /// with_trusted_flight_address marks the platform Flight service host as
    /// the only Flight endpoint that receives this pod's service-account
    /// token. Registered Flight services are untrusted (CWE-522).
    pub fn with_trusted_flight_address(mut self, address: Option<String>) -> Self {
        self.trusted_flight_address = address.filter(|value| !value.is_empty());
        self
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
    /// Requests for an evicted endpoint receive a transient client that is
    /// not cached, so a request that resolved the URL before the eviction
    /// cannot restore the entry.
    pub async fn flight_client(&self, endpoint: &str) -> Arc<dyn FlightDataClient + Send + Sync> {
        self.flight_clients
            .get_or_create(endpoint, || {
                Arc::new(
                    FlightClient::new(
                        endpoint.to_string(),
                        self.flight_ca_cert.clone(),
                        self.service_account_token_file.clone(),
                    )
                    .with_trusted_flight_address(self.trusted_flight_address.clone()),
                )
            })
            .await
    }

    /// evict_flight_client drops the cached client for an endpoint and
    /// tombstones it so late requests cannot restore the entry.
    pub async fn evict_flight_client(&self, endpoint: &str) {
        self.flight_clients.evict(endpoint).await;
    }

    /// admit_flight_client clears an endpoint's eviction tombstone so a
    /// (re-)registered flight service at that URL is cached again.
    pub async fn admit_flight_client(&self, endpoint: &str) {
        self.flight_clients.admit(endpoint).await;
    }
}

/// FlightClientCache reuses one FlightDataClient per flight endpoint so
/// requests to the same service share a gRPC channel instead of paying a
/// fresh TCP+TLS handshake on every request. Evicted endpoints are
/// tombstoned until admitted again by a registration at that URL.
struct FlightClientCache {
    state: Mutex<CacheState>,
}

struct CacheState {
    clients: HashMap<String, Arc<dyn FlightDataClient + Send + Sync>>,
    tombstones: HashSet<String>,
}

impl FlightClientCache {
    fn new() -> Self {
        Self {
            state: Mutex::new(CacheState {
                clients: HashMap::new(),
                tombstones: HashSet::new(),
            }),
        }
    }

    /// get_or_create returns the cached client for the endpoint, invoking
    /// `build` only on first use so cached hits skip endpoint configuration.
    /// Tombstoned endpoints get a transient client that is not cached: the
    /// request still completes, but the evicted entry stays out of the cache.
    async fn get_or_create(
        &self,
        endpoint: &str,
        build: impl FnOnce() -> Arc<dyn FlightDataClient + Send + Sync>,
    ) -> Arc<dyn FlightDataClient + Send + Sync> {
        let mut state = self.state.lock().await;
        if let Some(client) = state.clients.get(endpoint) {
            return client.clone();
        }
        let client = build();
        if !state.tombstones.contains(endpoint) {
            state.clients.insert(endpoint.to_string(), client.clone());
        }
        client
    }

    /// evict removes the cached client for the endpoint, if present, and
    /// tombstones it so stale admissions cannot restore the entry.
    async fn evict(&self, endpoint: &str) {
        let mut state = self.state.lock().await;
        state.clients.remove(endpoint);
        state.tombstones.insert(endpoint.to_string());
    }

    /// admit clears an endpoint's tombstone so the URL can be cached again.
    async fn admit(&self, endpoint: &str) {
        self.state.lock().await.tombstones.remove(endpoint);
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
        cache
            .get_or_create("http://flight-b:50051", || {
                Arc::new(FlightClient::new("http://flight-b:50051".to_string(), None, None))
            })
            .await;
        let evicted = cache
            .get_or_create("http://flight-b:50051", || {
                Arc::new(FlightClient::new("http://flight-b:50051".to_string(), None, None))
            })
            .await;
        cache.evict("http://flight-b:50051").await;
        let still_cached = cache
            .get_or_create("http://flight-a:50051", || {
                Arc::new(FlightClient::new("http://flight-a:50051".to_string(), None, None))
            })
            .await;
        let rebuilt = cache
            .get_or_create("http://flight-b:50051", || {
                Arc::new(FlightClient::new("http://flight-b:50051".to_string(), None, None))
            })
            .await;

        assert!(Arc::ptr_eq(&kept, &still_cached));
        assert!(!Arc::ptr_eq(&evicted, &rebuilt));
    }

    #[tokio::test]
    async fn flight_client_cache_evicted_endpoint_is_not_restored() {
        let cache = FlightClientCache::new();
        let url = "http://flight:50051";
        let builds = std::sync::atomic::AtomicUsize::new(0);
        let build = || -> Arc<dyn FlightDataClient + Send + Sync> {
            builds.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Arc::new(FlightClient::new(url.to_string(), None, None))
        };

        cache.get_or_create(url, build).await;
        cache.evict(url).await;
        let transient = cache.get_or_create(url, build).await;
        let transient_again = cache.get_or_create(url, build).await;

        assert!(!Arc::ptr_eq(&transient, &transient_again));
        assert_eq!(builds.load(std::sync::atomic::Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn flight_client_cache_admit_allows_caching_again() {
        let cache = FlightClientCache::new();
        let url = "http://flight:50051";
        let builds = std::sync::atomic::AtomicUsize::new(0);
        let build = || -> Arc<dyn FlightDataClient + Send + Sync> {
            builds.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Arc::new(FlightClient::new(url.to_string(), None, None))
        };

        cache.get_or_create(url, build).await;
        cache.evict(url).await;
        cache.admit(url).await;
        let first = cache.get_or_create(url, build).await;
        let second = cache.get_or_create(url, build).await;

        assert!(Arc::ptr_eq(&first, &second));
        assert_eq!(builds.load(std::sync::atomic::Ordering::SeqCst), 2);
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
