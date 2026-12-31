use commons::utils::config::{ConnectorConfig, ConnectorConfigOverride, GlobalConnectionTypes};
use pg_meta_store::store::DatabaseConfig;
use serde::Deserialize;
use std::collections::HashMap;

#[derive(Debug, Deserialize)]
pub struct Server {
    pub address: String,
    pub port: u16,
}

#[derive(Debug, Deserialize)]
pub struct IngestionCachePools {
    pub max_capacity: u64,
    pub ttl_secs: u64,
    pub idle_secs: u64,
}

#[derive(Debug, Deserialize)]
pub struct QueryConfig {
    #[serde(default = "default_batch_size")]
    pub batch_size: usize,
}

fn default_batch_size() -> usize {
    512
}

impl Default for QueryConfig {
    fn default() -> Self {
        Self {
            batch_size: default_batch_size(),
        }
    }
}

#[derive(Debug, Deserialize)]
pub struct AuthConfig {
    #[serde(default = "default_auth_enabled")]
    pub enabled: bool,
    #[serde(default = "default_cache_ttl_secs")]
    pub cache_ttl_secs: u64,
    #[serde(default = "default_token_review_audiences")]
    pub token_review_audiences: Vec<String>,
    /// The REST service account principal whose forwarded `x-remote-user` and
    /// `x-request-id` headers Flight trusts on authenticated calls. Empty
    /// disables forwarded-identity trust: every principal acts as itself.
    /// Only the platform REST service may be configured here, because its
    /// pod token must never be presented to a registered Flight service a
    /// registrant controls (CWE-522).
    #[serde(default)]
    pub trusted_rest_principal: String,
    /// Allows unauthenticated `CheckDataConnection` DoActions, so the REST
    /// service can readiness-check custom connectors without sending its
    /// service-account token to a registrant-controlled pod. Set only on
    /// custom connector Flight services, whose NetworkPolicies admit just
    /// the REST service and the Gateway.
    #[serde(default)]
    pub allow_unauthenticated_readiness: bool,
}

fn default_auth_enabled() -> bool {
    true
}

fn default_cache_ttl_secs() -> u64 {
    300
}

// Empty means TokenReview validates against the apiserver's own audiences.
fn default_token_review_audiences() -> Vec<String> {
    vec![]
}

impl Default for AuthConfig {
    fn default() -> Self {
        Self {
            enabled: default_auth_enabled(),
            cache_ttl_secs: default_cache_ttl_secs(),
            token_review_audiences: vec![],
            trusted_rest_principal: String::new(),
            allow_unauthenticated_readiness: false,
        }
    }
}

#[derive(Debug, Deserialize)]
pub struct MetricsConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_metrics_address")]
    pub address: String,
    #[serde(default = "default_metrics_port")]
    pub port: u16,
}

fn default_metrics_address() -> String {
    "0.0.0.0".to_string()
}

fn default_metrics_port() -> u16 {
    9090
}

impl Default for MetricsConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            address: default_metrics_address(),
            port: default_metrics_port(),
        }
    }
}

impl QueryConfig {
    pub fn validate(&self) -> Result<(), String> {
        if self.batch_size == 0 {
            return Err("query.batch_size must be greater than 0".to_string());
        }
        Ok(())
    }
}

#[derive(Debug, Deserialize, Default)]
pub struct TlsConfig {
    pub cert_file: Option<String>,
    pub key_file: Option<String>,
    /// Cluster-projected minimum TLS version ("VersionTLS10".."VersionTLS13").
    /// Absent keeps the listener on provider defaults (standalone configs);
    /// the controller always projects it for managed instances.
    pub min_version: Option<String>,
    /// Cluster-projected IANA cipher suite names for TLS <= 1.2 handshakes.
    /// TLS 1.3 suites stay runtime-managed.
    pub ciphers: Option<Vec<String>>,
}

impl TlsConfig {
    pub fn validate(&self) -> Result<(), String> {
        match (&self.cert_file, &self.key_file) {
            (Some(_), None) | (None, Some(_)) => {
                Err("Both tls.cert_file and tls.key_file must be provided to enable TLS".to_string())
            },
            _ => Ok(()),
        }
    }
}

// A map keeps custom connector sections rendered from the CR. Not
// `#[serde(flatten)]`: it buffers values first, which bypasses the `config`
// crate's string-to-number and string-to-bool coercion.
#[derive(Debug, Deserialize, Default, Clone)]
#[serde(from = "HashMap<String, ConnectorConfigOverride>")]
pub struct ConnectorsConfig {
    pub default: ConnectorConfig,
    overrides: HashMap<String, ConnectorConfigOverride>,
}

impl From<HashMap<String, ConnectorConfigOverride>> for ConnectorsConfig {
    fn from(mut overrides: HashMap<String, ConnectorConfigOverride>) -> Self {
        let default = overrides.remove("default").unwrap_or_default();
        Self {
            default: ConnectorConfig::default().merge(default),
            overrides,
        }
    }
}

impl ConnectorsConfig {
    pub fn get(&self, provider: &str) -> ConnectorConfig {
        let overrides = self.overrides.get(provider).cloned().unwrap_or_default();
        self.default.clone().merge(overrides)
    }
    #[cfg(feature = "postgres")]
    pub fn postgres(&self) -> ConnectorConfig {
        self.get("postgres")
    }
    #[cfg(feature = "sqlite")]
    pub fn sqlite(&self) -> ConnectorConfig {
        self.get("sqlite")
    }
    #[cfg(feature = "elasticsearch")]
    pub fn elasticsearch(&self) -> ConnectorConfig {
        self.get("elasticsearch")
    }
    #[cfg(feature = "neo4j")]
    pub fn neo4j(&self) -> ConnectorConfig {
        self.get("neo4j")
    }
    #[cfg(feature = "milvus")]
    pub fn milvus(&self) -> ConnectorConfig {
        self.get("milvus")
    }
    #[cfg(feature = "s3")]
    pub fn s3(&self) -> ConnectorConfig {
        self.get("s3")
    }
    #[cfg(feature = "uri")]
    pub fn uri(&self) -> ConnectorConfig {
        self.get("uri")
    }
}

#[derive(Debug, Deserialize)]
pub struct ServerConfig {
    pub server: Server,
    pub database: DatabaseConfig,
    pub ingestion_cache_pools: IngestionCachePools,
    #[serde(default)]
    pub connectors: ConnectorsConfig,
    #[serde(default)]
    pub query: QueryConfig,
    #[serde(default)]
    pub auth: AuthConfig,
    #[serde(default)]
    pub metrics: MetricsConfig,
    #[serde(default)]
    pub tls: TlsConfig,
    #[serde(rename = "global-connection-types")]
    pub global_connection_types: GlobalConnectionTypes,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn server_config_toml(auth_section: &str) -> String {
        format!(
            r#"
            [server]
            address = "127.0.0.1"
            port = 8443

            [database]
            url = "postgresql://user-a@localhost:5432/db-a"

            [ingestion_cache_pools]
            max_capacity = 50
            ttl_secs = 30
            idle_secs = 30

            [global-connection-types]
            tenant-ids = ["opendatahub"]

            {auth_section}
            "#
        )
    }

    fn deserialize_server_config(toml_str: &str) -> ServerConfig {
        let config = config::Config::builder()
            .add_source(config::File::from_str(toml_str, config::FileFormat::Toml))
            .build()
            .unwrap();

        config.try_deserialize().unwrap()
    }

    #[test]
    fn test_auth_defaults_to_enabled_without_auth_section() {
        let server_config = deserialize_server_config(&server_config_toml(""));
        assert!(server_config.auth.enabled);
        assert_eq!(server_config.auth.cache_ttl_secs, 300);
        assert!(server_config.auth.token_review_audiences.is_empty());
        assert_eq!(server_config.auth.trusted_rest_principal, "");
        assert!(!server_config.auth.allow_unauthenticated_readiness);
    }

    #[test]
    fn test_auth_accepts_trusted_rest_principal_and_unauthenticated_readiness() {
        let toml_str = server_config_toml(
            r#"
            [auth]
            trusted_rest_principal = "system:serviceaccount:test-namespace:dch-rest-service-sa"
            allow_unauthenticated_readiness = true
            "#,
        );
        let server_config = deserialize_server_config(&toml_str);
        assert_eq!(
            server_config.auth.trusted_rest_principal,
            "system:serviceaccount:test-namespace:dch-rest-service-sa"
        );
        assert!(server_config.auth.allow_unauthenticated_readiness);
    }

    #[test]
    fn test_auth_defaults_to_enabled_without_enabled_key() {
        let toml_str = server_config_toml(
            r#"
            [auth]
            cache_ttl_secs = 60
            "#,
        );
        let server_config = deserialize_server_config(&toml_str);
        assert!(server_config.auth.enabled);
        assert_eq!(server_config.auth.cache_ttl_secs, 60);
    }

    #[test]
    fn test_auth_can_be_explicitly_disabled() {
        let toml_str = server_config_toml(
            r#"
            [auth]
            enabled = false
            "#,
        );
        let server_config = deserialize_server_config(&toml_str);
        assert!(!server_config.auth.enabled);
    }

    #[test]
    fn connectors_keep_custom_sections_and_merge_them_over_default() {
        let toml_str = server_config_toml(
            r#"
            [connectors.default]
            read_timeout_secs = 45

            [connectors.postgres]
            request_timeout_secs = 0

            [connectors.my-custom]
            enabled = false
            read_timeout_secs = 300
            max_binary_response_bytes = 1024
            allowed_origins = ["https://data.example.com"]
            "#,
        );
        let connectors = deserialize_server_config(&toml_str).connectors;

        let custom = connectors.get("my-custom");
        assert!(!custom.enabled);
        assert_eq!(custom.read_timeout_secs, 300);
        assert_eq!(custom.max_binary_response_bytes, 1024);
        assert_eq!(custom.allowed_origins, ["https://data.example.com"]);
        let postgres = connectors.get("postgres");
        assert_eq!(postgres.request_timeout_secs, 0);
        assert_eq!(postgres.read_timeout_secs, 45);
        assert_eq!(connectors.get("unconfigured").read_timeout_secs, 45);
    }

    #[test]
    fn connectors_coerce_quoted_values_in_every_section() {
        let toml_str = server_config_toml(
            r#"
            [connectors.default]
            read_timeout_secs = "45"
            allow_all_origins = "true"

            [connectors.postgres]
            enabled = "false"
            request_timeout_secs = "0"

            [connectors.my-custom]
            read_timeout_secs = "300"
            max_binary_response_bytes = "1024"
            "#,
        );
        let connectors = deserialize_server_config(&toml_str).connectors;

        assert_eq!(connectors.default.read_timeout_secs, 45);
        assert!(connectors.default.allow_all_origins);
        let postgres = connectors.get("postgres");
        assert!(!postgres.enabled);
        assert_eq!(postgres.request_timeout_secs, 0);
        assert_eq!(postgres.read_timeout_secs, 45);
        let custom = connectors.get("my-custom");
        assert_eq!(custom.read_timeout_secs, 300);
        assert_eq!(custom.max_binary_response_bytes, 1024);
    }

    #[test]
    fn connectors_default_section_falls_back_to_built_in_defaults() {
        let toml_str = server_config_toml(
            r#"
            [connectors.default]
            read_timeout_secs = 0
            request_timeout_secs = 0
            "#,
        );
        let default = deserialize_server_config(&toml_str).connectors.default;

        assert_eq!(default.request_timeout_secs, 0);
        assert_eq!(default.read_timeout(), std::time::Duration::from_secs(30));
        assert_eq!(default.chunk_size, ConnectorConfig::default().chunk_size);
        assert!(default.enabled);
    }

    #[test]
    fn test_auth_config_default_is_enabled() {
        assert!(AuthConfig::default().enabled);
    }
}
