use commons::utils::config::{ConnectorConfig, ConnectorConfigOverride, GlobalConnectionTypes};
use pg_meta_store::store::DatabaseConfig;
use serde::Deserialize;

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
    #[serde(default)]
    pub discovery_service_account: String,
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
            discovery_service_account: String::new(),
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

#[derive(Debug, Deserialize, Default)]
#[allow(dead_code)]
pub struct ConnectorsConfig {
    #[serde(default)]
    pub default: ConnectorConfig,
    #[serde(default)]
    postgres: ConnectorConfigOverride,
    #[serde(default)]
    sqlite: ConnectorConfigOverride,
    #[serde(default)]
    elasticsearch: ConnectorConfigOverride,
    #[serde(default)]
    neo4j: ConnectorConfigOverride,
    #[serde(default)]
    milvus: ConnectorConfigOverride,
    #[serde(default)]
    s3: ConnectorConfigOverride,
    #[serde(default)]
    uri: ConnectorConfigOverride,
}

impl ConnectorsConfig {
    #[cfg(feature = "postgres")]
    pub fn postgres(&self) -> ConnectorConfig {
        self.default.clone().merge(self.postgres.clone())
    }
    #[cfg(feature = "sqlite")]
    pub fn sqlite(&self) -> ConnectorConfig {
        self.default.clone().merge(self.sqlite.clone())
    }
    #[cfg(feature = "elasticsearch")]
    pub fn elasticsearch(&self) -> ConnectorConfig {
        self.default.clone().merge(self.elasticsearch.clone())
    }
    #[cfg(feature = "neo4j")]
    pub fn neo4j(&self) -> ConnectorConfig {
        self.default.clone().merge(self.neo4j.clone())
    }
    #[cfg(feature = "milvus")]
    pub fn milvus(&self) -> ConnectorConfig {
        self.default.clone().merge(self.milvus.clone())
    }
    #[cfg(feature = "s3")]
    pub fn s3(&self) -> ConnectorConfig {
        self.default.clone().merge(self.s3.clone())
    }
    #[cfg(feature = "uri")]
    pub fn uri(&self) -> ConnectorConfig {
        self.default.clone().merge(self.uri.clone())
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
    fn test_auth_config_default_is_enabled() {
        assert!(AuthConfig::default().enabled);
    }
}
