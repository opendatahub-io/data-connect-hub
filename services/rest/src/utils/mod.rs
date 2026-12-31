use commons::utils::config::GlobalConnectionTypes;
use pg_meta_store::store::DatabaseConfig;
use serde::Deserialize;
use std::collections::HashMap;

#[derive(Debug, Deserialize, Clone)]
pub struct Server {
    pub address: String,
    pub port: u16,
    #[serde(rename = "sa-token-file")]
    pub sa_token_file: Option<String>,
}

#[derive(Debug, Deserialize, Clone)]
pub struct FlightService {
    /// Host of the platform Flight service this deployment trusts with its
    /// service-account token. dc-controller renders it as
    /// `<flight-service>.<namespace>.svc`; the base manifest's
    /// `flight-service` value covers standalone deployments. Registered
    /// Flight services never match it, so the pod token is never presented
    /// to a Service a registrant controls (CWE-522).
    #[serde(default)]
    pub address: String,
    #[serde(rename = "ca-cert")]
    pub ca_cert: Option<String>,
}

#[derive(Debug, Deserialize, Clone)]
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

#[derive(Debug, Deserialize, Clone)]
pub struct AuthConfig {
    #[serde(default = "default_auth_enabled")]
    pub enabled: bool,
    #[serde(default = "default_auth_cache_ttl_secs")]
    pub cache_ttl_secs: u64,
}

fn default_auth_enabled() -> bool {
    true
}

fn default_auth_cache_ttl_secs() -> u64 {
    300
}

impl Default for AuthConfig {
    fn default() -> Self {
        Self {
            enabled: default_auth_enabled(),
            cache_ttl_secs: default_auth_cache_ttl_secs(),
        }
    }
}

#[derive(Debug, Deserialize, Clone)]
pub struct ServerConfig {
    pub server: Server,
    pub database: DatabaseConfig,
    #[serde(rename = "global-connection-types")]
    pub global_connection_types: GlobalConnectionTypes,
    #[serde(rename = "flight-service")]
    pub flight_service: FlightService,
    #[serde(default)]
    pub metrics: MetricsConfig,
    #[serde(default)]
    pub auth: AuthConfig,
}

pub fn default_secret_labels() -> HashMap<String, String> {
    HashMap::from([("dataconnecthub.opendatahub.io/attached".to_string(), "true".to_string())])
}

#[cfg(test)]
mod tests {
    use config::Config;

    use super::*;

    #[test]
    fn test_server_config_deserialize() {
        let toml_str = r#"
            [database]
            url = "postgresql://user-a@localhost:5432/db-a"
            
            [server]
            address = "127.0.0.1"
            port = 8080

            [global-connection-types]
            tenant-ids = ["opendatahub"]

            [flight-service]
            address = "dch-flight.ns.svc"
            ca-cert = "/etc/tls/flight/ca.crt"

            [metrics]
            enabled = true
            address = "127.0.0.2"
            port = 9191
        "#;

        let config = Config::builder()
            .add_source(config::File::from_str(toml_str, config::FileFormat::Toml))
            .build()
            .unwrap();

        let server_config: ServerConfig = config.try_deserialize().unwrap();
        assert_eq!(server_config.server.address, "127.0.0.1");
        assert_eq!(server_config.server.port, 8080);
        assert_eq!(server_config.flight_service.address, "dch-flight.ns.svc");
        assert_eq!(
            server_config.flight_service.ca_cert,
            Some("/etc/tls/flight/ca.crt".to_string())
        );
        assert!(server_config.metrics.enabled);
        assert_eq!(server_config.metrics.address, "127.0.0.2");
        assert_eq!(server_config.metrics.port, 9191);
    }

    fn auth_config_toml(auth_section: &str) -> String {
        format!(
            r#"
            [database]
            url = "postgresql://user-a@localhost:5432/db-a"

            [server]
            address = "127.0.0.1"
            port = 8080

            [global-connection-types]
            tenant-ids = ["opendatahub"]

            [flight-service]
            ca-cert = "/etc/tls/flight/ca.crt"

            {auth_section}
            "#
        )
    }

    fn deserialize_auth_config(toml_str: &str) -> ServerConfig {
        let config = Config::builder()
            .add_source(config::File::from_str(toml_str, config::FileFormat::Toml))
            .build()
            .unwrap();

        config.try_deserialize().unwrap()
    }

    #[test]
    fn test_auth_defaults_to_enabled_without_auth_section() {
        let server_config = deserialize_auth_config(&auth_config_toml(""));
        assert!(server_config.auth.enabled);
        assert_eq!(server_config.auth.cache_ttl_secs, 300);
    }

    #[test]
    fn test_auth_defaults_to_enabled_without_enabled_key() {
        let toml_str = auth_config_toml(
            r#"
            [auth]
            cache_ttl_secs = 60
            "#,
        );
        let server_config = deserialize_auth_config(&toml_str);
        assert!(server_config.auth.enabled);
        assert_eq!(server_config.auth.cache_ttl_secs, 60);
    }

    #[test]
    fn test_auth_can_be_explicitly_disabled() {
        let toml_str = auth_config_toml(
            r#"
            [auth]
            enabled = false
            "#,
        );
        let server_config = deserialize_auth_config(&toml_str);
        assert!(!server_config.auth.enabled);
    }

    #[test]
    fn test_auth_can_be_explicitly_enabled() {
        let toml_str = auth_config_toml(
            r#"
            [auth]
            enabled = true
            "#,
        );
        let server_config = deserialize_auth_config(&toml_str);
        assert!(server_config.auth.enabled);
    }

    #[test]
    fn test_metrics_config_defaults() {
        let metrics = MetricsConfig::default();
        assert!(!metrics.enabled);
        assert_eq!(metrics.address, "0.0.0.0");
        assert_eq!(metrics.port, 9090);
    }

    #[test]
    fn test_server_config_missing_port() {
        let toml_str = r#"
            [server]
            address = "127.0.0.1"

            [database]
            url = "postgresql://user:pass@localhost:5432/testdb"
        "#;

        let config = Config::builder()
            .add_source(config::File::from_str(toml_str, config::FileFormat::Toml))
            .build()
            .unwrap();

        let err = config.try_deserialize::<ServerConfig>().unwrap_err();
        assert!(
            err.to_string().contains("port"),
            "expected error about 'port', got: {err}"
        );
    }

    #[test]
    fn test_server_config_missing_database() {
        let toml_str = r#"
            [server]
            address = "127.0.0.1"
            port = 8080
        "#;

        let config = Config::builder()
            .add_source(config::File::from_str(toml_str, config::FileFormat::Toml))
            .build()
            .unwrap();

        let err = config.try_deserialize::<ServerConfig>().unwrap_err();
        assert!(
            err.to_string().contains("database"),
            "expected error about 'database', got: {err}"
        );
    }

    #[test]
    fn test_server_config_missing_address() {
        let toml_str = r#"
            [server]
            port = 8080

            [database]
            url = "postgresql://user:pass@localhost:5432/testdb"
        "#;

        let config = Config::builder()
            .add_source(config::File::from_str(toml_str, config::FileFormat::Toml))
            .build()
            .unwrap();

        let err = config.try_deserialize::<ServerConfig>().unwrap_err();
        assert!(
            err.to_string().contains("address"),
            "expected error about 'address', got: {err}"
        );
    }
}
