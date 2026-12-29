use std::time::Duration;

use serde::{Deserialize, Deserializer};

/// GlobalConnectionTypes lists the tenants whose connection types are visible
/// to every tenant: the DCH service namespace, which holds the built-in
/// connection types, and the designated global namespaces.
#[derive(Debug, Deserialize, Clone)]
pub struct GlobalConnectionTypes {
    #[serde(rename = "tenant-ids", deserialize_with = "non_empty_tenant_ids")]
    pub tenant_ids: Vec<String>,
}

impl GlobalConnectionTypes {
    pub fn new(tenant_ids: Vec<String>) -> Self {
        Self { tenant_ids }
    }
}

fn non_empty_tenant_ids<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<String>, D::Error> {
    let tenant_ids = Vec::<String>::deserialize(deserializer)?;
    if tenant_ids.is_empty() || tenant_ids.iter().any(|id| id.is_empty() || id.trim() != id) {
        return Err(serde::de::Error::custom(
            "tenant-ids must list at least one tenant, without empty entries or surrounding whitespace",
        ));
    }
    Ok(tenant_ids)
}

fn default_connection_timeout_secs() -> u64 {
    10
}

fn default_request_timeout_secs() -> u64 {
    30
}

fn default_read_timeout_secs() -> u64 {
    30
}

fn default_chunk_size() -> usize {
    4 * 1024 * 1024
}

/// Default per-download limit for binary reads: 10 GiB.
pub const DEFAULT_MAX_BINARY_RESPONSE_BYTES: u64 = 10 * 1024 * 1024 * 1024;

fn default_max_binary_response_bytes() -> u64 {
    DEFAULT_MAX_BINARY_RESPONSE_BYTES
}

#[derive(Debug, Deserialize, Clone)]
pub struct ConnectorConfig {
    #[serde(default = "default_enabled")]
    pub enabled: bool,
    #[serde(default = "default_connection_timeout_secs")]
    pub connection_timeout_secs: u64,
    #[serde(default = "default_request_timeout_secs")]
    pub request_timeout_secs: u64,
    #[serde(default = "default_read_timeout_secs")]
    pub read_timeout_secs: u64,
    #[serde(default = "default_chunk_size")]
    pub chunk_size: usize,
    #[serde(default = "default_max_binary_response_bytes")]
    pub max_binary_response_bytes: u64,
    #[serde(default)]
    pub allowed_origins: Vec<String>,
    #[serde(default)]
    pub allow_all_origins: bool,
}

fn default_enabled() -> bool {
    true
}

impl Default for ConnectorConfig {
    fn default() -> Self {
        Self {
            enabled: default_enabled(),
            connection_timeout_secs: default_connection_timeout_secs(),
            request_timeout_secs: default_request_timeout_secs(),
            read_timeout_secs: default_read_timeout_secs(),
            chunk_size: default_chunk_size(),
            max_binary_response_bytes: default_max_binary_response_bytes(),
            allowed_origins: Vec::new(),
            allow_all_origins: false,
        }
    }
}

impl ConnectorConfig {
    pub fn connection_timeout(&self) -> Duration {
        Duration::from_secs(self.connection_timeout_secs)
    }

    pub fn request_timeout(&self) -> Duration {
        Duration::from_secs(self.request_timeout_secs)
    }

    /// Zero means unset and falls back to the built-in default, because no
    /// consumer can disable this timeout and a zero HTTP read timeout fails
    /// every read.
    pub fn read_timeout(&self) -> Duration {
        match self.read_timeout_secs {
            0 => Duration::from_secs(default_read_timeout_secs()),
            secs => Duration::from_secs(secs),
        }
    }

    /// The effective per-download limit in bytes for binary reads, or `None`
    /// when the limit is disabled (`max_binary_response_bytes = 0`).
    pub fn binary_response_limit(&self) -> Option<u64> {
        (self.max_binary_response_bytes > 0).then_some(self.max_binary_response_bytes)
    }

    pub fn merge(self, overrides: ConnectorConfigOverride) -> Self {
        Self {
            enabled: overrides.enabled.unwrap_or(self.enabled),
            connection_timeout_secs: overrides
                .connection_timeout_secs
                .unwrap_or(self.connection_timeout_secs),
            request_timeout_secs: overrides.request_timeout_secs.unwrap_or(self.request_timeout_secs),
            read_timeout_secs: overrides
                .read_timeout_secs
                .filter(|&secs| secs != 0)
                .unwrap_or(self.read_timeout_secs),
            chunk_size: overrides.chunk_size.unwrap_or(self.chunk_size),
            max_binary_response_bytes: overrides
                .max_binary_response_bytes
                .unwrap_or(self.max_binary_response_bytes),
            allowed_origins: overrides.allowed_origins.unwrap_or(self.allowed_origins),
            allow_all_origins: overrides.allow_all_origins.unwrap_or(self.allow_all_origins),
        }
    }
}

#[derive(Debug, Deserialize, Clone, Default)]
pub struct ConnectorConfigOverride {
    pub enabled: Option<bool>,
    pub connection_timeout_secs: Option<u64>,
    pub request_timeout_secs: Option<u64>,
    pub read_timeout_secs: Option<u64>,
    pub chunk_size: Option<usize>,
    pub max_binary_response_bytes: Option<u64>,
    pub allowed_origins: Option<Vec<String>>,
    pub allow_all_origins: Option<bool>,
}

#[cfg(test)]
mod tests {
    use super::{ConnectorConfig, ConnectorConfigOverride, DEFAULT_MAX_BINARY_RESPONSE_BYTES, GlobalConnectionTypes};
    use std::time::Duration;

    #[test]
    fn test_global_connection_types_lists_tenants() {
        let config: GlobalConnectionTypes = serde_json::from_str(r#"{"tenant-ids": ["dch", "global-a"]}"#).unwrap();
        assert_eq!(config.tenant_ids, vec!["dch", "global-a"]);
    }

    #[test]
    fn test_global_connection_types_rejects_empty_tenants() {
        for json in [
            r#"{"tenant-ids": []}"#,
            r#"{"tenant-ids": [""]}"#,
            r#"{"tenant-ids": [" "]}"#,
            r#"{"tenant-ids": [" opendatahub"]}"#,
        ] {
            assert!(
                serde_json::from_str::<GlobalConnectionTypes>(json).is_err(),
                "{json} should be rejected"
            );
        }
    }

    #[test]
    fn test_connector_config_defaults_to_ten_gibibytes() {
        let config: ConnectorConfig = serde_json::from_str("{}").unwrap();
        assert_eq!(config.max_binary_response_bytes, DEFAULT_MAX_BINARY_RESPONSE_BYTES);
        assert_eq!(config.max_binary_response_bytes, 10_737_418_240);
        assert_eq!(config.binary_response_limit(), Some(DEFAULT_MAX_BINARY_RESPONSE_BYTES));
        assert!(config.allowed_origins.is_empty());
        assert!(!config.allow_all_origins);
    }

    #[test]
    fn test_zero_limit_disables_binary_response_limit() {
        let config: ConnectorConfig = serde_json::from_str(r#"{"max_binary_response_bytes": 0}"#).unwrap();
        assert_eq!(config.max_binary_response_bytes, 0);
        assert_eq!(config.binary_response_limit(), None);
    }

    #[test]
    fn test_merge_inherits_unset_fields_from_default() {
        let merged = ConnectorConfig::default().merge(ConnectorConfigOverride {
            enabled: Some(false),
            ..ConnectorConfigOverride::default()
        });
        assert!(!merged.enabled);
        assert_eq!(merged.max_binary_response_bytes, DEFAULT_MAX_BINARY_RESPONSE_BYTES);
    }

    #[test]
    fn test_merge_override_wins_over_default() {
        let merged = ConnectorConfig::default().merge(ConnectorConfigOverride {
            max_binary_response_bytes: Some(1024),
            ..ConnectorConfigOverride::default()
        });
        assert_eq!(merged.max_binary_response_bytes, 1024);
        assert_eq!(merged.binary_response_limit(), Some(1024));
    }

    #[test]
    fn test_merge_zero_override_disables_limit() {
        let merged = ConnectorConfig::default().merge(ConnectorConfigOverride {
            max_binary_response_bytes: Some(0),
            ..ConnectorConfigOverride::default()
        });
        assert_eq!(merged.binary_response_limit(), None);
    }

    #[test]
    fn test_zero_read_timeout_inherits_default_section() {
        let default = ConnectorConfig {
            read_timeout_secs: 45,
            ..ConnectorConfig::default()
        };
        let merged = default.merge(ConnectorConfigOverride {
            read_timeout_secs: Some(0),
            ..ConnectorConfigOverride::default()
        });
        assert_eq!(merged.read_timeout(), Duration::from_secs(45));

        let unset = ConnectorConfig {
            read_timeout_secs: 0,
            ..ConnectorConfig::default()
        };
        assert_eq!(unset.read_timeout(), Duration::from_secs(30));
    }

    #[test]
    fn test_merge_uri_origin_policy() {
        let merged = ConnectorConfig::default().merge(ConnectorConfigOverride {
            allowed_origins: Some(vec!["https://example.com:443".to_string()]),
            allow_all_origins: Some(false),
            ..ConnectorConfigOverride::default()
        });
        assert_eq!(merged.allowed_origins, vec!["https://example.com:443"]);
        assert!(!merged.allow_all_origins);
    }
}
