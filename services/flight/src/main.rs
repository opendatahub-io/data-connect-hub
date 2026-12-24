use anyhow::Result;
use clap::Parser;
use commons::utils::audit::AuditConfig;
use commons::utils::{TraceConfig, init_tracing_json, log_trace_exporter};
#[cfg(feature = "elasticsearch")]
use elasticsearch_connector::ElasticsearchConnector;
use flight_service::flight::DataIngestionService;
use flight_service::flight::registry::ConnectorsRegistry;
use flight_service::flight::service::FlightDiscoveryClientConfig;
use flight_service::utils::ServerConfig;
use flight_service::{CommandLineArgs, configure_metrics, configure_tls, load_config, start_server};
use kube_utils::secrets::KubeSecretStore;
#[cfg(feature = "milvus")]
use milvus_connector::MilvusConnector;
#[cfg(feature = "neo4j")]
use neo4j_connector::Neo4jConnector;
use pg_meta_store::store::PgMetaStore;
#[cfg(feature = "postgres")]
use postgres_connector::PgConnector;
#[cfg(feature = "s3")]
use s3_connector::S3Connector;
#[cfg(feature = "sqlite")]
use sqlite_connector::SqliteConnector;
use std::sync::Arc;
use std::time::Duration;
#[cfg(feature = "uri")]
use uri_connector::UriConnector;

/// SERVICE_NAME identifies this service in exported traces.
const SERVICE_NAME: &str = "dch-flight-service";

#[allow(unused_variables)]
fn build_connectors_registry(config: &ServerConfig) -> ConnectorsRegistry {
    let cache = &config.ingestion_cache_pools;
    let connectors = &config.connectors;
    let cache_ttl = Duration::from_secs(cache.ttl_secs);
    let cache_idle = Duration::from_secs(cache.idle_secs);
    let cache_cap = cache.max_capacity;

    #[allow(unused_mut)]
    let mut registry = ConnectorsRegistry::new().with_config(connectors.clone());

    #[cfg(feature = "postgres")]
    {
        let pg = connectors.postgres();
        if pg.enabled {
            registry = registry.with_connector(Arc::new(PgConnector::new(cache_ttl, cache_idle, cache_cap, pg)));
        }
    }

    #[cfg(feature = "sqlite")]
    {
        let sqlite = connectors.sqlite();
        if sqlite.enabled {
            registry = registry.with_connector(Arc::new(SqliteConnector::new(sqlite)));
        }
    }

    #[cfg(feature = "s3")]
    {
        let s3 = connectors.s3();
        if s3.enabled {
            registry = registry.with_connector(Arc::new(S3Connector::new(cache_ttl, cache_idle, cache_cap, s3)));
        }
    }

    #[cfg(feature = "milvus")]
    {
        let milvus = connectors.milvus();
        if milvus.enabled {
            registry =
                registry.with_connector(Arc::new(MilvusConnector::new(cache_ttl, cache_idle, cache_cap, milvus)));
        }
    }

    #[cfg(feature = "elasticsearch")]
    {
        let es = connectors.elasticsearch();
        if es.enabled {
            registry = registry.with_connector(Arc::new(ElasticsearchConnector::new(
                cache_ttl, cache_idle, cache_cap, es,
            )));
        }
    }

    #[cfg(feature = "neo4j")]
    {
        let neo4j = connectors.neo4j();
        if neo4j.enabled {
            registry = registry.with_connector(Arc::new(Neo4jConnector::new(cache_ttl, cache_idle, cache_cap, neo4j)));
        }
    }

    #[cfg(feature = "uri")]
    {
        let uri = connectors.uri();
        if uri.enabled {
            registry = registry.with_connector(Arc::new(UriConnector::new(cache_ttl, cache_idle, cache_cap, uri)));
        }
    }

    registry
}

#[tokio::main]
async fn main() -> Result<()> {
    let crypto_status = fips_utils::install_crypto_provider()?;
    let args = CommandLineArgs::parse();
    let config = load_config(args.config, args.secret_config)?;
    config.query.validate().map_err(|e| anyhow::anyhow!(e))?;

    let trace = TraceConfig::from_env();
    let audit = AuditConfig::from_env();
    let tracer_provider = init_tracing_json(SERVICE_NAME, args.json_logs, &trace)?;

    crypto_status.log();

    tracing::info!("Starting DataConnectorHub Flight service");
    tracing::info!(
        audit_enabled = audit.enabled,
        audit_log_queries = audit.log_queries,
        "Audit logging is {}, query logging is {}",
        if audit.enabled { "enabled" } else { "disabled" },
        if audit.log_queries { "enabled" } else { "disabled" }
    );
    log_trace_exporter(&trace);

    let addr: std::net::SocketAddr = format!("{}:{}", config.server.address, config.server.port).parse()?;
    let builder = tonic::transport::Server::builder();
    let (builder, tls_acceptor) = configure_tls(builder, &config.tls).await?;
    configure_metrics(&config)?;

    let connectors_registry = Arc::new(build_connectors_registry(&config));
    let secret_store = Arc::new(KubeSecretStore::try_default().await?);
    let query_options = commons::api::connector::QueryOptions {
        batch_size: config.query.batch_size,
    };

    let global_tenant_ids = config.global_connection_types.tenant_ids;
    let auth = config.auth;
    let meta_store = Arc::new(PgMetaStore::new(config.database, global_tenant_ids).await?);

    let service = DataIngestionService::new(connectors_registry, meta_store.clone(), secret_store, query_options)
        .with_flight_discovery(meta_store)
        .with_flight_discovery_client(FlightDiscoveryClientConfig {
            ca_cert_path: "/etc/tls/ca/service-ca.crt".to_string(),
            token_path: "/var/run/secrets/kubernetes.io/serviceaccount/token".to_string(),
            timeout: std::time::Duration::from_secs(5),
            concurrency: 8,
        })
        .with_audit(audit);

    let server_result = start_server(builder, tls_acceptor, &auth, service, addr).await;
    tracing::info!("DataConnectorHub Flight service stopped");

    if let Some(provider) = tracer_provider
        && let Err(e) = provider.shutdown()
    {
        tracing::warn!(error = %e, "Failed to flush traces on shutdown");
    }

    server_result
}

#[cfg(test)]
mod tests {
    use super::*;
    use commons::utils::config::GlobalConnectionTypes;
    use flight_service::utils::{
        AuthConfig, ConnectorsConfig, IngestionCachePools, MetricsConfig, QueryConfig, Server, TlsConfig,
    };
    use pg_meta_store::store::{DatabaseConfig, DatabaseUrl};
    use std::collections::HashSet;

    fn server_config(connectors: ConnectorsConfig) -> ServerConfig {
        ServerConfig {
            server: Server {
                address: "127.0.0.1".to_string(),
                port: 0,
            },
            database: DatabaseConfig {
                url: DatabaseUrl::from("postgresql://localhost/test"),
            },
            ingestion_cache_pools: IngestionCachePools {
                max_capacity: 1,
                ttl_secs: 1,
                idle_secs: 1,
            },
            connectors,
            query: QueryConfig::default(),
            auth: AuthConfig::default(),
            metrics: MetricsConfig::default(),
            tls: TlsConfig::default(),
            global_connection_types: GlobalConnectionTypes::new(vec!["test".to_string()]),
        }
    }

    fn registry_names(registry: &ConnectorsRegistry) -> HashSet<String> {
        registry
            .get_supported_connectors()
            .into_iter()
            .map(|connector| connector.provider())
            .collect()
    }

    #[test]
    fn registry_with_default_disabled() {
        // With the default disabled, only explicitly enabled PostgreSQL is registered.
        let config_toml = r#"
[default]
enabled = false

[postgres]
enabled = true

[s3]
enabled = false
"#;
        let config = config::Config::builder()
            .add_source(config::File::from_str(config_toml, config::FileFormat::Toml))
            .build()
            .unwrap();
        let connectors: ConnectorsConfig = config.try_deserialize().unwrap();
        let registry = build_connectors_registry(&server_config(connectors));

        assert_eq!(registry_names(&registry), HashSet::from(["postgres".to_string()]));
    }

    #[test]
    fn registry_uses_effective_connector_read_timeouts() {
        let connectors: ConnectorsConfig = serde_json::from_value(serde_json::json!({
            "default": {"read_timeout_secs": 45},
            "postgres": {"read_timeout_secs": 5, "request_timeout_secs": 0},
            "s3": {"read_timeout_secs": 90},
            "sqlite": {"read_timeout_secs": 0},
            "custom": {"read_timeout_secs": 300}
        }))
        .unwrap();
        let registry = build_connectors_registry(&server_config(connectors));
        let mut providers: Vec<String> = registry
            .get_supported_connectors()
            .into_iter()
            .map(|connector| connector.provider())
            .collect();
        providers.extend(["custom".to_string(), "unconfigured".to_string()]);
        for provider in providers {
            let expected = match provider.as_str() {
                "postgres" => 5,
                "s3" => 90,
                "custom" => 300,
                _ => 45,
            };
            assert_eq!(
                registry.read_timeout(&provider),
                Duration::from_secs(expected),
                "{provider}"
            );
        }
    }

    #[test]
    fn registry_with_default_enabled() {
        // With the default enabled, unspecified connectors are registered and explicitly disabled S3 is omitted.
        let config_toml = r#"
[default]
enabled = true

[postgres]
enabled = true

[s3]
enabled = false
"#;
        let config = config::Config::builder()
            .add_source(config::File::from_str(config_toml, config::FileFormat::Toml))
            .build()
            .unwrap();
        let connectors: ConnectorsConfig = config.try_deserialize().unwrap();
        let registry = build_connectors_registry(&server_config(connectors));

        assert_eq!(
            registry_names(&registry),
            HashSet::from([
                "postgres".to_string(),
                "sqlite".to_string(),
                "milvus".to_string(),
                "elasticsearch".to_string(),
                "neo4j".to_string(),
                "uri".to_string(),
            ])
        );
    }
}
