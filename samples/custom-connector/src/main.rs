mod connector;

use anyhow::Result;
use clap::Parser;
use commons::utils::audit::AuditConfig;
use commons::utils::{TraceConfig, log_trace_exporter};
use connector::SampleConnector;
use flight_service::flight::DataIngestionService;
use flight_service::flight::registry::ConnectorsRegistry;
use flight_service::utils::ConnectorsConfig;
use flight_service::{CommandLineArgs, configure_metrics, configure_tls, load_config, start_server};
use kube_utils::secrets::KubeSecretStore;
use pg_meta_store::store::PgMetaStore;
use std::sync::Arc;

fn build_connectors_registry(connectors: &ConnectorsConfig, audit: AuditConfig) -> ConnectorsRegistry {
    ConnectorsRegistry::new()
        .with_config(connectors.clone())
        .with_connector(Arc::new(SampleConnector::new(audit)))
}

#[tokio::main]
async fn main() -> Result<()> {
    let crypto_status = fips_utils::install_crypto_provider()?;

    let args = CommandLineArgs::parse();
    let config = load_config(args.config, args.secret_config)?;
    config.query.validate().map_err(|e| anyhow::anyhow!(e))?;

    let trace = TraceConfig::from_env();
    let audit = AuditConfig::from_env();
    let tracer_provider = commons::utils::init_tracing_json("custom-connector", args.json_logs, &trace)?;
    crypto_status.log();

    tracing::info!("Starting custom connector Flight service");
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

    let connectors_registry = Arc::new(build_connectors_registry(&config.connectors, audit));
    let secret_store = Arc::new(KubeSecretStore::try_default().await?);
    let query_options = commons::api::connector::QueryOptions {
        batch_size: config.query.batch_size,
    };

    let global_tenant_ids = config.global_connection_types.tenant_ids;
    let auth = config.auth;
    let meta_store = Arc::new(PgMetaStore::new(config.database, global_tenant_ids).await?);

    let service =
        DataIngestionService::new(connectors_registry, meta_store, secret_store, query_options).with_audit(audit);

    let server_result = start_server(builder, tls_acceptor, &auth, service, addr).await;
    tracing::info!("Custom connector Flight service stopped");

    if let Some(provider) = tracer_provider
        && let Err(e) = provider.shutdown()
    {
        tracing::warn!(error = %e, "Failed to flush traces on shutdown");
    }

    server_result
}
