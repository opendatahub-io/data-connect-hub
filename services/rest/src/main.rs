use actix_cors::Cors;
use actix_web::{App, HttpServer, middleware, web};
use clap::Parser;

use crate::rest::API_VERSION;
use crate::rest::endpoints::*;
use crate::rest::errors::{json_config, path_config, query_config};
use crate::rest::metrics::{install_prometheus_recorder, observe_http_request, spawn_metrics_server};
use crate::rest::middleware::{trace_request, validate_headers};
use crate::state::ApiService;
use crate::utils::ServerConfig;
use anyhow::Result;
use commons::api::storage::MetaStore;
use commons::utils::audit::AuditConfig;
use commons::utils::{TraceConfig, init_tracing_json, log_trace_exporter};
use config::{Config, File};
use kube_utils::secrets::KubeSecretStore;
use pg_meta_store::store::PgMetaStore;
use std::sync::Arc;

/// SERVICE_NAME identifies this service in exported traces.
const SERVICE_NAME: &str = "dch-rest-service";

mod auth;
mod clients;
mod rest;
#[allow(unused)]
mod state;
mod utils;

#[derive(Parser, Debug)]
#[command(author, version, about, long_about = None)]
struct CommandLineArgs {
    /// Enable JSON logs
    #[arg(short, long, default_value = "false")]
    json_logs: bool,

    /// Config file for this server
    #[arg(short, long, default_value = "config/config.toml")]
    config: String,

    /// Optional additional config file (e.g. a mounted Secret) merged on top
    /// of `config`; missing values here fall back to `config`.
    #[arg(long, default_value = "/secrets/secret-config.toml")]
    secret_config: String,
}

fn api_routes(cfg: &mut web::ServiceConfig, _service: Arc<ApiService>) {
    cfg.route("/health", web::get().to(health))
        .service(
            web::scope(&format!("/api/{API_VERSION}/data"))
                .wrap(middleware::from_fn(validate_headers))
                .wrap(middleware::from_fn(trace_request))
                .route("/connection-types", web::get().to(list_connection_types))
                .route("/connection-types", web::post().to(create_connection_type))
                .route("/connection-types/{id}", web::get().to(get_connection_type))
                .route("/connection-types/{id}", web::patch().to(patch_connection_type))
                .route("/connection-types/{id}", web::delete().to(delete_connection_type))
                .route("/connections", web::get().to(list_connections))
                .route("/connections", web::post().to(create_connection))
                .route("/connections/{id}", web::get().to(get_connection))
                .route("/connections/{id}", web::patch().to(patch_connection))
                .route("/connections/{id}", web::delete().to(delete_connection))
                .route(
                    "/connections/{id}/exports/secrets/{secret_name}",
                    web::put().to(export_connection),
                )
                .route("/connections/{id}/readiness", web::post().to(check_existent_connection))
                .route("/connections/{id}/binary", web::get().to(get_binary_data))
                .route("/test/credentials", web::post().to(test_credentials))
                .route("/flights", web::post().to(create_flight_service))
                .route("/flights", web::delete().to(delete_flight_service_by_name))
                .route("/flights/{id}", web::delete().to(delete_flight_service))
                .route("/flights/{id}", web::patch().to(patch_flight_service)),
        )
        .default_service(web::route().to(not_found));
}

fn load_config(config_file: String, secret_config_file: String) -> Result<ServerConfig> {
    let config = Config::builder()
        .add_source(File::with_name(config_file.as_str()))
        .add_source(File::with_name(secret_config_file.as_str()).required(false))
        .build()?;

    let config: ServerConfig = config.try_deserialize()?;
    Ok(config)
}

fn database_endpoint(url: &str) -> (Option<String>, Option<u16>) {
    let Ok(parsed) = url::Url::parse(url) else {
        return (None, None);
    };

    (parsed.host_str().map(str::to_owned), parsed.port())
}

/// log_server_config emits an allowlist of non-secret configuration fields at
/// startup. Credentials and the database URL are omitted; only its validated
/// host and explicit port are logged. `config_file` and `secret_config_file`
/// record where the values were loaded from.
fn log_server_config(config: &ServerConfig, config_file: &str, secret_config_file: &str) {
    let (database_host, database_port) = database_endpoint(config.database.url.expose());

    tracing::info!(
        config_file,
        secret_config_file,
        server = ?format!("{}:{}", config.server.address, config.server.port),
        database_host = ?database_host,
        database_port = ?database_port,
        sa_token_configured = config.server.sa_token_file.is_some(),
        flight_ca_cert_configured = config.flight_service.ca_cert.is_some(),
        metrics = ?(config.metrics.enabled, config.metrics.address.as_str(), config.metrics.port),
        auth = ?(config.auth.enabled, config.auth.cache_ttl_secs),
        tenants = ?config.global_connection_types.tenant_ids,
        "Loaded configuration parameters"
    );
}

/// log_secret_config_keys emits the parameter names read from the secret
/// config file without any values, so the Secret-mounted config can be
/// confirmed as loaded without its contents ever reaching the logs. A missing
/// or empty file is reported at debug level only.
fn log_secret_config_keys(config_file: &str, source: &str) {
    let parsed = Config::builder()
        .add_source(File::with_name(config_file).required(false))
        .build()
        .and_then(|c| c.try_deserialize::<serde_json::Value>());

    match parsed {
        Ok(params) => {
            let mut keys = Vec::new();
            collect_key_paths(&params, "", &mut keys);
            if keys.is_empty() {
                tracing::debug!(source, config_file, "No parameters found in config file");
                return;
            }
            tracing::info!(source, config_file, keys = ?keys, "Loaded configuration keys");
        },
        Err(e) => {
            tracing::warn!(source, config_file, error = %e, "Failed to read config file for logging");
        },
    }
}

/// collect_key_paths walks a parsed config value and records the dotted path
/// of every parameter it contains (for example `database.url`). Arrays are
/// treated as leaves, so a list value contributes its key once.
fn collect_key_paths(value: &serde_json::Value, prefix: &str, keys: &mut Vec<String>) {
    match value {
        serde_json::Value::Object(fields) => {
            for (key, value) in fields {
                let path = if prefix.is_empty() {
                    key.clone()
                } else {
                    format!("{prefix}.{key}")
                };
                collect_key_paths(value, &path, keys);
            }
        },
        _ => {
            if !prefix.is_empty() {
                keys.push(prefix.to_string());
            }
        },
    }
}

async fn read_ca_cert(config: &ServerConfig) -> Result<Option<Vec<u8>>, anyhow::Error> {
    match &config.flight_service.ca_cert {
        Some(path) => {
            tracing::info!(path, "Loading CA certificate for flight service TLS");
            Ok(Some(tokio::fs::read(path).await?))
        },
        None => {
            if config.server.sa_token_file.is_some() {
                tracing::warn!(
                    "sa-token-file is configured but ca-cert is not; \
                     the bearer token will be sent over plaintext HTTP"
                );
            }
            Ok(None)
        },
    }
}

/// cors_policy returns the CORS policy applied to every route.
///
/// The policy is deliberately wildcard-open. Authentication is enforced by
/// kube-rbac-proxy in front of the service, not by CORS, and browsers never
/// auto-attach the proxy's bearer tokens to cross-site requests, so hostile
/// JavaScript cannot make an authenticated call regardless. send_wildcard
/// without supports_credentials is the credential-proof variant: browsers
/// refuse credentialed responses when Access-Control-Allow-Origin is `*`.
/// The one proxy-unauthenticated route, /health, returns only a static
/// string. Restricting origins is not practical because browser clients
/// reach the service through gateway hostnames that differ per cluster.
fn cors_policy() -> Cors {
    Cors::default()
        .allow_any_origin()
        .send_wildcard()
        .allow_any_method()
        .allow_any_header()
}

#[actix_web::main]
async fn main() -> Result<()> {
    let crypto_status = fips_utils::install_crypto_provider()?;

    let args = CommandLineArgs::parse();
    let config = Arc::new(load_config(args.config.clone(), args.secret_config.clone())?);

    let trace = TraceConfig::from_env();
    let audit = AuditConfig::from_env();
    let tracer_provider = init_tracing_json(SERVICE_NAME, args.json_logs, &trace)?;

    crypto_status.log();

    tracing::info!("Starting DataConnectorHub API service");
    tracing::info!(
        audit_enabled = audit.enabled,
        audit_log_queries = audit.log_queries,
        "Audit logging is {}, query logging is {}",
        if audit.enabled { "enabled" } else { "disabled" },
        if audit.log_queries { "enabled" } else { "disabled" }
    );
    log_server_config(&config, &args.config, &args.secret_config);
    log_secret_config_keys(&args.secret_config, "--secret-config");
    log_trace_exporter(&trace);

    let pg_meta_store = Arc::new(
        PgMetaStore::new(
            config.database.clone(),
            config.global_connection_types.tenant_ids.clone(),
        )
        .await?,
    );
    let meta_store: Arc<dyn MetaStore + Send + Sync> = pg_meta_store.clone();

    let secret_store = KubeSecretStore::try_default().await?;

    let flight_ca_cert = read_ca_cert(&config).await?;

    let mut service = ApiService::new(
        meta_store,
        Arc::new(secret_store),
        flight_ca_cert,
        config.server.sa_token_file.clone(),
    )
    .with_trusted_flight_address(Some(config.flight_service.address.clone()));
    if config.auth.enabled {
        tracing::info!("Auth enabled (cache TTL: {}s)", config.auth.cache_ttl_secs);
        let auth_client = kube_utils::auth::KubeAuthClient::try_default(
            std::time::Duration::from_secs(config.auth.cache_ttl_secs),
            // kube-rbac-proxy strips the Authorization header, so the
            // rest-service never reviews request tokens and configures no
            // TokenReview audiences.
            Vec::new(),
        )
        .await?;
        service = service.with_authorizer(std::sync::Arc::new(auth_client));
    } else {
        tracing::warn!("Auth is DISABLED — secret references are not checked against the requester");
    }
    let service = Arc::new(service);

    let metrics_enabled = config.metrics.enabled;
    if metrics_enabled {
        tracing::info!(
            "Prometheus metrics enabled on {}:{}",
            config.metrics.address,
            config.metrics.port
        );
        install_prometheus_recorder()?;
        spawn_metrics_server(config.metrics.address.clone(), config.metrics.port)?;
    } else {
        tracing::info!("Prometheus metrics disabled");
    }

    let server = HttpServer::new(move || {
        let service = service.clone();
        let cors = cors_policy();

        App::new()
            .wrap(cors)
            .wrap(middleware::Condition::new(
                metrics_enabled,
                middleware::from_fn(observe_http_request),
            ))
            .app_data(web::Data::from(service.clone()))
            .app_data(web::Data::new(audit))
            .app_data(json_config())
            .app_data(query_config())
            .app_data(path_config())
            .configure(move |cfg| api_routes(cfg, service))
    })
    .bind((config.server.address.clone(), config.server.port))?
    .run();

    let server_result = server.await;

    if let Some(provider) = tracer_provider
        && let Err(e) = provider.shutdown()
    {
        tracing::warn!(error = %e, "Failed to flush traces on shutdown");
    }

    server_result?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{collect_key_paths, cors_policy, database_endpoint, log_secret_config_keys, log_server_config};
    use actix_web::{App, HttpResponse, web};
    use commons::utils::config::GlobalConnectionTypes;
    use pg_meta_store::store::{DatabaseConfig, DatabaseUrl};
    use std::io::Write;
    use std::sync::{Arc, Mutex};

    use crate::utils::{AuthConfig, FlightService, MetricsConfig, Server, ServerConfig};

    fn server_config(database_url: &str) -> ServerConfig {
        ServerConfig {
            server: Server {
                address: "127.0.0.1".to_string(),
                port: 8080,
                sa_token_file: None,
            },
            database: DatabaseConfig {
                url: DatabaseUrl::from(database_url),
            },
            global_connection_types: GlobalConnectionTypes::new(vec!["opendatahub".to_string()]),
            flight_service: FlightService {
                address: String::new(),
                ca_cert: None,
            },
            metrics: MetricsConfig::default(),
            auth: AuthConfig::default(),
        }
    }

    #[test]
    fn database_endpoint_returns_validated_host_and_port() {
        assert_eq!(
            database_endpoint("postgresql://user:secret@postgres:5432/hub"),
            (Some("postgres".to_string()), Some(5432))
        );
    }

    #[test]
    fn database_endpoint_suppresses_invalid_url() {
        assert_eq!(
            database_endpoint("postgresql://user:secret@postgres:invalid/hub"),
            (None, None)
        );
    }

    /// CaptureWriter collects formatted log output so tests can assert on
    /// what was actually emitted.
    #[derive(Clone)]
    struct CaptureWriter(Arc<Mutex<Vec<u8>>>);

    impl Write for CaptureWriter {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// Startup config logging emits only an explicit allowlist of non-secret
    /// fields, and secret config is logged as key names only. Sentinels stand
    /// in for real secrets, including one under a key name chosen to defeat
    /// any name-based redaction.
    #[test]
    fn config_logging_never_emits_secret_values() {
        let config = server_config("postgresql://dch:hunter2@postgres:5432/hub");

        let dir = tempfile::tempdir().unwrap();
        let secret_path = dir.path().join("secret-config.toml");
        std::fs::write(
            &secret_path,
            "[database]\nurl = \"postgresql://dch:hunter4@postgres:5432/hub\"\nadmin_dsn = \"hunter5\"\n",
        )
        .unwrap();

        let captured = Arc::new(Mutex::new(Vec::new()));
        let writer = CaptureWriter(captured.clone());
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_max_level(tracing::Level::TRACE)
            .with_writer(move || writer.clone())
            .finish();

        tracing::subscriber::with_default(subscriber, || {
            log_server_config(&config, "config.toml", "secret-config.toml");
            log_secret_config_keys(secret_path.to_str().unwrap(), "--secret-config");
        });

        let output = String::from_utf8(captured.lock().unwrap().clone()).unwrap();
        assert!(
            !output.contains("hunter2"),
            "typed log leaked the database password:\n{output}"
        );
        assert!(
            !output.contains("hunter4"),
            "secret-config log leaked the URL:\n{output}"
        );
        assert!(
            !output.contains("hunter5"),
            "secret-config log leaked a value:\n{output}"
        );
        assert!(
            !output.contains("postgresql://"),
            "startup config log leaked the database URL:\n{output}"
        );
        assert!(
            output.contains("database_host=Some(\"postgres\")"),
            "expected the validated database host in output:\n{output}"
        );
        assert!(
            output.contains("database_port=Some(5432)"),
            "expected the validated database port in output:\n{output}"
        );
        assert!(
            output.contains("database.url"),
            "expected key names in output:\n{output}"
        );
        assert!(output.contains("admin_dsn"), "expected key names in output:\n{output}");
    }

    #[test]
    fn collect_key_paths_reports_dotted_paths() {
        let value = serde_json::json!({
            "database": { "url": "secret" },
            "admin_dsn": "secret",
            "tenants": ["a", "b"]
        });
        let mut keys = Vec::new();
        collect_key_paths(&value, "", &mut keys);
        keys.sort();
        assert_eq!(keys, vec!["admin_dsn", "database.url", "tenants"]);
    }

    #[actix_web::test]
    async fn cors_policy_is_credential_proof() {
        // The wildcard policy is safe only without credentials: browsers
        // refuse credentialed responses when Access-Control-Allow-Origin is
        // `*`. Pin both headers so a future supports_credentials() addition
        // or policy change fails here instead of shipping silently.
        let app = actix_web::test::init_service(
            App::new()
                .wrap(cors_policy())
                .route("/health", web::get().to(|| async { HttpResponse::Ok().finish() })),
        )
        .await;

        let preflight = actix_web::test::TestRequest::default()
            .method(actix_web::http::Method::OPTIONS)
            .uri("/health")
            .insert_header(("Origin", "https://evil.example"))
            .insert_header(("Access-Control-Request-Method", "GET"))
            .to_request();

        let response = actix_web::test::call_service(&app, preflight).await;
        assert_eq!(response.status(), 200);
        assert_eq!(
            response
                .headers()
                .get("access-control-allow-origin")
                .and_then(|value| value.to_str().ok()),
            Some("*")
        );
        assert!(response.headers().get("access-control-allow-credentials").is_none());
    }
}
