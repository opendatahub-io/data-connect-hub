use actix_web::{App, HttpResponse, HttpServer, http::header, web};
use metrics::{Unit, counter, describe_counter, describe_gauge, describe_histogram, gauge, histogram};
use metrics_exporter_prometheus::{Matcher, PrometheusBuilder, PrometheusHandle};
use std::net::SocketAddr;
use std::sync::OnceLock;
use std::time::Duration;
use tracing::{error, info};

const FLIGHT_REQUESTS_TOTAL: &str = "dch_flight_requests_total";
const FLIGHT_REQUEST_DURATION_SECONDS: &str = "dch_flight_request_duration_seconds";
const FLIGHT_STREAM_IDLE_TIMEOUTS_TOTAL: &str = "dch_flight_stream_idle_timeouts_total";
const FLIGHT_REQUESTS_ACTIVE: &str = "dch_flight_requests_active";
const REQUEST_DURATION_BUCKETS: &[f64] = &[0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0];

static PROMETHEUS_HANDLE: OnceLock<PrometheusHandle> = OnceLock::new();
static METRICS_DESCRIBED: OnceLock<()> = OnceLock::new();

pub fn install_prometheus_recorder() -> anyhow::Result<()> {
    if PROMETHEUS_HANDLE.get().is_some() {
        return Ok(());
    }

    let handle = PrometheusBuilder::new()
        .set_buckets_for_metric(
            Matcher::Full(FLIGHT_REQUEST_DURATION_SECONDS.to_owned()),
            REQUEST_DURATION_BUCKETS,
        )
        .map_err(|error| anyhow::anyhow!("invalid Flight request duration buckets: {error}"))?
        .install_recorder()
        .map_err(|e| anyhow::anyhow!("failed to install Prometheus recorder: {e}"))?;

    // Best-effort set; if another thread won the race we can continue.
    let _ = PROMETHEUS_HANDLE.set(handle);
    METRICS_DESCRIBED.get_or_init(|| {
        describe_counter!(
            FLIGHT_REQUESTS_TOTAL,
            Unit::Count,
            "Total number of Flight requests by method/operation/status"
        );
        describe_histogram!(
            FLIGHT_REQUEST_DURATION_SECONDS,
            Unit::Seconds,
            "Flight request handler duration in seconds by method/operation/status. For streaming RPCs, this measures setup time before stream consumption."
        );
        describe_counter!(
            FLIGHT_STREAM_IDLE_TIMEOUTS_TOTAL,
            Unit::Count,
            "Number of Flight streams closed after waiting too long for downstream demand"
        );
        describe_gauge!(
            FLIGHT_REQUESTS_ACTIVE,
            Unit::Count,
            "Number of Flight requests currently being processed by method/operation"
        );
    });
    Ok(())
}

pub fn observe_rpc(method: &'static str, operation: &'static str, status: &'static str, duration: Duration) {
    // Metrics are disabled when the recorder is not installed.
    if PROMETHEUS_HANDLE.get().is_none() {
        return;
    }

    counter!(
        FLIGHT_REQUESTS_TOTAL,
        "method" => method,
        "operation" => operation,
        "status" => status
    )
    .increment(1);

    histogram!(
        FLIGHT_REQUEST_DURATION_SECONDS,
        "method" => method,
        "operation" => operation,
        "status" => status
    )
    .record(duration.as_secs_f64());
}

pub(crate) fn observe_stream_idle_timeout(operation: &'static str) {
    if PROMETHEUS_HANDLE.get().is_some() {
        counter!(FLIGHT_STREAM_IDLE_TIMEOUTS_TOTAL, "operation" => operation).increment(1);
    }
}

pub struct InFlightGuard {
    method: &'static str,
    operation: &'static str,
}

impl InFlightGuard {
    pub fn new(method: &'static str, operation: &'static str) -> Self {
        if PROMETHEUS_HANDLE.get().is_some() {
            gauge!(FLIGHT_REQUESTS_ACTIVE, "method" => method, "operation" => operation).increment(1.0);
        }
        Self { method, operation }
    }
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        if PROMETHEUS_HANDLE.get().is_some() {
            gauge!(FLIGHT_REQUESTS_ACTIVE, "method" => self.method, "operation" => self.operation).decrement(1.0);
        }
    }
}

fn render_prometheus() -> Option<String> {
    PROMETHEUS_HANDLE.get().map(PrometheusHandle::render)
}

async fn metrics_handler() -> HttpResponse {
    match render_prometheus() {
        Some(body) => HttpResponse::Ok()
            .insert_header((header::CONTENT_TYPE, "text/plain; version=0.0.4; charset=utf-8"))
            .body(body),
        None => HttpResponse::ServiceUnavailable().body("metrics recorder not installed\n"),
    }
}

pub fn spawn_metrics_server(address: String, port: u16) {
    std::thread::spawn(move || {
        let addr: SocketAddr = match format!("{address}:{port}").parse() {
            Ok(a) => a,
            Err(e) => {
                error!("invalid metrics listen address '{}:{}': {}", address, port, e);
                return;
            },
        };

        actix_web::rt::System::new().block_on(async move {
            let server =
                match HttpServer::new(|| App::new().route("/metrics", web::get().to(metrics_handler))).bind(addr) {
                    Ok(s) => s.run(),
                    Err(e) => {
                        error!("failed to bind metrics endpoint on {}: {}", addr, e);
                        return;
                    },
                };

            info!("Prometheus metrics endpoint listening on http://{}/metrics", addr);
            if let Err(e) = server.await {
                error!("metrics server terminated with error: {}", e);
            }
        });
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn flight_metrics_include_duration_buckets_and_stream_timeouts() {
        install_prometheus_recorder().unwrap();
        observe_rpc("test", "test", "OK", Duration::from_secs(1));
        observe_stream_idle_timeout("test");

        let body = render_prometheus().unwrap();
        assert!(body.contains(&format!(r#"{FLIGHT_STREAM_IDLE_TIMEOUTS_TOTAL}{{operation="test"}} 1"#)));
        assert!(body.contains(&format!("# TYPE {FLIGHT_REQUEST_DURATION_SECONDS} histogram")));
        assert!(body.contains(&format!("{FLIGHT_REQUEST_DURATION_SECONDS}_bucket{{")));
    }
}
