use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use crate::query::UriRequest;
use arrow::array::BinaryArray;
use arrow::datatypes::{DataType as ArrowDataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use commons::api::connections::{DataConnectionResource, DataFormat};
use commons::api::connector::CredentialsResolver;
use commons::api::connector::{BinaryQuery, DataReader, FlightConnector, Query, QueryOptions, QueryOutput};
use commons::api::errors::ConnectorError;
use commons::utils::config::ConnectorConfig;
use format_readers::FileFormat;
use moka::future::Cache;

const KEY_URI: &str = "URI";
const KEY_TOKEN: &str = "TOKEN";
const KEY_USERNAME: &str = "USERNAME";
const KEY_PASSWORD: &str = "PASSWORD";
const KEY_CA_CERT: &str = "CA_CERT";

#[derive(Clone)]
struct UriClient {
    http: reqwest::Client,
    base_url: url::Url,
    auth: UriAuth,
}

#[derive(Clone)]
enum UriAuth {
    None,
    Token { token: String },
    Basic { username: String, password: String },
}

impl UriClient {
    fn request(&self, method: reqwest::Method, path: &str) -> Result<reqwest::RequestBuilder, ConnectorError> {
        let url = self
            .base_url
            .join(path)
            .map_err(|e| ConnectorError::InvalidRequest(format!("Invalid path '{path}': {e}")))?;
        if url.origin() != self.base_url.origin() || !url.path().starts_with(self.base_url.path()) {
            return Err(ConnectorError::InvalidRequest(format!(
                "Path '{path}' must not escape the base URI"
            )));
        }
        let mut req = self.http.request(method, url);
        match &self.auth {
            UriAuth::None => {},
            UriAuth::Token { token } => {
                req = req.bearer_auth(token);
            },
            UriAuth::Basic { username, password } => {
                req = req.basic_auth(username, Some(password));
            },
        }
        Ok(req)
    }
}

pub struct UriConnector {
    clients: Cache<String, UriClient>,
    config: ConnectorConfig,
}

impl UriConnector {
    pub fn new(cache_ttl: Duration, cache_idle: Duration, cache_max_capacity: u64, config: ConnectorConfig) -> Self {
        Self {
            clients: Cache::builder()
                .time_to_live(cache_ttl)
                .time_to_idle(cache_idle)
                .max_capacity(cache_max_capacity)
                .build(),
            config,
        }
    }
}

async fn build_client(
    credentials: &HashMap<String, String>,
    config: ConnectorConfig,
) -> Result<UriClient, ConnectorError> {
    let raw_url = credentials
        .get(KEY_URI)
        .cloned()
        .ok_or_else(|| ConnectorError::ConnectionError(format!("'{KEY_URI}' credential is required")))?;
    let mut base_url =
        url::Url::parse(&raw_url).map_err(|e| ConnectorError::ConnectionError(format!("Invalid URI: {e}")))?;
    validate_base_url(&base_url, &config)?;
    base_url.set_query(None);
    base_url.set_fragment(None);
    if !base_url.path().ends_with('/') {
        let normalized = format!("{}/", base_url.path());
        base_url.set_path(&normalized);
    }

    let mut builder = reqwest::Client::builder()
        .connect_timeout(config.connection_timeout())
        .read_timeout(config.read_timeout())
        .timeout(config.request_timeout())
        .redirect(reqwest::redirect::Policy::none())
        // Stated rather than inherited: every TLS backend reqwest can be built
        // against currently defaults to a 1.2 floor, but the connector's own
        // policy should be readable here instead of inferred from the backend.
        .min_tls_version(reqwest::tls::Version::TLS_1_2);

    if !config.allow_all_origins {
        // Proxy routing can resolve a different destination than the address
        // validated below, so restricted mode must always connect directly.
        builder = builder.no_proxy();
        let port = base_url
            .port_or_known_default()
            .ok_or_else(|| ConnectorError::ConnectionError("URI must include a port".to_string()))?;
        let host = base_url
            .host_str()
            .ok_or_else(|| ConnectorError::ConnectionError("URI must include a host".to_string()))?;
        let addresses = resolve_host(host, port, config.connection_timeout()).await?;
        if addresses.is_empty() {
            return Err(ConnectorError::ConnectionError(format!(
                "URI host '{host}' has no addresses"
            )));
        }
        for address in &addresses {
            if is_blocked_address(address.ip()) {
                return Err(ConnectorError::HostRestriction(format!(
                    "URI resolves to blocked address '{}'",
                    address.ip()
                )));
            }
        }
        builder = builder.resolve_to_addrs(host, &addresses);
    }

    if let Some(ca_pem) = credentials.get(KEY_CA_CERT) {
        builder = commons::utils::tls::add_root_certificates(builder, ca_pem)?;
    }

    let http = builder
        .build()
        .map_err(|e| ConnectorError::ConnectionError(format!("Failed to build HTTP client: {e}")))?;

    let auth = if let Some(token) = credentials.get(KEY_TOKEN) {
        UriAuth::Token { token: token.clone() }
    } else if let (Some(username), Some(password)) = (credentials.get(KEY_USERNAME), credentials.get(KEY_PASSWORD)) {
        UriAuth::Basic {
            username: username.clone(),
            password: password.clone(),
        }
    } else {
        UriAuth::None
    };

    Ok(UriClient { http, base_url, auth })
}

fn validate_base_url(base_url: &url::Url, config: &ConnectorConfig) -> Result<(), ConnectorError> {
    validate_policy(config)?;
    if !matches!(base_url.scheme(), "http" | "https") {
        return Err(ConnectorError::ConnectionError(
            "URI scheme must be http or https".to_string(),
        ));
    }
    if base_url.host_str().is_none() || base_url.username() != "" || base_url.password().is_some() {
        return Err(ConnectorError::ConnectionError(
            "URI must contain a host and must not contain user credentials".to_string(),
        ));
    }
    if base_url.query().is_some() || base_url.fragment().is_some() {
        return Err(ConnectorError::ConnectionError(
            "URI must not contain a query or fragment".to_string(),
        ));
    }
    if config.allow_all_origins {
        tracing::warn!("URI connector allow_all_origins is enabled; outbound HTTP(S) destinations are unrestricted");
        return Ok(());
    }
    if config.allowed_origins.is_empty() {
        return Err(ConnectorError::HostRestriction(
            "URI origin is not allowed: allowed_origins is empty".to_string(),
        ));
    }
    let origin = origin_key(base_url)?;
    let allowed = config
        .allowed_origins
        .iter()
        .map(|raw| parse_origin(raw).and_then(|url| origin_key(&url)))
        .collect::<Result<Vec<_>, _>>()?;
    if allowed.iter().any(|allowed| allowed == &origin) {
        Ok(())
    } else {
        Err(ConnectorError::HostRestriction(format!(
            "URI origin '{origin}' is not in allowed_origins"
        )))
    }
}

fn validate_policy(config: &ConnectorConfig) -> Result<(), ConnectorError> {
    if config.allow_all_origins && !config.allowed_origins.is_empty() {
        return Err(ConnectorError::ConnectionError(
            "allow_all_origins and allowed_origins are mutually exclusive".to_string(),
        ));
    }
    for raw in &config.allowed_origins {
        parse_origin(raw)?;
    }
    Ok(())
}

fn parse_origin(raw: &str) -> Result<url::Url, ConnectorError> {
    let origin = url::Url::parse(raw)
        .map_err(|e| ConnectorError::ConnectionError(format!("Invalid allowed origin '{raw}': {e}")))?;
    if !matches!(origin.scheme(), "http" | "https")
        || origin.host_str().is_none()
        || origin.username() != ""
        || origin.password().is_some()
        || origin.query().is_some()
        || origin.fragment().is_some()
        || (origin.path() != "" && origin.path() != "/")
    {
        return Err(ConnectorError::ConnectionError(format!(
            "Allowed origin '{raw}' must be an HTTP(S) origin without credentials, query, fragment, or path"
        )));
    }
    Ok(origin)
}

fn origin_key(url: &url::Url) -> Result<String, ConnectorError> {
    let host = url
        .host_str()
        .ok_or_else(|| ConnectorError::ConnectionError("URI must include a host".to_string()))?;
    let port = url
        .port_or_known_default()
        .ok_or_else(|| ConnectorError::ConnectionError("URI must include a port".to_string()))?;
    Ok(format!(
        "{}://{}:{port}",
        url.scheme().to_ascii_lowercase(),
        host.to_ascii_lowercase()
    ))
}

async fn resolve_host(host: &str, port: u16, timeout: Duration) -> Result<Vec<SocketAddr>, ConnectorError> {
    let literal = host
        .strip_prefix('[')
        .and_then(|host| host.strip_suffix(']'))
        .unwrap_or(host);
    if let Ok(ip) = literal.parse::<IpAddr>() {
        return Ok(vec![SocketAddr::new(ip, port)]);
    }
    let addresses = tokio::time::timeout(timeout, tokio::net::lookup_host((host, port)))
        .await
        .map_err(|_| ConnectorError::ConnectionError(format!("Timed out resolving URI host '{host}'")))?
        .map_err(|e| ConnectorError::ConnectionError(format!("Failed to resolve URI host '{host}': {e}")))?;
    Ok(addresses.collect())
}

fn is_blocked_address(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => {
            ip.octets() == [100, 100, 100, 200]
                || ip.is_loopback()
                || ip.is_link_local()
                || ip.is_unspecified()
                || ip.is_multicast()
        },
        IpAddr::V6(ip) => {
            let segments = ip.segments();
            ip.to_ipv4()
                .is_some_and(|mapped| is_blocked_address(IpAddr::V4(mapped)))
                || segments == [0xfd00, 0x0ec2, 0, 0, 0, 0, 0, 0x0254]
                || ip.is_loopback()
                || ip.is_unspecified()
                || ip.is_multicast()
                || (segments[0] & 0xffc0) == 0xfe80
        },
    }
}

const PROVIDER: &str = "uri";

#[async_trait::async_trait]
impl FlightConnector for UriConnector {
    fn provider(&self) -> String {
        PROVIDER.to_string()
    }

    fn description(&self) -> String {
        "URI connector".to_string()
    }

    fn supported_formats(&self) -> Vec<DataFormat> {
        vec![DataFormat::Tabular, DataFormat::Binary]
    }

    #[tracing::instrument(
        skip_all,
        fields(
        connector.provider = PROVIDER,
        connection.id = %data_connection.metadata.id,
        )
    )]
    async fn get_reader(
        &self,
        data_connection: &DataConnectionResource,
        credentials_resolver: &dyn CredentialsResolver,
    ) -> Result<Arc<dyn DataReader>, ConnectorError> {
        let cache_key = data_connection.metadata.id.clone();

        let client = self
            .clients
            .try_get_with(cache_key, async {
                let credentials = credentials_resolver.resolve(data_connection).await?;
                build_client(&credentials, self.config.clone()).await
            })
            .await
            .map_err(|e| Arc::try_unwrap(e).unwrap_or_else(|arc| (*arc).clone()))?;

        Ok(Arc::new(UriReader {
            client,
            binary_limit: self.config.binary_response_limit(),
            cached_response: tokio::sync::Mutex::new(None),
        }))
    }
}

struct UriReader {
    client: UriClient,
    binary_limit: Option<u64>,
    cached_response: tokio::sync::Mutex<Option<CachedResponse>>,
}

struct CachedResponse {
    format: FileFormat,
    bytes: bytes::Bytes,
}

const MAX_RESPONSE_BYTES: u64 = 128 * 1024 * 1024;

fn detect_format(
    content_type: Option<&reqwest::header::HeaderValue>,
    request: &UriRequest,
) -> Result<FileFormat, ConnectorError> {
    if let Some(fmt) = &request.format {
        return FileFormat::from_format_str(fmt);
    }

    if let Some(ct) = content_type {
        let ct_str = ct
            .to_str()
            .map_err(|e| ConnectorError::ConnectionError(format!("Invalid HTTP Content-Type header: {e}")))?;
        if let Ok(format) = FileFormat::from_content_type(ct_str) {
            return Ok(format);
        }
    }

    if let Ok(format) = FileFormat::detect(&request.path, None) {
        return Ok(format);
    }

    Err(ConnectorError::ConnectionError(
        "Cannot determine response format. Set 'format' in query or ensure the server returns a recognized Content-Type header.".to_string(),
    ))
}

async fn fetch_response(client: &UriClient, request: &UriRequest) -> Result<CachedResponse, ConnectorError> {
    let response = client
        .request(reqwest::Method::GET, &request.path)?
        .send()
        .await
        .map_err(|e| ConnectorError::ConnectionError(format!("HTTP request failed: {e}")))?;

    let status = response.status();
    if !status.is_success() {
        let body = response.text().await.unwrap_or_default();
        return Err(ConnectorError::ConnectionError(format!(
            "HTTP request failed (status {status}): {body}"
        )));
    }

    let format = detect_format(response.headers().get(reqwest::header::CONTENT_TYPE), request)?;

    if let Some(len) = response.content_length()
        && len > MAX_RESPONSE_BYTES
    {
        return Err(ConnectorError::ConnectionError(format!(
            "Response too large ({len} bytes, limit {MAX_RESPONSE_BYTES})"
        )));
    }

    let bytes = response
        .bytes()
        .await
        .map_err(|e| ConnectorError::ConnectionError(format!("Failed to read response: {e}")))?;

    if bytes.len() as u64 > MAX_RESPONSE_BYTES {
        return Err(ConnectorError::ConnectionError(format!(
            "Response too large ({} bytes, limit {MAX_RESPONSE_BYTES})",
            bytes.len()
        )));
    }

    Ok(CachedResponse { format, bytes })
}

/// The response's advertised `Content-Length`, unlike
/// `reqwest::Response::content_length`, which reports `0` for bodiless `HEAD`
/// responses regardless of the header.
fn advertised_content_length(response: &reqwest::Response) -> Option<u64> {
    response
        .headers()
        .get(reqwest::header::CONTENT_LENGTH)?
        .to_str()
        .ok()?
        .trim()
        .parse()
        .ok()
}

#[async_trait::async_trait]
impl DataReader for UriReader {
    fn provider(&self) -> String {
        PROVIDER.to_string()
    }

    #[tracing::instrument(skip_all, fields(connector.provider = PROVIDER))]
    async fn schema(&self, query: &str) -> Result<Arc<Query>, ConnectorError> {
        let request = UriRequest::parse(query)?;
        let cached = fetch_response(&self.client, &request).await?;

        // The response is already buffered in full, so the readers are fed
        // from memory rather than through an object-storage reader.
        let schema = match cached.format {
            FileFormat::Json => format_readers::read_json_schema(&cached.bytes, request.data_path.as_deref())?,
            FileFormat::Csv => format_readers::read_csv_schema_bytes(&cached.bytes)?,
            FileFormat::JsonLines => format_readers::read_jsonl_schema_bytes(&cached.bytes)?,
            FileFormat::Parquet => format_readers::read_parquet_schema_bytes(cached.bytes.clone()).await?,
        };

        *self.cached_response.lock().await = Some(cached);
        Ok(Arc::new(Query::new(query.to_owned(), Arc::new(schema))))
    }

    #[tracing::instrument(skip_all, fields(connector.provider = PROVIDER, batch_size = options.batch_size))]
    async fn read_tabular(&self, view: Arc<Query>, options: &QueryOptions) -> QueryOutput {
        let request = UriRequest::parse(&view.query)?;
        let schema = view.schema.clone();
        let client = self.client.clone();
        let batch_size = options.batch_size;
        let cached = self.cached_response.lock().await.take();

        let resp = match cached {
            Some(c) => c,
            None => fetch_response(&client, &request).await?,
        };

        match resp.format {
            FileFormat::Json => {
                format_readers::read_json_batches(resp.bytes.to_vec(), schema, batch_size, request.data_path.as_deref())
            },
            FileFormat::Csv => format_readers::read_csv_batches_bytes(resp.bytes, &schema, batch_size).await,
            FileFormat::JsonLines => format_readers::read_jsonl_batches_bytes(resp.bytes, &schema, batch_size).await,
            FileFormat::Parquet => format_readers::read_parquet_batches_bytes(resp.bytes, batch_size).await,
        }
    }

    #[tracing::instrument(skip_all, fields(connector.provider = PROVIDER, storage.object.path = %query.path))]
    async fn can_read_binary(&self, query: Arc<BinaryQuery>) -> Result<(), ConnectorError> {
        let response = self
            .client
            .request(reqwest::Method::HEAD, &query.path)?
            .send()
            .await
            .map_err(|e| ConnectorError::ConnectionError(format!("HTTP HEAD failed: {e}")))?;

        let status = response.status();
        if status == reqwest::StatusCode::NOT_FOUND {
            return Err(ConnectorError::NotFound(format!("'{}' not found", query.path)));
        }
        if !status.is_success() {
            return Err(ConnectorError::IOError(format!(
                "Cannot read '{}': HTTP {status}",
                query.path
            )));
        }
        if let Some(limit) = self.binary_limit
            && let Some(length) = advertised_content_length(&response)
            && length > limit
        {
            return Err(ConnectorError::ResponseTooLarge(format!(
                "'{}' is {length} bytes, exceeding the binary download limit of {limit} bytes",
                query.path
            )));
        }
        Ok(())
    }

    #[tracing::instrument(skip_all, fields(connector.provider = PROVIDER, storage.object.path = %query.path))]
    async fn read_binary(&self, query: Arc<BinaryQuery>) -> QueryOutput {
        let response = self
            .client
            .request(reqwest::Method::GET, &query.path)?
            .timeout(Duration::from_secs(24 * 60 * 60))
            .send()
            .await
            .map_err(|e| ConnectorError::ConnectionError(format!("HTTP request failed: {e}")))?;

        let status = response.status();
        if status == reqwest::StatusCode::NOT_FOUND {
            return Err(ConnectorError::NotFound(format!("'{}' not found", query.path)));
        }
        if !status.is_success() {
            let body = response.text().await.unwrap_or_default();
            return Err(ConnectorError::ConnectionError(format!(
                "HTTP request failed (status {status}): {body}"
            )));
        }

        if let Some(limit) = self.binary_limit
            && let Some(length) = advertised_content_length(&response)
            && length > limit
        {
            return Err(ConnectorError::ResponseTooLarge(format!(
                "'{}' is {length} bytes, exceeding the binary download limit of {limit} bytes",
                query.path
            )));
        }

        let schema = Arc::new(Schema::new(vec![Field::new("data", ArrowDataType::Binary, false)]));

        let mut byte_stream = response.bytes_stream();
        let limit = self.binary_limit;
        let mut received: u64 = 0;

        let stream = async_stream::try_stream! {
            use futures::StreamExt;
            while let Some(result) = byte_stream.next().await {
                let chunk = result
                    .map_err(|e| ConnectorError::IOError(format!("Stream read error: {e}")))?;
                if let Some(limit) = limit {
                    received += chunk.len() as u64;
                    if received > limit {
                        Err(ConnectorError::ResponseTooLarge(format!(
                            "'{}' exceeds the binary download limit of {limit} bytes",
                            query.path
                        )))?;
                    }
                }
                let data: &[u8] = &chunk;
                let array = BinaryArray::from_vec(vec![data]);
                let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(array)])
                    .map_err(|e| ConnectorError::IOError(format!("Failed to create batch: {e}")))?;
                yield batch;
            }
        };

        Ok(Box::pin(stream))
    }

    #[tracing::instrument(skip_all, fields(connector.provider = PROVIDER))]
    async fn check_connection(&self) -> Result<(), ConnectorError> {
        let response = self
            .client
            .request(reqwest::Method::HEAD, "")?
            .send()
            .await
            .map_err(|e| ConnectorError::ConnectionError(format!("Connection test failed: {e}")))?;

        let status = response.status();
        if status == reqwest::StatusCode::UNAUTHORIZED || status == reqwest::StatusCode::FORBIDDEN {
            return Err(ConnectorError::ConnectionError(format!(
                "Authentication failed (HTTP {status})"
            )));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Array;
    use reqwest::header::HeaderValue;

    fn test_config() -> ConnectorConfig {
        ConnectorConfig {
            allow_all_origins: true,
            ..ConnectorConfig::default()
        }
    }

    #[test]
    fn test_connector_provider() {
        let connector = UriConnector::new(
            Duration::from_secs(300),
            Duration::from_secs(60),
            100,
            ConnectorConfig::default(),
        );
        assert_eq!(connector.provider(), "uri");
    }

    /// `CA_CERT` may be a PEM bundle (intermediate plus root, or service CA plus
    /// ingress CA). The client must trust every certificate in it, not only the
    /// first one.
    #[tokio::test]
    async fn test_build_client_trusts_every_ca_in_bundle() {
        let server = test_support::spawn_https_server_issued_by_second_ca().await;
        let creds = HashMap::from([
            (KEY_URI.to_string(), server.url.clone()),
            (KEY_CA_CERT.to_string(), server.ca_bundle_pem),
        ]);
        let client = build_client(&creds, test_config()).await.unwrap();

        let response = client
            .request(reqwest::Method::GET, "")
            .unwrap()
            .send()
            .await
            .expect("server issued by the second CA in CA_CERT must be trusted");
        assert!(response.status().is_success(), "status: {}", response.status());
    }

    /// A blank `CA_CERT` is how an unset optional credential arrives from a
    /// secret: the connection must fall through to the default trust store
    /// rather than fail. The handling lives in `commons::utils::tls`; this
    /// guards that the connector routes `CA_CERT` through it.
    ///
    /// Input that is non-blank but carries no certificate is rejected there
    /// too, and covered by that crate's tests.
    #[tokio::test]
    async fn test_build_client_ignores_blank_ca_cert() {
        let creds = HashMap::from([
            (KEY_URI.to_string(), "https://example.com".to_string()),
            (KEY_CA_CERT.to_string(), "   \n".to_string()),
        ]);
        assert!(build_client(&creds, test_config()).await.is_ok());
    }

    #[tokio::test]
    async fn test_build_client_no_auth() {
        let creds = HashMap::from([(KEY_URI.to_string(), "http://example.com".to_string())]);
        let client = build_client(&creds, test_config()).await.unwrap();
        assert_eq!(client.base_url.as_str(), "http://example.com/");
        assert!(matches!(client.auth, UriAuth::None));
    }

    #[tokio::test]
    async fn test_build_client_token_auth() {
        let creds = HashMap::from([
            (KEY_URI.to_string(), "http://example.com".to_string()),
            (KEY_TOKEN.to_string(), "my-token".to_string()),
        ]);
        let client = build_client(&creds, test_config()).await.unwrap();
        assert!(matches!(client.auth, UriAuth::Token { .. }));
    }

    #[tokio::test]
    async fn test_build_client_basic_auth() {
        let creds = HashMap::from([
            (KEY_URI.to_string(), "http://example.com".to_string()),
            (KEY_USERNAME.to_string(), "user".to_string()),
            (KEY_PASSWORD.to_string(), "pass".to_string()),
        ]);
        let client = build_client(&creds, test_config()).await.unwrap();
        assert!(matches!(client.auth, UriAuth::Basic { .. }));
    }

    #[tokio::test]
    async fn test_build_client_token_takes_precedence() {
        let creds = HashMap::from([
            (KEY_URI.to_string(), "http://example.com".to_string()),
            (KEY_TOKEN.to_string(), "my-token".to_string()),
            (KEY_USERNAME.to_string(), "user".to_string()),
            (KEY_PASSWORD.to_string(), "pass".to_string()),
        ]);
        let client = build_client(&creds, test_config()).await.unwrap();
        assert!(matches!(client.auth, UriAuth::Token { .. }));
    }

    #[tokio::test]
    async fn test_build_client_missing_uri() {
        let creds = HashMap::new();
        assert!(build_client(&creds, ConnectorConfig::default()).await.is_err());
    }

    #[tokio::test]
    async fn test_build_client_denies_origins_by_default() {
        let creds = HashMap::from([(KEY_URI.to_string(), "https://example.com".to_string())]);
        let err = match build_client(&creds, ConnectorConfig::default()).await {
            Ok(_) => panic!("expected the default policy to deny the origin"),
            Err(err) => err,
        };
        assert!(err.message().contains("allowed_origins is empty"));
    }

    #[tokio::test]
    async fn test_build_client_allows_exact_private_ip_origin() {
        let creds = HashMap::from([(KEY_URI.to_string(), "http://10.20.30.40:8080".to_string())]);
        let config = ConnectorConfig {
            allowed_origins: vec!["http://10.20.30.40:8080".to_string()],
            ..ConnectorConfig::default()
        };
        assert!(build_client(&creds, config).await.is_ok());
    }

    #[tokio::test]
    async fn test_build_client_allows_exact_private_ipv6_origin() {
        let creds = HashMap::from([(KEY_URI.to_string(), "http://[fd00::10]:8080".to_string())]);
        let config = ConnectorConfig {
            allowed_origins: vec!["http://[fd00::10]:8080".to_string()],
            ..ConnectorConfig::default()
        };
        assert!(build_client(&creds, config).await.is_ok());
    }

    #[tokio::test]
    async fn test_build_client_rejects_loopback_even_when_allowlisted() {
        let creds = HashMap::from([(KEY_URI.to_string(), "http://127.0.0.1:8080".to_string())]);
        let config = ConnectorConfig {
            allowed_origins: vec!["http://127.0.0.1:8080".to_string()],
            ..ConnectorConfig::default()
        };
        let err = match build_client(&creds, config).await {
            Ok(_) => panic!("expected loopback to be blocked"),
            Err(err) => err,
        };
        assert!(err.message().contains("blocked address"));
    }

    #[tokio::test]
    async fn test_build_client_rejects_alibaba_metadata_even_when_allowlisted() {
        let creds = HashMap::from([(KEY_URI.to_string(), "http://100.100.100.200:80".to_string())]);
        let config = ConnectorConfig {
            allowed_origins: vec!["http://100.100.100.200:80".to_string()],
            ..ConnectorConfig::default()
        };
        let err = match build_client(&creds, config).await {
            Ok(_) => panic!("expected Alibaba metadata address to be blocked"),
            Err(err) => err,
        };
        assert!(err.message().contains("blocked address"));
    }

    #[tokio::test]
    async fn test_build_client_rejects_aws_ipv6_metadata_even_when_allowlisted() {
        let creds = HashMap::from([(KEY_URI.to_string(), "http://[fd00:ec2::254]:80".to_string())]);
        let config = ConnectorConfig {
            allowed_origins: vec!["http://[fd00:ec2::254]:80".to_string()],
            ..ConnectorConfig::default()
        };
        let err = match build_client(&creds, config).await {
            Ok(_) => panic!("expected AWS IPv6 metadata address to be blocked"),
            Err(err) => err,
        };
        assert!(err.message().contains("blocked address"));
    }

    #[tokio::test]
    async fn test_build_client_rejects_non_http_scheme() {
        let creds = HashMap::from([(KEY_URI.to_string(), "ftp://example.com".to_string())]);
        let config = ConnectorConfig {
            allow_all_origins: true,
            ..ConnectorConfig::default()
        };
        let err = match build_client(&creds, config).await {
            Ok(_) => panic!("expected the non-HTTP scheme to be rejected"),
            Err(err) => err,
        };
        assert!(err.message().contains("scheme must be http or https"));
    }

    #[test]
    fn test_detect_format_from_content_type_json() {
        let request = UriRequest {
            path: "api/data".to_string(),
            data_path: None,
            format: None,
        };
        let ct = HeaderValue::from_static("application/json; charset=utf-8");
        assert_eq!(detect_format(Some(&ct), &request).unwrap(), FileFormat::Json);
    }

    #[test]
    fn test_detect_format_from_content_type_json_suffix() {
        let request = UriRequest {
            path: "api/data".to_string(),
            data_path: None,
            format: None,
        };
        let ct = HeaderValue::from_static("application/problem+json");
        assert_eq!(detect_format(Some(&ct), &request).unwrap(), FileFormat::Json);
    }

    #[test]
    fn test_detect_format_from_content_type_csv() {
        let request = UriRequest {
            path: "api/data".to_string(),
            data_path: None,
            format: None,
        };
        let ct = HeaderValue::from_static("text/csv");
        assert_eq!(detect_format(Some(&ct), &request).unwrap(), FileFormat::Csv);
    }

    #[test]
    fn test_detect_format_from_content_type_ndjson() {
        let request = UriRequest {
            path: "api/data".to_string(),
            data_path: None,
            format: None,
        };
        let ct = HeaderValue::from_static("application/x-ndjson");
        assert_eq!(detect_format(Some(&ct), &request).unwrap(), FileFormat::JsonLines);
    }

    #[test]
    fn test_detect_format_from_content_type_parquet() {
        let request = UriRequest {
            path: "api/data".to_string(),
            data_path: None,
            format: None,
        };
        let ct = HeaderValue::from_static("application/vnd.apache.parquet");
        assert_eq!(detect_format(Some(&ct), &request).unwrap(), FileFormat::Parquet);
    }

    #[test]
    fn test_detect_format_explicit_overrides_content_type() {
        let request = UriRequest {
            path: "api/data".to_string(),
            data_path: None,
            format: Some("csv".to_string()),
        };
        let ct = HeaderValue::from_static("application/json");
        assert_eq!(detect_format(Some(&ct), &request).unwrap(), FileFormat::Csv);
    }

    #[test]
    fn test_detect_format_falls_back_to_path_extension() {
        let request = UriRequest {
            path: "data/file.parquet".to_string(),
            data_path: None,
            format: None,
        };
        let ct = HeaderValue::from_static("application/octet-stream");
        assert_eq!(detect_format(Some(&ct), &request).unwrap(), FileFormat::Parquet);
    }

    #[test]
    fn test_detect_format_no_content_type_uses_path() {
        let request = UriRequest {
            path: "data/file.csv".to_string(),
            data_path: None,
            format: None,
        };
        assert_eq!(detect_format(None, &request).unwrap(), FileFormat::Csv);
    }

    #[test]
    fn test_detect_format_fails_when_ambiguous() {
        let request = UriRequest {
            path: "api/data".to_string(),
            data_path: None,
            format: None,
        };
        let ct = HeaderValue::from_static("application/octet-stream");
        assert!(detect_format(Some(&ct), &request).is_err());
    }

    #[tokio::test]
    async fn test_url_join_relative_path() {
        let creds = HashMap::from([(KEY_URI.to_string(), "http://example.com".to_string())]);
        let client = build_client(&creds, test_config()).await.unwrap();
        let req = client.request(reqwest::Method::GET, "api/data").unwrap();
        assert_eq!(req.build().unwrap().url().as_str(), "http://example.com/api/data");
    }

    #[tokio::test]
    async fn test_url_join_trailing_slash_base() {
        let creds = HashMap::from([(KEY_URI.to_string(), "http://example.com/".to_string())]);
        let client = build_client(&creds, test_config()).await.unwrap();
        let req = client.request(reqwest::Method::GET, "api/data").unwrap();
        assert_eq!(req.build().unwrap().url().as_str(), "http://example.com/api/data");
    }

    #[tokio::test]
    async fn test_url_join_base_with_path_prefix() {
        let creds = HashMap::from([(KEY_URI.to_string(), "http://example.com/v1".to_string())]);
        let client = build_client(&creds, test_config()).await.unwrap();
        let req = client.request(reqwest::Method::GET, "data").unwrap();
        assert_eq!(req.build().unwrap().url().as_str(), "http://example.com/v1/data");
    }

    #[tokio::test]
    async fn test_url_rejects_absolute_url_with_scheme() {
        let creds = HashMap::from([(KEY_URI.to_string(), "http://example.com".to_string())]);
        let client = build_client(&creds, test_config()).await.unwrap();
        let err = client
            .request(reqwest::Method::GET, "https://evil.com/steal")
            .unwrap_err();
        assert!(err.to_string().contains("escape the base URI"));
    }

    #[tokio::test]
    async fn test_url_scheme_colon_treated_as_relative() {
        let creds = HashMap::from([(KEY_URI.to_string(), "http://example.com".to_string())]);
        let client = build_client(&creds, test_config()).await.unwrap();
        let req = client.request(reqwest::Method::GET, "http:evil.com").unwrap();
        assert_eq!(req.build().unwrap().url().host_str(), Some("example.com"));
    }

    #[tokio::test]
    async fn test_url_rejects_different_port() {
        let creds = HashMap::from([(KEY_URI.to_string(), "http://example.com:8080".to_string())]);
        let client = build_client(&creds, test_config()).await.unwrap();
        let err = client
            .request(reqwest::Method::GET, "http://example.com:9090/x")
            .unwrap_err();
        assert!(err.to_string().contains("escape the base URI"));
    }

    #[tokio::test]
    async fn test_url_rejects_path_escape() {
        let creds = HashMap::from([(KEY_URI.to_string(), "http://example.com/v1".to_string())]);
        let client = build_client(&creds, test_config()).await.unwrap();
        let err = client
            .request(reqwest::Method::GET, "http://example.com/admin")
            .unwrap_err();
        assert!(err.to_string().contains("escape the base URI"));
    }

    async fn make_binary_reader(url: String, max_binary_response_bytes: u64) -> UriReader {
        let creds = HashMap::from([(KEY_URI.to_string(), url)]);
        let config = ConnectorConfig {
            max_binary_response_bytes,
            allow_all_origins: true,
            ..ConnectorConfig::default()
        };
        let client = build_client(&creds, config.clone()).await.unwrap();
        UriReader {
            client,
            binary_limit: config.binary_response_limit(),
            cached_response: tokio::sync::Mutex::new(None),
        }
    }

    fn canned_binary_response(body: &[u8], content_length: bool) -> test_support::CannedHttpResponse {
        let mut headers = Vec::new();
        if content_length {
            headers.push(("content-length".to_string(), body.len().to_string()));
        }
        test_support::CannedHttpResponse {
            status: 200,
            headers,
            body: body.to_vec(),
        }
    }

    #[tokio::test]
    async fn test_can_read_binary_rejects_content_length_over_limit() {
        let body = b"0123456789ABCDEF".to_vec();
        let responses = HashMap::from([("api/binary.dat".to_string(), canned_binary_response(&body, true))]);
        let url = test_support::spawn_http_server(responses).await;
        let reader = make_binary_reader(url, 10).await;

        let query = Arc::new(BinaryQuery::new("api/binary.dat".to_string()));
        let err = reader.can_read_binary(query).await.unwrap_err();
        assert!(matches!(err, ConnectorError::ResponseTooLarge(_)));
        assert!(
            err.message()
                .contains("exceeding the binary download limit of 10 bytes")
        );
    }

    #[tokio::test]
    async fn test_can_read_binary_allows_content_length_within_limit() {
        let body = b"0123456789".to_vec();
        let responses = HashMap::from([("api/binary.dat".to_string(), canned_binary_response(&body, true))]);
        let url = test_support::spawn_http_server(responses).await;
        let reader = make_binary_reader(url, 10).await;

        let query = Arc::new(BinaryQuery::new("api/binary.dat".to_string()));
        assert!(reader.can_read_binary(query).await.is_ok());
    }

    #[tokio::test]
    async fn test_can_read_binary_without_content_length_defers_to_read() {
        let body = b"0123456789ABCDEF".to_vec();
        let responses = HashMap::from([("api/binary.dat".to_string(), canned_binary_response(&body, false))]);
        let url = test_support::spawn_http_server(responses).await;
        let reader = make_binary_reader(url, 10).await;

        // The HEAD response carries no content-length, so the size check can
        // only happen while streaming the body.
        let query = Arc::new(BinaryQuery::new("api/binary.dat".to_string()));
        assert!(reader.can_read_binary(query).await.is_ok());
    }

    #[tokio::test]
    async fn test_read_binary_rejects_content_length_over_limit() {
        let body = b"0123456789ABCDEF".to_vec();
        let responses = HashMap::from([("api/binary.dat".to_string(), canned_binary_response(&body, true))]);
        let url = test_support::spawn_http_server(responses).await;
        let reader = make_binary_reader(url, 10).await;

        let query = Arc::new(BinaryQuery::new("api/binary.dat".to_string()));
        let err = match reader.read_binary(query).await {
            Err(e) => e,
            Ok(_) => panic!("expected the oversized download to be rejected"),
        };
        assert!(matches!(err, ConnectorError::ResponseTooLarge(_)));
        assert!(
            err.message()
                .contains("exceeding the binary download limit of 10 bytes")
        );
    }

    #[tokio::test]
    async fn test_read_binary_cuts_off_unknown_length_stream() {
        let body = b"0123456789ABCDEF".to_vec();
        let responses = HashMap::from([("api/binary.dat".to_string(), canned_binary_response(&body, false))]);
        let url = test_support::spawn_http_server(responses).await;
        let reader = make_binary_reader(url, 10).await;

        let query = Arc::new(BinaryQuery::new("api/binary.dat".to_string()));
        let mut stream = reader.read_binary(query).await.unwrap();

        let mut batches = 0;
        let result: Result<(), ConnectorError> = async {
            while let Some(batch) = futures::TryStreamExt::try_next(&mut stream).await? {
                batches += 1;
                assert_eq!(batch.num_columns(), 1);
            }
            Ok(())
        }
        .await;
        let err = result.unwrap_err();
        assert!(matches!(err, ConnectorError::ResponseTooLarge(_)));
        assert!(err.message().contains("exceeds the binary download limit of 10 bytes"));
        assert_eq!(batches, 0, "stream must stop once the limit is exceeded");
    }

    #[tokio::test]
    async fn test_read_binary_streams_data_within_limit() {
        let body = b"0123456789".to_vec();
        let responses = HashMap::from([("api/binary.dat".to_string(), canned_binary_response(&body, true))]);
        let url = test_support::spawn_http_server(responses).await;
        let reader = make_binary_reader(url, 10).await;

        let query = Arc::new(BinaryQuery::new("api/binary.dat".to_string()));
        let stream = reader.read_binary(query).await.unwrap();

        let mut result = Vec::new();
        for batch in futures::TryStreamExt::try_collect::<Vec<_>>(stream).await.unwrap() {
            let col = batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::BinaryArray>()
                .unwrap();
            for i in 0..col.len() {
                result.extend_from_slice(col.value(i));
            }
        }
        assert_eq!(result, body);
    }

    #[tokio::test]
    async fn test_read_binary_zero_limit_is_unlimited() {
        let body = b"0123456789ABCDEF".to_vec();
        let responses = HashMap::from([("api/binary.dat".to_string(), canned_binary_response(&body, true))]);
        let url = test_support::spawn_http_server(responses).await;
        let reader = make_binary_reader(url, 0).await;

        let query = Arc::new(BinaryQuery::new("api/binary.dat".to_string()));
        let stream = reader.read_binary(query).await.unwrap();

        let mut result = Vec::new();
        for batch in futures::TryStreamExt::try_collect::<Vec<_>>(stream).await.unwrap() {
            let col = batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::BinaryArray>()
                .unwrap();
            for i in 0..col.len() {
                result.extend_from_slice(col.value(i));
            }
        }
        assert_eq!(result, body);
    }
}
